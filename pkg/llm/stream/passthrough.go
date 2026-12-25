package stream

import (
	"fmt"
	"net/http"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/usage"
)

// PassthroughOption configures RelayPassthrough.
type PassthroughOption func(*passthroughConfig)

type passthroughConfig struct {
	observer func(ev Event) (terminal bool)
}

// WithEventObserver registers a per-event observer invoked after batch validation and before writing downstream.
// Returning true marks the event as a protocol terminal event (Delivery.Completed flips only after write+flush succeeds).
func WithEventObserver(fn func(ev Event) (terminal bool)) PassthroughOption {
	return func(c *passthroughConfig) {
		c.observer = fn
	}
}

type passthroughSpec struct {
	decoder          usage.Decoder
	contentProtocol  string
	maxFrameBytes    int
	openaiErrors     bool
	responsesMeta    bool
	anthropicStop    bool
	requireTerminal  bool
	strictIncomplete bool
}

func passthroughSpecFor(gctx *core.GatewayContext) passthroughSpec {
	var rt core.RequestType
	if gctx != nil {
		rt = gctx.RequestType
	}
	switch rt {
	case core.RequestTypeResponses:
		return passthroughSpec{
			decoder:          usage.Responses,
			contentProtocol:  "openai",
			maxFrameBytes:    defaultMaxFrameBytes,
			openaiErrors:     true,
			responsesMeta:    true,
			requireTerminal:  true,
			strictIncomplete: true,
		}
	case core.RequestTypeMessages:
		return passthroughSpec{
			decoder:         usage.Anthropic,
			contentProtocol: "anthropic",
			maxFrameBytes:   defaultMaxFrameBytes,
			anthropicStop:   true,
			requireTerminal: true,
		}
	case core.RequestTypeGeminiGenerateContent:
		return passthroughSpec{
			decoder:         usage.Gemini,
			contentProtocol: "gemini",
			maxFrameBytes:   defaultMaxFrameBytes,
		}
	case core.RequestTypeGeminiInteractions:
		requireTerminal := true
		if gctx != nil && gctx.InteractionBackground {
			requireTerminal = false
		}
		return passthroughSpec{
			decoder:         usage.GeminiInteractions,
			contentProtocol: "gemini",
			maxFrameBytes:   defaultMaxFrameBytes,
			requireTerminal: requireTerminal,
		}
	default: // RequestTypeChatCompletion and fallback
		return passthroughSpec{
			decoder:          usage.OpenAI,
			contentProtocol:  "openai",
			maxFrameBytes:    defaultMaxFrameBytes,
			openaiErrors:     true,
			strictIncomplete: true,
		}
	}
}

// RelayPassthrough relays an upstream SSE stream verbatim to the client while enforcing
// framing, lazy commit, read-only idle timeout, usage observation, disconnect classification,
// and premature EOF detection. It always closes src.
func RelayPassthrough(gctx *core.GatewayContext, src UpstreamStream, opts ...PassthroughOption) error {
	var cfg passthroughConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	spec := passthroughSpecFor(gctx)
	driver := &passthroughDriver{
		spec:     spec,
		observer: cfg.observer,
	}
	return runRelay(gctx, src, driver, relayParams{
		maxFrameBytes:   spec.maxFrameBytes,
		requireTerminal: spec.requireTerminal,
	})
}

type passthroughDriver struct {
	spec     passthroughSpec
	observer func(ev Event) (terminal bool)
}

func (d *passthroughDriver) prepareHeaders(*core.GatewayContext) http.Header { return nil }

func (d *passthroughDriver) validateRawPreCommit(raw []byte) error {
	if !d.spec.openaiErrors {
		return nil
	}
	return SniffOpenAIJSONError(raw)
}

func (d *passthroughDriver) handleBatch(gctx *core.GatewayContext, rawBatch []byte, events []Event, apply func(Action, error) error) error {
	// 1. Validate the whole batch before observing usage, metadata, or writing downstream.
	if d.spec.openaiErrors {
		if !gctx.Delivery.Committed {
			if err := SniffOpenAIJSONError(rawBatch); err != nil {
				return err
			}
		}
		for _, ev := range events {
			if ev.CommentOnly || ev.Done {
				continue
			}
			if err := SniffOpenAIEventError(ev.Data); err != nil {
				return err
			}
		}
	}

	// 2. Collect metadata and usage for the validated batch.
	var respID, respModel string
	var completed bool
	var chars int
	var pendingObs []usage.Observation
	var observedEvents []Event

	protocol := d.spec.contentProtocol
	if gctx != nil && gctx.SelectedEndpoint != nil && gctx.SelectedEndpoint.ProviderProtocol != "" {
		protocol = gctx.SelectedEndpoint.ProviderProtocol
	}

	for _, ev := range events {
		if ev.CommentOnly {
			continue
		}
		if d.spec.responsesMeta {
			id, model, terminal := ExtractOpenAIResponsesMeta(ev.Data)
			if respID == "" && id != "" {
				respID = id
			}
			if model != "" {
				respModel = model
			}
			if terminal {
				completed = true
			}
		}
		if d.spec.anthropicStop && IsAnthropicMessageStop(ev.Data) {
			completed = true
		}
		if d.spec.decoder != nil {
			obs := d.spec.decoder(ev.Data)
			if !obs.IsZero() {
				pendingObs = append(pendingObs, obs)
			}
		}
		chars += ContentLength(protocol, ev.Data)
		if d.observer != nil {
			observedEvents = append(observedEvents, ev)
		}
	}

	// Apply multiple observations in arrival order right before write so partial frames merge accurately.
	for _, obs := range pendingObs {
		gctx.ObserveUsage(obs)
	}
	if d.observer != nil {
		for _, ev := range observedEvents {
			if d.observer(ev) {
				completed = true
			}
		}
	}

	action := Action{
		Outbound:         []OutboundFrame{{Raw: rawBatch, Flush: true}},
		TransmittedChars: chars,
		ResponseID:       respID,
		ResponseModel:    respModel,
		Completed:        completed,
	}
	return apply(action, nil)
}

func (d *passthroughDriver) handleEOF(_ *core.GatewayContext, _ usage.Tokens, tail []byte, _ func(Action, error) error) error {
	if len(tail) == 0 || len(bytesTrimSpace(tail)) == 0 {
		return nil
	}
	if d.spec.openaiErrors {
		if err := SniffOpenAIJSONError(tail); err != nil {
			return err
		}
		tailEvents := parseSSEBlocks(append(append([]byte(nil), tail...), '\n', '\n'))
		for _, ev := range tailEvents {
			if ev.CommentOnly || ev.Done {
				continue
			}
			if err := SniffOpenAIEventError(ev.Data); err != nil {
				return err
			}
		}
	}
	if d.spec.strictIncomplete {
		return fmt.Errorf("upstream stream closed with incomplete SSE frame")
	}
	return nil
}

func bytesTrimSpace(b []byte) []byte {
	start := 0
	for start < len(b) && isSpace(b[start]) {
		start++
	}
	end := len(b)
	for end > start && isSpace(b[end-1]) {
		end--
	}
	return b[start:end]
}

func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n'
}
