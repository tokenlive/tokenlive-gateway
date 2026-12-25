package providers

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"go.uber.org/zap"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/stream"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/translate"
	"github.com/tokenlive/tokenlive-gateway/pkg/usage"
)

// ===== 1. OpenAI Chat -> OpenAI Responses =====

type chatToResponsesCodec struct {
	fsm           *translate.ChatToResponsesStream
	turnCompleted bool
}

func newChatToResponsesCodec(model string, toolMapper *translate.ToolNameMapper, initialUsage usage.Tokens) stream.EventCodec {
	return &chatToResponsesCodec{
		fsm: translate.NewChatToResponsesStream(model, toolMapper, initialUsage),
	}
}

func (c *chatToResponsesCodec) PrepareHeaders(*core.GatewayContext) http.Header { return nil }

func (c *chatToResponsesCodec) ValidateRawPreCommit(raw []byte) error {
	return stream.SniffOpenAIJSONError(raw)
}

func (c *chatToResponsesCodec) ValidateBatchPreCommit(_ *core.GatewayContext, rawBatch []byte, events []stream.Event) error {
	if err := stream.SniffOpenAIJSONError(rawBatch); err != nil {
		return err
	}
	completed := c.turnCompleted
	for _, ev := range events {
		if ev.CommentOnly {
			continue
		}
		if ev.Done {
			break
		}
		if !completed && hasNonNullFinishReason(ev.Data) {
			completed = true
		}
		if err := stream.SniffOpenAIEventError(ev.Data); err != nil {
			if completed {
				continue
			}
			return err
		}
	}
	return nil
}

func hasNonNullFinishReason(data string) bool {
	if !strings.Contains(data, `"finish_reason"`) {
		return false
	}
	var frChunk struct {
		Choices []struct {
			FinishReason *string `json:"finish_reason"`
		} `json:"choices"`
	}
	cleanData := strings.TrimSpace(data)
	if strings.HasPrefix(cleanData, "data:") {
		cleanData = strings.TrimSpace(strings.TrimPrefix(cleanData, "data:"))
	}
	if json.Unmarshal([]byte(cleanData), &frChunk) != nil {
		return false
	}
	for _, ch := range frChunk.Choices {
		if ch.FinishReason != nil {
			return true
		}
	}
	return false
}

func (c *chatToResponsesCodec) OnEvent(gctx *core.GatewayContext, ev stream.Event) (stream.Action, error) {
	if ev.CommentOnly {
		return stream.Action{}, nil
	}
	if !gctx.Delivery.Committed {
		if err := stream.SniffOpenAIJSONError(ev.Raw); err != nil {
			return stream.Action{}, err
		}
	}
	if ev.Done {
		c.fsm.FeedJSON(ev.Data)
		return stream.Action{StopReading: true, SkipEOF: false}, nil
	}

	if !c.turnCompleted && hasNonNullFinishReason(ev.Data) {
		c.turnCompleted = true
	}

	if err := stream.SniffOpenAIEventError(ev.Data); err != nil {
		if c.turnCompleted {
			gctx.Logger(zap.L()).Warn("ignoring upstream SSE error received after stream completion",
				zap.String("response_id", gctx.Delivery.ResponseID),
				zap.String("model", gctx.Model),
				zap.Error(err),
			)
			return stream.Action{}, nil
		}
		return stream.Action{}, err
	}

	translated, meta := c.fsm.FeedJSON(ev.Data)
	out := make([]stream.OutboundFrame, len(translated))
	for i, e := range translated {
		out[i] = stream.SSEEventFrame(e.Event, e.Data, e.TransmittedChars, e.Flush)
	}
	return stream.Action{
		Outbound:      out,
		UsageMerge:    meta.TokenUsage,
		ResponseID:    meta.ResponseID,
		ResponseModel: meta.ResponseModel,
		FlushAfter:    meta.Flush,
	}, nil
}

func (c *chatToResponsesCodec) OnEOF(_ *core.GatewayContext, latestUsage usage.Tokens, _ []byte) (stream.Action, error) {
	translated, meta := c.fsm.Finish(latestUsage)
	out := make([]stream.OutboundFrame, len(translated))
	for i, e := range translated {
		out[i] = stream.SSEEventFrame(e.Event, e.Data, e.TransmittedChars, false)
	}
	return stream.Action{
		Outbound:      out,
		UsageMerge:    meta.TokenUsage,
		ResponseID:    meta.ResponseID,
		ResponseModel: meta.ResponseModel,
		Completed:     meta.Completed,
		EmitDone:      meta.EmitDone,
	}, nil
}

// ===== 2. OpenAI Chat -> Anthropic Messages =====

type chatToMessagesCodec struct {
	fsm *translate.ChatToMessagesStream
}

func newChatToMessagesCodec(respModel string, initialUsage usage.Tokens) stream.EventCodec {
	return &chatToMessagesCodec{
		fsm: translate.NewChatToMessagesStream(respModel, initialUsage),
	}
}

func (c *chatToMessagesCodec) PrepareHeaders(gctx *core.GatewayContext) http.Header {
	if gctx == nil || gctx.Request == nil {
		return nil
	}
	ver := gctx.Request.Header.Get("anthropic-version")
	if ver == "" {
		return nil
	}
	h := make(http.Header)
	h.Set("anthropic-version", ver)
	return h
}

func (c *chatToMessagesCodec) ValidateRawPreCommit(raw []byte) error {
	return stream.SniffHTMLPreCommit(raw)
}

func (c *chatToMessagesCodec) OnEvent(gctx *core.GatewayContext, ev stream.Event) (stream.Action, error) {
	if ev.CommentOnly {
		return stream.Action{}, nil
	}
	if !gctx.Delivery.Committed {
		if err := stream.SniffHTMLPreCommit(ev.Raw); err != nil {
			return stream.Action{}, err
		}
	}
	data := ev.Data
	if ev.Done {
		data = "[DONE]"
	}
	events, meta := c.fsm.FeedJSON(data)
	out := make([]stream.OutboundFrame, len(events))
	for i, e := range events {
		out[i] = stream.SSEEventFrame(e.Event, e.Data, e.TransmittedChars, e.Flush)
	}
	return stream.Action{
		Outbound:   out,
		UsageMerge: meta.TokenUsage,
		FlushAfter: meta.Flush,
	}, nil
}

func (c *chatToMessagesCodec) OnEOF(_ *core.GatewayContext, latestUsage usage.Tokens, _ []byte) (stream.Action, error) {
	events, meta := c.fsm.Finish(latestUsage)
	out := make([]stream.OutboundFrame, len(events))
	for i, e := range events {
		out[i] = stream.SSEEventFrame(e.Event, e.Data, e.TransmittedChars, e.Flush)
	}
	if meta.ErrorMessage != "" {
		err := fmt.Errorf("%s", meta.ErrorMessage)
		if meta.ErrorMessage == core.ErrStreamPrematureEOF.Error() {
			err = core.ErrStreamPrematureEOF
		}
		return stream.Action{
			Outbound:       out,
			BestEffortTail: true,
		}, err
	}
	action := stream.Action{
		Outbound:  out,
		Completed: meta.Completed,
	}
	if meta.Completed {
		action.AfterFlush = func(gctx *core.GatewayContext) {
			setStreamDiagTag(gctx, "upstream_finish_reason", meta.FinishReason)
			setStreamDiagTag(gctx, "anthropic_stop_reason", meta.StopReason)
			setStreamDiagTag(gctx, "stream_saw_done", strconv.FormatBool(meta.SawDone))
			setStreamDiagTag(gctx, "transmitted_chars", strconv.Itoa(gctx.TransmittedChars))
			setStreamDiagTag(gctx, "text_chars", strconv.Itoa(meta.TextChars))
			setStreamDiagTag(gctx, "thinking_chars", strconv.Itoa(meta.ThinkingChars))
			if meta.StopReason == "end_turn" && !meta.HasToolUse && gctx.InputTokens >= 50000 && meta.TextChars < 100 {
				gctx.Logger(zap.L()).Info("messages stream short end_turn on large context",
					zap.String("finish_reason", meta.FinishReason),
					zap.String("stop_reason", meta.StopReason),
					zap.Bool("saw_done", meta.SawDone),
					zap.Int("input_tokens", gctx.InputTokens),
					zap.Int("output_tokens", gctx.OutputTokens),
					zap.Int("text_chars", meta.TextChars),
					zap.Int("thinking_chars", meta.ThinkingChars),
					zap.String("model", gctx.Model),
					zap.String("original_model", gctx.OriginalModel),
				)
			}
		}
	}
	return action, nil
}

// ===== 3. Anthropic Messages -> OpenAI Responses =====

type messagesToResponsesCodec struct {
	model string
	fsm   *translate.MessagesToResponsesStream
}

func newMessagesToResponsesCodec(model string) stream.EventCodec {
	return &messagesToResponsesCodec{
		model: model,
		fsm:   translate.NewMessagesToResponsesStream(model),
	}
}

func (c *messagesToResponsesCodec) PrepareHeaders(*core.GatewayContext) http.Header { return nil }
func (c *messagesToResponsesCodec) ValidateRawPreCommit([]byte) error               { return nil }

func (c *messagesToResponsesCodec) OnEvent(_ *core.GatewayContext, ev stream.Event) (stream.Action, error) {
	if ev.CommentOnly || ev.Done {
		return stream.Action{}, nil // Anthropic sends no [DONE]; ignore compat proxy markers.
	}
	out, meta := c.fsm.FeedJSON(ev.Data)
	frames := make([]stream.OutboundFrame, len(out))
	for i, oe := range out {
		frames[i] = stream.SSEEventFrame(oe.Event, oe.Data, 0, oe.Flush)
	}
	var actionChars int
	if len(frames) > 0 {
		frames[0].TransmittedChars = meta.TransmittedChars
	} else {
		actionChars = meta.TransmittedChars
	}
	action := stream.Action{
		Outbound:         frames,
		UsageMerge:       meta.TokenUsage,
		TransmittedChars: actionChars,
		ResponseID:       c.fsm.ResponseID(),
		ResponseModel:    c.model,
		FlushAfter:       len(frames) > 0,
	}
	if meta.ErrorMessage != "" {
		action.TerminalError = true
		action.EmitDone = meta.EmitDone
		action.StopReading = true
		action.SkipEOF = true
		return action, fmt.Errorf("upstream stream returned error event: %s", meta.ErrorMessage)
	}
	if meta.EmitDone {
		action.Completed = true
		action.EmitDone = true
		action.StopReading = true
		action.SkipEOF = true
	}
	return action, nil
}

func (c *messagesToResponsesCodec) OnEOF(*core.GatewayContext, usage.Tokens, []byte) (stream.Action, error) {
	return stream.Action{}, nil
}

// ===== 4. Anthropic Messages -> OpenAI Chat (JoyCode) =====

type messagesToChatCodec struct {
	fsm *translate.MessagesToChatStream
}

func newMessagesToChatCodec(model string) stream.EventCodec {
	return &messagesToChatCodec{
		fsm: translate.NewMessagesToChatStream(model),
	}
}

func (c *messagesToChatCodec) PrepareHeaders(*core.GatewayContext) http.Header {
	h := make(http.Header)
	h.Set("Content-Type", "text/event-stream; charset=utf-8")
	return h
}

func (c *messagesToChatCodec) ValidateRawPreCommit([]byte) error { return nil }

func (c *messagesToChatCodec) OnEvent(_ *core.GatewayContext, ev stream.Event) (stream.Action, error) {
	if ev.CommentOnly {
		return stream.Action{}, nil
	}
	if ev.Done {
		return stream.Action{EmitDone: true, StopReading: true, SkipEOF: true}, nil
	}
	chunks, meta := c.fsm.FeedJSON(ev.Data)
	frames := make([]stream.OutboundFrame, len(chunks))
	for i, ch := range chunks {
		frames[i] = stream.SSEDataFrame(ch, 0, true)
	}
	action := stream.Action{
		Outbound:         frames,
		UsageMerge:       meta.TokenUsage,
		TransmittedChars: meta.TransmittedChars,
	}
	if meta.EmitDone {
		action.EmitDone = true
		action.StopReading = true
		action.SkipEOF = true
	}
	return action, nil
}

func (c *messagesToChatCodec) OnEOF(*core.GatewayContext, usage.Tokens, []byte) (stream.Action, error) {
	return stream.Action{}, nil
}
