package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime/debug"
	"sync/atomic"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/usage"

	"go.uber.org/zap"
)

// TranslatedOption configures RelayTranslated.
type TranslatedOption func(*relayParams)

// WithRequireTerminal requires the stream to deliver a terminal event before EOF.
func WithRequireTerminal(required bool) TranslatedOption {
	return func(p *relayParams) {
		p.requireTerminal = required
	}
}

// WithMaxFrameBytes overrides the maximum buffered SSE frame size (<=0 disables the cap).
func WithMaxFrameBytes(limit int) TranslatedOption {
	return func(p *relayParams) {
		p.maxFrameBytes = limit
	}
}

type relayParams struct {
	maxFrameBytes   int
	requireTerminal bool
	idleTimeout     *time.Duration
	afterFunc       func(time.Duration, func()) timerHandle
	readBufSize     int
}

type timerHandle interface {
	Stop() bool
}

func defaultAfterFunc(d time.Duration, fn func()) timerHandle {
	return time.AfterFunc(d, fn)
}

type relayDriver interface {
	prepareHeaders(gctx *core.GatewayContext) http.Header
	validateRawPreCommit(raw []byte) error
	handleBatch(gctx *core.GatewayContext, rawBatch []byte, events []Event, apply func(Action, error) error) error
	handleEOF(gctx *core.GatewayContext, latestUsage usage.Tokens, tail []byte, apply func(Action, error) error) error
}

// RelayTranslated runs a protocol-translation EventCodec through the shared StreamRelay loop.
// It always closes src.
func RelayTranslated(gctx *core.GatewayContext, src UpstreamStream, codec EventCodec, opts ...TranslatedOption) error {
	params := relayParams{
		maxFrameBytes: defaultMaxFrameBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&params)
		}
	}
	return runRelay(gctx, src, &translatedDriver{codec: codec}, params)
}

type translatedDriver struct {
	codec EventCodec
}

func (d *translatedDriver) prepareHeaders(gctx *core.GatewayContext) http.Header {
	return d.codec.PrepareHeaders(gctx)
}

func (d *translatedDriver) validateRawPreCommit(raw []byte) error {
	return d.codec.ValidateRawPreCommit(raw)
}

func (d *translatedDriver) handleBatch(gctx *core.GatewayContext, rawBatch []byte, events []Event, apply func(Action, error) error) error {
	if !gctx.Delivery.Committed {
		if validator, ok := d.codec.(BatchPreCommitValidator); ok {
			if err := validator.ValidateBatchPreCommit(gctx, rawBatch, events); err != nil {
				return err
			}
		}
	}
	for _, ev := range events {
		action, err := d.codec.OnEvent(gctx, ev)
		if applyErr := apply(action, err); applyErr != nil {
			return applyErr
		}
		if action.StopReading {
			return errStopReading{skipEOF: action.SkipEOF}
		}
	}
	return nil
}

func (d *translatedDriver) handleEOF(gctx *core.GatewayContext, latestUsage usage.Tokens, tail []byte, apply func(Action, error) error) error {
	action, err := d.codec.OnEOF(gctx, latestUsage, tail)
	return apply(action, err)
}

type errStopReading struct {
	skipEOF bool
}

func (errStopReading) Error() string { return "stop reading" }

func runRelay(gctx *core.GatewayContext, src UpstreamStream, driver relayDriver, params relayParams) error {
	if src == nil {
		return fmt.Errorf("stream relay: nil upstream stream")
	}
	defer src.Close()

	defer func() {
		if r := recover(); r != nil {
			if gctx != nil {
				gctx.Logger(zap.L()).Error("[stream-relay] panic captured",
					zap.String("model", gctx.Model),
					zap.String("request_type", string(gctx.RequestType)),
					zap.Any("panic_info", r),
					zap.String("stack", string(debug.Stack())),
				)
			}
			panic(r)
		}
	}()

	afterFunc := params.afterFunc
	if afterFunc == nil {
		afterFunc = defaultAfterFunc
	}
	readBufSize := params.readBufSize
	if readBufSize <= 0 {
		readBufSize = 4096
	}
	idleTimeout := resolveIdleTimeout(gctx, params.idleTimeout)

	framer := newSSEFramer(params.maxFrameBytes)
	flusher, hasFlusher := gctx.ResponseWriter.(http.Flusher)
	flush := func() {
		if hasFlusher {
			flusher.Flush()
		}
	}

	commitHeaders := func() {
		if gctx.Delivery.Committed {
			return
		}
		h := gctx.ResponseWriter.Header()
		h.Set("Content-Type", "text/event-stream")
		h.Set("Cache-Control", "no-cache")
		h.Set("Connection", "keep-alive")
		h.Set("X-Accel-Buffering", "no")
		if extra := driver.prepareHeaders(gctx); len(extra) > 0 {
			for k, vv := range extra {
				h.Del(k)
				for _, v := range vv {
					h.Add(k, v)
				}
			}
		}
		gctx.ResponseWriter.WriteHeader(http.StatusOK)
		gctx.MarkCommitted()
	}

	apply := func(action Action, actionErr error) error {
		if actionErr != nil && !action.TerminalError && !action.BestEffortTail {
			return actionErr
		}

		// Observe-before-Write: record validated usage, chars, and response metadata before writing downstream
		// so a mid-write client disconnect still settles upstream-generated tokens.
		if !action.UsageObs.IsZero() {
			gctx.ObserveUsage(action.UsageObs)
		}
		gctx.MergeUsage(action.UsageMerge)
		gctx.TransmittedChars += action.TransmittedChars
		if action.ResponseID != "" && gctx.Delivery.ResponseID == "" {
			gctx.Delivery.ResponseID = action.ResponseID
		}
		if action.ResponseModel != "" {
			gctx.Delivery.ResponseModel = action.ResponseModel
		}

		// BestEffortTail only writes cleanup frames when the response was already committed.
		shouldWrite := len(action.Outbound) > 0 && (!action.BestEffortTail || gctx.Delivery.Committed)
		if shouldWrite {
			for _, frame := range action.Outbound {
				commitHeaders()
				if _, werr := writeOutboundFrame(gctx.ResponseWriter, frame); werr != nil {
					if action.BestEffortTail {
						break
					}
					return fmt.Errorf("%w: %w", core.ErrClientDisconnected, werr)
				}
				gctx.TransmittedChars += frame.TransmittedChars
				if frame.Flush && !action.BestEffortTail {
					flush()
				}
			}
		}

		if action.BestEffortTail {
			if shouldWrite {
				flush()
			}
			return actionErr
		}

		if action.FlushAfter {
			flush()
		}

		// Complete-after-Flush: flip terminal delivery flags strictly after write+flush succeed.
		if action.Completed {
			gctx.Delivery.Completed = true
		}
		if action.TerminalError {
			gctx.Delivery.TerminalErrorDelivered = true
		}
		if action.EmitDone {
			commitHeaders()
			_, werr := fmt.Fprint(gctx.ResponseWriter, "data: [DONE]\n\n")
			if werr != nil && !gctx.Delivery.Completed && !gctx.Delivery.TerminalErrorDelivered {
				return fmt.Errorf("%w: %w", core.ErrClientDisconnected, werr)
			}
			flush()
		}
		if action.AfterFlush != nil {
			action.AfterFlush(gctx)
		}
		if action.TerminalError && actionErr != nil {
			return actionErr
		}
		return actionErr
	}

	var readGen atomic.Uint64
	buf := make([]byte, readBufSize)
	skipEOF := false

	for {
		var timer timerHandle
		if idleTimeout > 0 {
			gen := readGen.Add(1)
			timer = afterFunc(idleTimeout, func() {
				if readGen.Load() == gen {
					src.CancelAttempt(core.ErrStreamIdleTimeout)
				}
			})
		}

		n, readErr := src.Read(buf)

		if timer != nil {
			// Pause idle timeout strictly outside blocking Read so slow downstream writes never trip it.
			readGen.Add(1)
			timer.Stop()
		}

		if n > 0 {
			rawBatch, events, frameErr := framer.feed(buf[:n])
			if frameErr != nil {
				return frameErr
			}
			if !gctx.Delivery.Committed && len(rawBatch) == 0 {
				if err := driver.validateRawPreCommit(framer.pendingBytes()); err != nil {
					return err
				}
			}
			if len(rawBatch) > 0 {
				err := driver.handleBatch(gctx, rawBatch, events, apply)
				var stop errStopReading
				if errors.As(err, &stop) {
					skipEOF = stop.skipEOF
					break
				}
				if err != nil {
					return err
				}
			}
		}

		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return classifyReadError(gctx, src, readErr)
		}
	}

	if !skipEOF {
		if err := driver.handleEOF(gctx, gctx.Usage(), framer.drain(), apply); err != nil {
			return err
		}
	}
	if !gctx.Delivery.Committed {
		return core.ErrStreamEmptyEOF
	}
	if params.requireTerminal && !gctx.Delivery.Completed && !gctx.Delivery.TerminalErrorDelivered {
		return core.ErrStreamPrematureEOF
	}
	return nil
}

func resolveIdleTimeout(gctx *core.GatewayContext, override *time.Duration) time.Duration {
	if override != nil {
		return *override
	}
	if gctx != nil && gctx.Policy != nil && gctx.Policy.InvocationPolicy != nil && gctx.Policy.InvocationPolicy.RetryPolicy != nil {
		if ms := gctx.Policy.InvocationPolicy.RetryPolicy.IdleTimeout; ms > 0 {
			return time.Duration(ms) * time.Millisecond
		}
	}
	return 0
}

func classifyReadError(gctx *core.GatewayContext, src UpstreamStream, readErr error) error {
	clientCanceled := isClientCanceled(gctx)
	if gctx != nil && gctx.Delivery.Completed && clientCanceled {
		return nil
	}
	if cause := context.Cause(src.AttemptContext()); cause != nil {
		if errors.Is(cause, core.ErrStreamIdleTimeout) {
			return fmt.Errorf("%w: %w", core.ErrStreamIdleTimeout, readErr)
		}
		if errors.Is(cause, core.ErrGatewayFirstByteTimeout) {
			return fmt.Errorf("%w: %w", core.ErrGatewayFirstByteTimeout, readErr)
		}
	}
	if clientCanceled {
		return fmt.Errorf("%w: %w", core.ErrClientDisconnected, readErr)
	}
	return fmt.Errorf("read upstream stream: %w", readErr)
}

func isClientCanceled(gctx *core.GatewayContext) bool {
	return gctx != nil && gctx.Request != nil && gctx.Request.Context().Err() != nil
}

func writeOutboundFrame(w io.Writer, frame OutboundFrame) (int, error) {
	if len(frame.Raw) > 0 {
		return w.Write(frame.Raw)
	}
	if frame.Event != "" {
		return fmt.Fprintf(w, "event: %s\ndata: %s\n\n", frame.Event, frame.Data)
	}
	return fmt.Fprintf(w, "data: %s\n\n", frame.Data)
}
