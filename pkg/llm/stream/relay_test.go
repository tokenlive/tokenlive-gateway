package stream

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/usage"
)

type scriptedRead struct {
	data []byte
	err  error
	fn   func(ctx context.Context) ([]byte, error)
}

type scriptedStream struct {
	reads         []scriptedRead
	idx           int
	offset        int
	attemptCtx    context.Context
	attemptCancel context.CancelCauseFunc
	closed        atomic.Bool
}

func newScriptedStream(reads ...scriptedRead) *scriptedStream {
	ctx, cancel := context.WithCancelCause(context.Background())
	return &scriptedStream{
		reads:         reads,
		attemptCtx:    ctx,
		attemptCancel: cancel,
	}
}

func (s *scriptedStream) Read(p []byte) (int, error) {
	if s.idx >= len(s.reads) {
		return 0, io.EOF
	}
	step := s.reads[s.idx]
	if step.fn != nil {
		s.idx++
		s.offset = 0
		data, err := step.fn(s.attemptCtx)
		n := copy(p, data)
		return n, err
	}
	remaining := step.data[s.offset:]
	n := copy(p, remaining)
	s.offset += n
	if s.offset >= len(step.data) {
		s.idx++
		s.offset = 0
		return n, step.err
	}
	return n, nil
}

func (s *scriptedStream) Close() error {
	s.closed.Store(true)
	if s.attemptCancel != nil {
		s.attemptCancel(nil)
	}
	return nil
}

func (s *scriptedStream) AttemptContext() context.Context { return s.attemptCtx }

func (s *scriptedStream) CancelAttempt(cause error) {
	if s.attemptCancel != nil {
		s.attemptCancel(cause)
	}
}

type fakeTimer struct {
	stopped atomic.Bool
	fn      func()
}

func (t *fakeTimer) Stop() bool {
	return t.stopped.CompareAndSwap(false, true)
}

type fakeClock struct {
	mu     sync.Mutex
	timers []*fakeTimer
}

func (c *fakeClock) afterFunc(_ time.Duration, fn func()) timerHandle {
	t := &fakeTimer{fn: fn}
	c.mu.Lock()
	c.timers = append(c.timers, t)
	c.mu.Unlock()
	return t
}

func (c *fakeClock) fireAll() {
	c.mu.Lock()
	snapshot := append([]*fakeTimer(nil), c.timers...)
	c.mu.Unlock()
	for _, t := range snapshot {
		if !t.stopped.Load() {
			t.fn()
		}
	}
}

func (c *fakeClock) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.timers)
}

type failingWriter struct {
	*httptest.ResponseRecorder
	failOnWrite int
	writes      int
	err         error
	onWrite     func(int, []byte)
}

func (w *failingWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.onWrite != nil {
		w.onWrite(w.writes, p)
	}
	if w.failOnWrite > 0 && w.writes == w.failOnWrite {
		return 0, w.err
	}
	return w.ResponseRecorder.Write(p)
}

func TestRelayPassthrough_LazyCommitAndPreCommitRejection(t *testing.T) {
	t.Run("empty EOF returns ErrStreamEmptyEOF without committing headers", func(t *testing.T) {
		rec := httptest.NewRecorder()
		gctx := &core.GatewayContext{
			Ctx:            t.Context(),
			Request:        httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
			ResponseWriter: rec,
			RequestType:    core.RequestTypeChatCompletion,
			StartTime:      time.Now(),
			IsStream:       true,
		}
		src := newScriptedStream()
		err := RelayPassthrough(gctx, src)
		if !errors.Is(err, core.ErrStreamEmptyEOF) {
			t.Fatalf("got err=%v, want ErrStreamEmptyEOF", err)
		}
		if !src.closed.Load() {
			t.Fatal("expected src closed")
		}
		if gctx.Delivery.Committed || gctx.TTFT != 0 || rec.Header().Get("Content-Type") != "" {
			t.Fatalf("headers committed on empty EOF: delivery=%+v TTFT=%v headers=%v", gctx.Delivery, gctx.TTFT, rec.Header())
		}
	})

	t.Run("plain JSON error before delimiter rejected without committing", func(t *testing.T) {
		rec := httptest.NewRecorder()
		gctx := &core.GatewayContext{
			Ctx:            t.Context(),
			Request:        httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
			ResponseWriter: rec,
			RequestType:    core.RequestTypeChatCompletion,
			StartTime:      time.Now(),
			IsStream:       true,
		}
		src := newScriptedStream(scriptedRead{data: []byte(`{"error":{"message":"bad key"}}`)})
		err := RelayPassthrough(gctx, src)
		if err == nil || !strings.Contains(err.Error(), "bad key") {
			t.Fatalf("got err=%v, want JSON error", err)
		}
		if gctx.Delivery.Committed || rec.Body.Len() != 0 {
			t.Fatalf("expected uncommitted rejection, got delivery=%+v body=%q", gctx.Delivery, rec.Body.String())
		}
	})

	t.Run("whole batch rejected before mutating Responses delivery or usage", func(t *testing.T) {
		const rejected = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_bad\",\"model\":\"m\"}}\n\n" +
			"data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":50,\"output_tokens\":10}}}\n\n" +
			"data: {\"error\":{\"message\":\"boom\",\"type\":\"upstream_error\"}}\n\n"
		rec := httptest.NewRecorder()
		gctx := &core.GatewayContext{
			Ctx:            t.Context(),
			Request:        httptest.NewRequest(http.MethodPost, "/v1/responses", nil),
			ResponseWriter: rec,
			RequestType:    core.RequestTypeResponses,
			StartTime:      time.Now(),
			IsStream:       true,
		}
		src := newScriptedStream(scriptedRead{data: []byte(rejected)})
		err := RelayPassthrough(gctx, src)
		if err == nil || !strings.Contains(err.Error(), "boom") {
			t.Fatalf("got err=%v, want batch error", err)
		}
		if gctx.Delivery != (core.DeliveryState{}) || gctx.Usage() != (usage.Tokens{}) || gctx.TransmittedChars != 0 {
			t.Fatalf("rejected batch mutated state: delivery=%+v usage=%+v chars=%d", gctx.Delivery, gctx.Usage(), gctx.TransmittedChars)
		}
		if rec.Body.Len() != 0 {
			t.Fatalf("expected empty response body, got %q", rec.Body.String())
		}
	})

	t.Run("frame exceeding maxFrameBytes rejected before commit", func(t *testing.T) {
		rec := httptest.NewRecorder()
		gctx := &core.GatewayContext{
			Ctx:            t.Context(),
			Request:        httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
			ResponseWriter: rec,
			RequestType:    core.RequestTypeChatCompletion,
			StartTime:      time.Now(),
			IsStream:       true,
		}
		huge := "data: " + strings.Repeat("a", defaultMaxFrameBytes+10)
		src := newScriptedStream(scriptedRead{data: []byte(huge)})
		err := RelayPassthrough(gctx, src)
		if err == nil || !strings.Contains(err.Error(), "exceeds") {
			t.Fatalf("got err=%v, want frame size error", err)
		}
		if gctx.Delivery.Committed {
			t.Fatal("oversized frame must not commit headers")
		}
	})
}

func TestRelayPassthrough_ObserveBeforeWriteAndClientDisconnect(t *testing.T) {
	writeErr := errors.New("broken pipe")
	fw := &failingWriter{ResponseRecorder: httptest.NewRecorder(), failOnWrite: 1, err: writeErr}
	gctx := &core.GatewayContext{
		Ctx:            t.Context(),
		Request:        httptest.NewRequest(http.MethodPost, "/v1/messages", nil),
		ResponseWriter: fw,
		RequestType:    core.RequestTypeMessages,
		StartTime:      time.Now(),
		IsStream:       true,
	}
	payload := "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":10}}}\n\n" +
		"data: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"hello\"}}\n\n" +
		"data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":5}}\n\n" +
		"data: {\"type\":\"message_stop\"}\n\n"
	src := newScriptedStream(scriptedRead{data: []byte(payload)})

	err := RelayPassthrough(gctx, src)
	if !errors.Is(err, core.ErrClientDisconnected) || !errors.Is(err, writeErr) {
		t.Fatalf("got err=%v, want ErrClientDisconnected wrapping writeErr", err)
	}
	if gctx.Usage() != (usage.Tokens{InputTokens: 10, OutputTokens: 5}) || gctx.TransmittedChars != 5 {
		t.Fatalf("expected usage observed before failed write, got usage=%+v chars=%d", gctx.Usage(), gctx.TransmittedChars)
	}
	if !gctx.Delivery.Committed || gctx.Delivery.Completed {
		t.Fatalf("expected Committed=true and Completed=false after failed write, got %+v", gctx.Delivery)
	}
	if !src.closed.Load() {
		t.Fatal("expected src closed")
	}
}

func TestRelayPassthrough_ClientCancelBeforeAndAfterCompleted(t *testing.T) {
	t.Run("cancel before terminal wraps ErrClientDisconnected on Anthropic passthrough", func(t *testing.T) {
		reqCtx, cancel := context.WithCancel(t.Context())
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil).WithContext(reqCtx)
		gctx := &core.GatewayContext{
			Ctx:            reqCtx,
			Request:        req,
			ResponseWriter: httptest.NewRecorder(),
			RequestType:    core.RequestTypeMessages,
			StartTime:      time.Now(),
			IsStream:       true,
		}
		src := newScriptedStream(
			scriptedRead{data: []byte("data: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"hi\"}}\n\n")},
			scriptedRead{fn: func(_ context.Context) ([]byte, error) {
				cancel()
				return nil, context.Canceled
			}},
		)
		err := RelayPassthrough(gctx, src)
		if !errors.Is(err, core.ErrClientDisconnected) {
			t.Fatalf("got err=%v, want ErrClientDisconnected", err)
		}
		if gctx.Delivery.Completed {
			t.Fatal("Completed must be false")
		}
	})

	t.Run("cancel after terminal event returns nil", func(t *testing.T) {
		reqCtx, cancel := context.WithCancel(t.Context())
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil).WithContext(reqCtx)
		gctx := &core.GatewayContext{
			Ctx:            reqCtx,
			Request:        req,
			ResponseWriter: httptest.NewRecorder(),
			RequestType:    core.RequestTypeMessages,
			StartTime:      time.Now(),
			IsStream:       true,
		}
		src := newScriptedStream(
			scriptedRead{data: []byte("data: {\"type\":\"message_stop\"}\n\n")},
			scriptedRead{fn: func(_ context.Context) ([]byte, error) {
				cancel()
				return nil, context.Canceled
			}},
		)
		if err := RelayPassthrough(gctx, src); err != nil {
			t.Fatalf("trailing cancel after Completed must return nil, got %v", err)
		}
		if !gctx.Delivery.Completed {
			t.Fatal("expected Completed=true")
		}
	})
}

func TestRelayPassthrough_ReadOnlyIdleTimeoutAndFirstByteCause(t *testing.T) {
	t.Run("downstream write backpressure pauses idle timeout", func(t *testing.T) {
		clock := &fakeClock{}
		timeout := 50 * time.Millisecond
		fw := &failingWriter{ResponseRecorder: httptest.NewRecorder()}
		fw.onWrite = func(_ int, _ []byte) {
			// Firing all active timers while blocked in Write must NOT cancel the stream.
			clock.fireAll()
		}
		gctx := &core.GatewayContext{
			Ctx:            t.Context(),
			Request:        httptest.NewRequest(http.MethodPost, "/v1/messages", nil),
			ResponseWriter: fw,
			RequestType:    core.RequestTypeMessages,
			StartTime:      time.Now(),
			IsStream:       true,
		}
		src := newScriptedStream(
			scriptedRead{data: []byte("data: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"a\"}}\n\n")},
			scriptedRead{data: []byte("data: {\"type\":\"message_stop\"}\n\n")},
		)
		fw.onWrite = func(_ int, _ []byte) {
			// Firing all active timers while blocked in Write must NOT cancel the stream.
			clock.fireAll()
			if src.AttemptContext().Err() != nil {
				t.Errorf("timer fired during downstream write: %v", context.Cause(src.AttemptContext()))
			}
		}
		err := runRelay(gctx, src, &passthroughDriver{spec: passthroughSpecFor(gctx)}, relayParams{
			maxFrameBytes:   defaultMaxFrameBytes,
			requireTerminal: true,
			idleTimeout:     &timeout,
			afterFunc:       clock.afterFunc,
		})
		if err != nil {
			t.Fatalf("slow downstream write must not trigger idle timeout, got %v", err)
		}
		if !gctx.Delivery.Completed {
			t.Fatalf("expected clean completion, delivery=%+v", gctx.Delivery)
		}
	})

	t.Run("blocked upstream read triggers ErrStreamIdleTimeout", func(t *testing.T) {
		clock := &fakeClock{}
		timeout := 50 * time.Millisecond
		gctx := &core.GatewayContext{
			Ctx:            t.Context(),
			Request:        httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
			ResponseWriter: httptest.NewRecorder(),
			RequestType:    core.RequestTypeChatCompletion,
			StartTime:      time.Now(),
			IsStream:       true,
		}
		readEntered := make(chan struct{})
		src := newScriptedStream(
			scriptedRead{data: []byte("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")},
			scriptedRead{fn: func(ctx context.Context) ([]byte, error) {
				close(readEntered)
				<-ctx.Done()
				return nil, ctx.Err()
			}},
		)
		done := make(chan error, 1)
		go func() {
			done <- runRelay(gctx, src, &passthroughDriver{spec: passthroughSpecFor(gctx)}, relayParams{
				maxFrameBytes: defaultMaxFrameBytes,
				idleTimeout:   &timeout,
				afterFunc:     clock.afterFunc,
			})
		}()
		<-readEntered
		clock.fireAll()
		err := <-done
		if !errors.Is(err, core.ErrStreamIdleTimeout) {
			t.Fatalf("got err=%v, want ErrStreamIdleTimeout", err)
		}
	})

	t.Run("first-byte timeout cause propagated from attemptCtx", func(t *testing.T) {
		gctx := &core.GatewayContext{
			Ctx:            t.Context(),
			Request:        httptest.NewRequest(http.MethodPost, "/v1/messages", nil),
			ResponseWriter: httptest.NewRecorder(),
			RequestType:    core.RequestTypeMessages,
			StartTime:      time.Now(),
			IsStream:       true,
		}
		src := newScriptedStream(scriptedRead{fn: func(ctx context.Context) ([]byte, error) {
			return nil, context.Canceled
		}})
		src.CancelAttempt(core.ErrGatewayFirstByteTimeout)
		err := RelayPassthrough(gctx, src)
		if !errors.Is(err, core.ErrGatewayFirstByteTimeout) {
			t.Fatalf("got err=%v, want ErrGatewayFirstByteTimeout", err)
		}
	})
}

func TestRelayPassthrough_PrematureEOFMatrix(t *testing.T) {
	tests := []struct {
		name        string
		requestType core.RequestType
		background  bool
		payload     string
		wantErr     error
	}{
		{"responses without terminal fails", core.RequestTypeResponses, false, "data: {\"type\":\"response.created\",\"response\":{\"id\":\"r1\"}}\n\n", core.ErrStreamPrematureEOF},
		{"responses with terminal succeeds", core.RequestTypeResponses, false, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\"}}\n\n", nil},
		{"messages without stop fails", core.RequestTypeMessages, false, "data: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"hi\"}}\n\n", core.ErrStreamPrematureEOF},
		{"messages with stop succeeds", core.RequestTypeMessages, false, "data: {\"type\":\"message_stop\"}\n\n", nil},
		{"interactions non-background without terminal fails", core.RequestTypeGeminiInteractions, false, "event: interaction.created\ndata: {\"event_type\":\"interaction.created\"}\n\n", core.ErrStreamPrematureEOF},
		{"interactions background without terminal succeeds", core.RequestTypeGeminiInteractions, true, "event: interaction.created\ndata: {\"event_type\":\"interaction.created\"}\n\n", nil},
		{"chat completion without DONE succeeds", core.RequestTypeChatCompletion, false, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n", nil},
		{"gemini generateContent without finishReason succeeds", core.RequestTypeGeminiGenerateContent, false, "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hi\"}]}}]}\n\n", nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gctx := &core.GatewayContext{
				Ctx:                   t.Context(),
				Request:               httptest.NewRequest(http.MethodPost, "/", nil),
				ResponseWriter:        httptest.NewRecorder(),
				RequestType:           tc.requestType,
				InteractionBackground: tc.background,
				StartTime:             time.Now(),
				IsStream:              true,
			}
			var opts []PassthroughOption
			if tc.requestType == core.RequestTypeGeminiInteractions {
				opts = append(opts, WithEventObserver(func(ev Event) bool {
					return strings.Contains(ev.Data, "interaction.completed")
				}))
			}
			err := RelayPassthrough(gctx, newScriptedStream(scriptedRead{data: []byte(tc.payload)}), opts...)
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
			} else if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got err=%v, want %v", err, tc.wantErr)
			}
		})
	}
}

type stubTerminalErrorCodec struct {
	err error
}

func (c stubTerminalErrorCodec) PrepareHeaders(*core.GatewayContext) http.Header { return nil }
func (c stubTerminalErrorCodec) ValidateRawPreCommit([]byte) error               { return nil }
func (c stubTerminalErrorCodec) OnEvent(*core.GatewayContext, Event) (Action, error) {
	return Action{
		Outbound:      []OutboundFrame{SSEEventFrame("response.failed", []byte(`{"status":"failed"}`), 0, true)},
		TerminalError: true,
		EmitDone:      true,
		StopReading:   true,
		SkipEOF:       true,
	}, c.err
}
func (c stubTerminalErrorCodec) OnEOF(*core.GatewayContext, usage.Tokens, []byte) (Action, error) {
	return Action{}, nil
}

func TestRelayTranslated_TerminalErrorDeliveredStillReturnsError(t *testing.T) {
	rec := httptest.NewRecorder()
	gctx := &core.GatewayContext{
		Ctx:            t.Context(),
		Request:        httptest.NewRequest(http.MethodPost, "/v1/responses", nil),
		ResponseWriter: rec,
		RequestType:    core.RequestTypeResponses,
		StartTime:      time.Now(),
		IsStream:       true,
	}
	wantErr := errors.New("upstream error event")
	err := RelayTranslated(
		gctx,
		newScriptedStream(scriptedRead{data: []byte("event: error\ndata: {}\n\n")}),
		stubTerminalErrorCodec{err: wantErr},
		WithRequireTerminal(true),
	)
	if !errors.Is(err, wantErr) {
		t.Fatalf("got err=%v, want %v", err, wantErr)
	}
	if !gctx.Delivery.Committed || !gctx.Delivery.TerminalErrorDelivered || gctx.Delivery.Completed {
		t.Fatalf("unexpected delivery state: %+v", gctx.Delivery)
	}
	if !strings.Contains(rec.Body.String(), "event: response.failed") || !strings.Contains(rec.Body.String(), "data: [DONE]") {
		t.Fatalf("unexpected body: %q", rec.Body.String())
	}
	if rec.Header().Get("X-Accel-Buffering") != "no" {
		t.Fatalf("missing X-Accel-Buffering header: %v", rec.Header())
	}
}

func TestSSEFramer_FragmentedCRLFAndContentLength(t *testing.T) {
	framer := newSSEFramer(defaultMaxFrameBytes)
	input := ": keepalive\r\nevent: step.delta\r\ndata: {\"event_type\":\"step.delta\",\"delta\":{\"text\":\"Hello\"}}\r\n\r\n" +
		"data: {\"type\":\"response.output_text.delta\",\"delta\":\"你好\"}\n\n"
	var events []Event
	for i := 0; i < len(input); i++ {
		_, evs, err := framer.feed([]byte{input[i]})
		if err != nil {
			t.Fatalf("byte %d feed err: %v", i, err)
		}
		events = append(events, evs...)
	}
	if len(events) != 2 {
		t.Fatalf("got %d events, want 2: %+v", len(events), events)
	}
	if events[0].Event != "step.delta" || ContentLength("gemini", events[0].Data) != 5 {
		t.Fatalf("unexpected gemini event: %+v", events[0])
	}
	if ContentLength("openai", events[1].Data) != len("你好") {
		t.Fatalf("unexpected responses delta length: %d", ContentLength("openai", events[1].Data))
	}
	if ContentLength("anthropic", `{"delta":{"text":"abc"}}`) != 3 {
		t.Fatal("unexpected anthropic length")
	}
}

type stubBatchValidatingCodec struct {
	validateErr  error
	validateCall int
	onEventCall  int
}

func (c *stubBatchValidatingCodec) PrepareHeaders(*core.GatewayContext) http.Header { return nil }
func (c *stubBatchValidatingCodec) ValidateRawPreCommit([]byte) error               { return nil }
func (c *stubBatchValidatingCodec) ValidateBatchPreCommit(_ *core.GatewayContext, _ []byte, _ []Event) error {
	c.validateCall++
	return c.validateErr
}
func (c *stubBatchValidatingCodec) OnEvent(*core.GatewayContext, Event) (Action, error) {
	c.onEventCall++
	return Action{
		Outbound: []OutboundFrame{SSEDataFrame([]byte(`{"ok":true}`), 2, true)},
	}, nil
}
func (c *stubBatchValidatingCodec) OnEOF(*core.GatewayContext, usage.Tokens, []byte) (Action, error) {
	return Action{}, nil
}

func TestRelayTranslated_BatchPreCommitValidatorRejectsBeforeCommit(t *testing.T) {
	rec := httptest.NewRecorder()
	gctx := &core.GatewayContext{
		Ctx:            t.Context(),
		Request:        httptest.NewRequest(http.MethodPost, "/v1/responses", nil),
		ResponseWriter: rec,
		RequestType:    core.RequestTypeResponses,
		StartTime:      time.Now(),
		IsStream:       true,
	}
	ttftStopped := 0
	gctx.RegisterTTFTimer(func() { ttftStopped++ })

	wantErr := errors.New("batch rejected before commit")
	codec := &stubBatchValidatingCodec{validateErr: wantErr}
	err := RelayTranslated(
		gctx,
		newScriptedStream(scriptedRead{data: []byte("data: {\"text\":\"hi\"}\n\ndata: {\"error\":\"boom\"}\n\n")}),
		codec,
	)
	if !errors.Is(err, wantErr) {
		t.Fatalf("got err=%v, want %v", err, wantErr)
	}
	if codec.validateCall != 1 || codec.onEventCall != 0 {
		t.Fatalf("expected ValidateBatchPreCommit=1 and OnEvent=0, got validate=%d onEvent=%d", codec.validateCall, codec.onEventCall)
	}
	if rec.Body.Len() != 0 || rec.Header().Get("Content-Type") != "" || ttftStopped != 0 || gctx.TTFT != 0 {
		t.Fatalf("expected no commit before rejection: body=%q content-type=%q ttftStopped=%d ttft=%v", rec.Body.String(), rec.Header().Get("Content-Type"), ttftStopped, gctx.TTFT)
	}
	if gctx.Delivery.Committed || gctx.Delivery.Completed {
		t.Fatalf("unexpected delivery state: %+v", gctx.Delivery)
	}
}

func TestContentLength_ReasoningAndThinkingFields(t *testing.T) {
	tests := []struct {
		name     string
		protocol string
		data     string
		want     int
	}{
		{"anthropic text and thinking", "anthropic", `{"delta":{"text":"hi","thinking":"think"}}`, 7},
		{"anthropic thinking only", "anthropic", `{"delta":{"type":"thinking_delta","thinking":"abcde"}}`, 5},
		{"openai reasoning_content", "openai", `{"choices":[{"delta":{"reasoning_content":"reason"}}]}`, 6},
		{"openai reasoning fallback", "openai", `{"choices":[{"delta":{"reasoning":"plan"}}]}`, 4},
		{"openai thinking fallback", "openai", `{"choices":[{"delta":{"thinking":"step"}}]}`, 4},
		{"openai prefers reasoning_content without double counting", "openai", `{"choices":[{"delta":{"content":"ok","reasoning_content":"abc","reasoning":"longer"}}]}`, 5},
		{"gemini interactions thought delta", "gemini", `{"event_type":"step.delta","delta":{"thought":"hmm"}}`, 3},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := ContentLength(tc.protocol, tc.data); got != tc.want {
				t.Errorf("ContentLength(%q, %q) = %d, want %d", tc.protocol, tc.data, got, tc.want)
			}
		})
	}
}
