package llm_test

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.uber.org/zap"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm"
)

type probeTestInvoker struct{}

func (probeTestInvoker) Invoke(gctx *core.GatewayContext) error {
	handled, err := llm.TryMockMessagesProbe(gctx)
	if err != nil {
		return err
	}
	if !handled {
		return fmt.Errorf("expected probe request to be handled")
	}
	return nil
}

func (probeTestInvoker) Endpoint() *core.Endpoint { return nil }

type probeTestInvokerBuilder struct{}

func (probeTestInvokerBuilder) BuildInvoker(*core.InvokerConfig, core.InvokerDependencyResolver) (core.Invoker, error) {
	return probeTestInvoker{}, nil
}

type probeCaptureOutboundFilter struct {
	called       bool
	err          error
	delivery     core.DeliveryState
	inputTokens  int
	outputTokens int
}

func (f *probeCaptureOutboundFilter) Name() string                        { return "probe_capture" }
func (f *probeCaptureOutboundFilter) Order() int                          { return 100 }
func (f *probeCaptureOutboundFilter) Criticality() core.FilterCriticality { return core.BestEffort }
func (f *probeCaptureOutboundFilter) OnResponse(gctx *core.GatewayContext) error {
	f.called = true
	f.err = gctx.Err
	f.delivery = gctx.Delivery
	f.inputTokens = gctx.InputTokens
	f.outputTokens = gctx.OutputTokens
	return nil
}

func TestTryMockMessagesProbe_StreamThroughEngine(t *testing.T) {
	cfg := &core.EngineConfig{
		Pipelines: map[string]*core.PipelineConfig{
			"messages": {
				Name:            "messages",
				RequestTypes:    []core.RequestType{core.RequestTypeMessages},
				OutboundFilters: []string{"probe_capture"},
			},
		},
	}
	capture := &probeCaptureOutboundFilter{}
	eng := core.NewEngine(cfg, nil, nil, nil, zap.NewNop())
	eng.SetInvokerBuilder(probeTestInvokerBuilder{})
	eng.RegisterFilter(capture.Name(), capture)
	if err := eng.Init(); err != nil {
		t.Fatalf("engine init failed: %v", err)
	}

	body := `{"model":"claude-sonnet-4","max_tokens":1,"stream":true,"messages":[{"role":"user","content":"."}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("anthropic-version", "2023-06-01")
	w := httptest.NewRecorder()

	eng.HandleRequest(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("got status=%d, want 200; body=%q", w.Code, w.Body.String())
	}
	if ct := w.Header().Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("got Content-Type=%q, want text/event-stream", ct)
	}
	respBody := w.Body.String()
	if !strings.Contains(respBody, "event: message_start") || !strings.Contains(respBody, "event: message_stop") {
		t.Fatalf("missing expected SSE events in body: %q", respBody)
	}
	if strings.Contains(respBody, "event: error") {
		t.Fatalf("unexpected error event in probe stream body: %q", respBody)
	}
	if !capture.called {
		t.Fatal("expected outbound capture filter to be called")
	}
	if capture.err != nil {
		t.Fatalf("expected gctx.Err == nil, got %v", capture.err)
	}
	if !capture.delivery.Committed || !capture.delivery.Completed {
		t.Fatalf("expected Committed=true and Completed=true, got %+v", capture.delivery)
	}
	if capture.inputTokens != 5 || capture.outputTokens != 1 {
		t.Fatalf("expected tokens (5, 1), got (%d, %d)", capture.inputTokens, capture.outputTokens)
	}
}
