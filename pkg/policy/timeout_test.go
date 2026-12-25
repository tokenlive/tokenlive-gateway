package policy_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/stream"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/upstream"
	"github.com/tokenlive/tokenlive-gateway/pkg/policy"
)

func TestTimeoutPolicy_FirstByteTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		time.Sleep(150 * time.Millisecond)
		_, _ = w.Write([]byte("data: hello\n\n"))
	}))
	defer server.Close()

	gctx := &core.GatewayContext{
		Ctx:            context.Background(),
		Request:        httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
		ResponseWriter: httptest.NewRecorder(),
		RequestType:    core.RequestTypeChatCompletion,
		StartTime:      time.Now(),
		IsStream:       true,
		Policy: &policy.Policy{
			InvocationPolicy: &policy.InvocationPolicy{
				RetryPolicy: &policy.RetryPolicy{
					ConnectTimeout: 10,
					TtftTimeout:    30,
					TotalTimeout:   1000,
				},
			},
		},
	}

	resp, err := upstream.Call(gctx, upstream.Request{
		Client: server.Client(),
		URL:    server.URL,
		Body:   []byte(`{}`),
	})
	if err != nil {
		if !errors.Is(err, core.ErrGatewayFirstByteTimeout) {
			t.Fatalf("expected ErrGatewayFirstByteTimeout, got %v", err)
		}
		return
	}
	err = stream.RelayPassthrough(gctx, resp)
	if !errors.Is(err, core.ErrGatewayFirstByteTimeout) {
		t.Fatalf("expected ErrGatewayFirstByteTimeout during stream read, got %v", err)
	}
}

func TestTimeoutPolicy_FirstByteArrived(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()

		time.Sleep(5 * time.Millisecond)
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"))
		w.(http.Flusher).Flush()

		time.Sleep(80 * time.Millisecond)
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		w.(http.Flusher).Flush()
	}))
	defer server.Close()

	gctx := &core.GatewayContext{
		Ctx:            context.Background(),
		Request:        httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
		ResponseWriter: httptest.NewRecorder(),
		RequestType:    core.RequestTypeChatCompletion,
		StartTime:      time.Now(),
		IsStream:       true,
		Policy: &policy.Policy{
			InvocationPolicy: &policy.InvocationPolicy{
				RetryPolicy: &policy.RetryPolicy{
					ConnectTimeout: 10,
					TtftTimeout:    25,
					TotalTimeout:   1000,
				},
			},
		},
	}

	resp, err := upstream.Call(gctx, upstream.Request{
		Client: server.Client(),
		URL:    server.URL,
		Body:   []byte(`{}`),
	})
	if err != nil {
		t.Fatalf("unexpected Call error: %v", err)
	}
	if err := stream.RelayPassthrough(gctx, resp); err != nil {
		t.Fatalf("unexpected RelayPassthrough error: %v", err)
	}
	if gctx.TTFT == 0 || !gctx.Delivery.Committed {
		t.Fatalf("expected TTFT > 0 and Committed=true, got TTFT=%v delivery=%+v", gctx.TTFT, gctx.Delivery)
	}
}

func TestTimeoutPolicy_ReadIdleTimeout_Triggered(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()

		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"first\"}}]}\n\n"))
		w.(http.Flusher).Flush()

		time.Sleep(120 * time.Millisecond)
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"second\"}}]}\n\n"))
	}))
	defer server.Close()

	gctx := &core.GatewayContext{
		Ctx:            context.Background(),
		Request:        httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
		ResponseWriter: httptest.NewRecorder(),
		RequestType:    core.RequestTypeChatCompletion,
		StartTime:      time.Now(),
		IsStream:       true,
		Policy: &policy.Policy{
			InvocationPolicy: &policy.InvocationPolicy{
				RetryPolicy: &policy.RetryPolicy{
					IdleTimeout:  30,
					TotalTimeout: 1000,
				},
			},
		},
	}

	resp, err := upstream.Call(gctx, upstream.Request{
		Client: server.Client(),
		URL:    server.URL,
		Body:   []byte(`{}`),
	})
	if err != nil {
		t.Fatalf("unexpected Call error: %v", err)
	}
	err = stream.RelayPassthrough(gctx, resp)
	if !errors.Is(err, core.ErrStreamIdleTimeout) {
		t.Fatalf("expected ErrStreamIdleTimeout, got %v", err)
	}
}

func TestTimeoutPolicy_ReadIdleTimeout_NotTriggered(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()

		for i := 0; i < 3; i++ {
			time.Sleep(15 * time.Millisecond)
			_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"chunk\"}}]}\n\n"))
			w.(http.Flusher).Flush()
		}
	}))
	defer server.Close()

	gctx := &core.GatewayContext{
		Ctx:            context.Background(),
		Request:        httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
		ResponseWriter: httptest.NewRecorder(),
		RequestType:    core.RequestTypeChatCompletion,
		StartTime:      time.Now(),
		IsStream:       true,
		Policy: &policy.Policy{
			InvocationPolicy: &policy.InvocationPolicy{
				RetryPolicy: &policy.RetryPolicy{
					IdleTimeout:  60,
					TotalTimeout: 1000,
				},
			},
		},
	}

	resp, err := upstream.Call(gctx, upstream.Request{
		Client: server.Client(),
		URL:    server.URL,
		Body:   []byte(`{}`),
	})
	if err != nil {
		t.Fatalf("unexpected Call error: %v", err)
	}
	if err := stream.RelayPassthrough(gctx, resp); err != nil {
		t.Fatalf("unexpected RelayPassthrough error: %v", err)
	}
}

func TestTimeoutPolicy_ReadIdleTimeout_Coexistence(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()

		for i := 0; i < 20; i++ {
			time.Sleep(10 * time.Millisecond)
			_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"live\"}}]}\n\n"))
			w.(http.Flusher).Flush()
		}
	}))
	defer server.Close()

	totalCtx, totalCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer totalCancel()

	gctx := &core.GatewayContext{
		Ctx:            totalCtx,
		Request:        httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
		ResponseWriter: httptest.NewRecorder(),
		RequestType:    core.RequestTypeChatCompletion,
		StartTime:      time.Now(),
		IsStream:       true,
		Policy: &policy.Policy{
			InvocationPolicy: &policy.InvocationPolicy{
				RetryPolicy: &policy.RetryPolicy{
					IdleTimeout:  120,
					TotalTimeout: 1000,
				},
			},
		},
	}

	resp, err := upstream.Call(gctx, upstream.Request{
		Client: server.Client(),
		URL:    server.URL,
		Body:   []byte(`{}`),
	})
	if err != nil {
		return
	}
	err = stream.RelayPassthrough(gctx, resp)
	if err == nil {
		t.Fatal("expected total timeout to interrupt streaming")
	}
	if errors.Is(err, core.ErrStreamIdleTimeout) {
		t.Fatalf("expected total timeout rather than idle timeout, got %v", err)
	}
}
