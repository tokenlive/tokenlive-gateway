package core

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/tokenlive/tokenlive-gateway/pkg/policy"
	"go.uber.org/zap"
)

// mockLimitFilter 模拟限流过滤器
type mockLimitFilter struct{}

func (f *mockLimitFilter) Name() string { return "rate_limit" }
func (f *mockLimitFilter) Order() int   { return 20 }
func (f *mockLimitFilter) OnRequest(gctx *GatewayContext) error {
	gctx.Cost = 100.0
	return nil
}

type TestSettleResult struct {
	PromptTokens       int
	CompletionTokens   int
	CachedTokens       int
	TransmittedChars   int
	IsStream           bool
	Err                error
	StatusCode         int
	Delivery           DeliveryState
	APIKey             string
	SelectedEndpointID string
	OriginalModel      string
	DetachedCtxErr     error
}

// mockSettlementFilter 模拟计费结算过滤器
type mockSettlementFilter struct {
	settledChan chan TestSettleResult
}

func (f *mockSettlementFilter) Name() string                   { return "token_settlement" }
func (f *mockSettlementFilter) Order() int                     { return 10 }
func (f *mockSettlementFilter) Criticality() FilterCriticality { return Critical }
func (f *mockSettlementFilter) OnResponse(gctx *GatewayContext) error {
	// 触发字数估算降级结算测试逻辑
	if gctx.IsStream && gctx.OutputTokens == 0 && gctx.TransmittedChars > 0 {
		gctx.OutputTokens = int(float64(gctx.TransmittedChars) * 0.5)
	}
	f.settledChan <- TestSettleResult{
		PromptTokens:       gctx.InputTokens,
		CompletionTokens:   gctx.OutputTokens,
		CachedTokens:       gctx.CachedTokens,
		TransmittedChars:   gctx.TransmittedChars,
		IsStream:           gctx.IsStream,
		Err:                gctx.Err,
		StatusCode:         HTTPStatusCode(gctx.Err),
		Delivery:           gctx.Delivery,
		APIKey:             gctx.APIKey,
		SelectedEndpointID: func() string {
			if gctx.SelectedEndpoint != nil {
				return gctx.SelectedEndpoint.ID
			}
			return ""
		}(),
		OriginalModel:  gctx.OriginalModel,
		DetachedCtxErr: gctx.DetachedContext().Err(),
	}
	return nil
}

func newWSTestEngine(endpoints []*Endpoint, settleChan chan TestSettleResult, reqPolicy *policy.Policy) (*Engine, *mockStateStore, *CircuitBreakerManager) {
	sd := NewStaticDiscovery()
	sd.RegisterService("gpt-4", endpoints)

	ss := newMockStateStore()
	cb := NewCircuitBreakerManager()
	logger := zap.NewNop()

	pipeline := &Pipeline{
		Name:            "responses",
		RequestTypes:    []RequestType{RequestTypeResponses},
		InboundFilters:  []InboundFilter{&mockLimitFilter{}},
		OutboundFilters: []OutboundFilter{&mockSettlementFilter{settledChan: settleChan}},
	}

	engine := newTestEngine(map[string]*Pipeline{"responses": pipeline})
	engine.discovery = sd
	engine.stateStore = ss
	engine.cbManager = cb
	engine.logger = logger
	if reqPolicy != nil {
		engine.policyProvider = &mockPolicyProvider{policy: reqPolicy}
	}
	engine.config = &EngineConfig{
		Pipelines: map[string]*PipelineConfig{
			"responses": {
				Name:            "responses",
				RequestTypes:    []RequestType{RequestTypeResponses},
				InboundFilters:  []string{"rate_limit"},
				OutboundFilters: []string{"token_settlement"},
				Invoker: InvokerConfig{
					Type:         "cluster",
					Routers:      []string{"capability"},
					LoadBalancer: "round_robin",
				},
			},
		},
	}
	return engine, ss, cb
}

func singleFailureCBPolicy() *policy.Policy {
	return &policy.Policy{
		CircuitBreakPolicies: []*policy.CircuitBreakPolicy{
			{
				Level:                   "ENDPOINT",
				SlidingWindowType:       "count",
				SlidingWindowSize:       1,
				MinCallsThreshold:       1,
				FailureRateThreshold:    1,
				WaitDurationInOpenState: 60000,
			},
		},
	}
}

func TestEngine_HandleWebSocketRequest_SuccessFlow(t *testing.T) {
	upgrader := websocket.Upgrader{}
	upstreamServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		for {
			mt, p, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var req map[string]interface{}
			if err := json.Unmarshal(p, &req); err == nil && req["type"] == "response.create" {
				_ = conn.WriteMessage(mt, []byte(`{"type": "response.created", "response": {"id": "resp_ws_123", "model": "gpt-4"}}`))
				time.Sleep(10 * time.Millisecond)
				// Omit response_id to verify single-active-turn fallback attribution
				_ = conn.WriteMessage(mt, []byte(`{"type": "response.output_text.delta", "delta": "Hello World"}`))
				time.Sleep(10 * time.Millisecond)
				_ = conn.WriteMessage(mt, []byte(`{
					"type": "response.done",
					"response": {
						"id": "resp_ws_123",
						"model": "gpt-4-turbo",
						"usage": {"input_tokens": 5, "output_tokens": 10, "input_tokens_details": {"cached_tokens": 3}}
					}
				}`))
			}
		}
	}))
	defer upstreamServer.Close()

	ep := &Endpoint{
		ID:               "ep-ws-test",
		Provider:         "openai",
		Model:            "gpt-4",
		URL:              upstreamServer.URL,
		RequestTypes:     []RequestType{RequestTypeResponses},
		ProviderProtocol: "openai",
	}

	settleChan := make(chan TestSettleResult, 5)
	engine, _, _ := newWSTestEngine([]*Endpoint{ep}, settleChan, nil)

	gatewayServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.ToLower(r.Header.Get("Upgrade")) == "websocket" {
			engine.HandleWebSocketRequest(w, r)
			return
		}
		http.Error(w, "not websocket", http.StatusBadRequest)
	}))
	defer gatewayServer.Close()

	gatewayWSURL := "ws" + strings.TrimPrefix(gatewayServer.URL, "http") + "/v1/responses?model=gpt-4"
	headers := http.Header{"Authorization": []string{"Bearer sk-ws-client-key"}}
	clientConn, _, err := websocket.DefaultDialer.Dial(gatewayWSURL, headers)
	assert.NoError(t, err)
	defer clientConn.Close()

	assert.NoError(t, clientConn.WriteMessage(websocket.TextMessage, []byte(`{"type": "response.create", "response": {"modalities": ["text"]}}`)))

	var eventsReceived []string
	var doneWG sync.WaitGroup
	doneWG.Add(1)
	go func() {
		defer doneWG.Done()
		for {
			_, p, err := clientConn.ReadMessage()
			if err != nil {
				return
			}
			var header struct {
				Type string `json:"type"`
			}
			if json.Unmarshal(p, &header) == nil {
				eventsReceived = append(eventsReceived, header.Type)
				if header.Type == "response.done" {
					return
				}
			}
		}
	}()
	doneWG.Wait()

	assert.Contains(t, eventsReceived, "response.created")
	assert.Contains(t, eventsReceived, "response.output_text.delta")
	assert.Contains(t, eventsReceived, "response.done")

	select {
	case res := <-settleChan:
		assert.NoError(t, res.Err)
		assert.Equal(t, http.StatusOK, res.StatusCode)
		assert.Equal(t, 5, res.PromptTokens)
		assert.Equal(t, 10, res.CompletionTokens)
		assert.Equal(t, 3, res.CachedTokens)
		assert.Equal(t, len("Hello World"), res.TransmittedChars)
		assert.True(t, res.Delivery.Committed)
		assert.True(t, res.Delivery.Completed)
		assert.Equal(t, "resp_ws_123", res.Delivery.ResponseID)
		assert.Equal(t, "gpt-4-turbo", res.Delivery.ResponseModel)
		assert.Equal(t, "ep-ws-test", res.SelectedEndpointID)
		assert.Equal(t, "sk-ws-client-key", res.APIKey)
		assert.Equal(t, "gpt-4", res.OriginalModel)
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for settlement filter execution")
	}
}

func TestEngine_HandleWebSocketRequest_PrematureDisconnect_LengthFallback(t *testing.T) {
	upgrader := websocket.Upgrader{}
	upstreamServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		mt, p, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var req map[string]interface{}
		if json.Unmarshal(p, &req) == nil && req["type"] == "response.create" {
			_ = conn.WriteMessage(mt, []byte(`{"type": "response.created", "response": {"id": "resp_ws_disconnect", "model": "gpt-4"}}`))
			time.Sleep(10 * time.Millisecond)
			_ = conn.WriteMessage(mt, []byte(`{"type": "response.output_text.delta", "response_id": "resp_ws_disconnect", "delta": "PartialTextContent"}`))
			time.Sleep(2 * time.Second)
		}
	}))
	defer upstreamServer.Close()

	ep := &Endpoint{
		ID:               "ep-ws-disconnect",
		Provider:         "openai",
		Model:            "gpt-4",
		URL:              upstreamServer.URL,
		RequestTypes:     []RequestType{RequestTypeResponses},
		ProviderProtocol: "openai",
	}

	settleChan := make(chan TestSettleResult, 5)
	engine, _, cb := newWSTestEngine([]*Endpoint{ep}, settleChan, singleFailureCBPolicy())

	gatewayServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.ToLower(r.Header.Get("Upgrade")) == "websocket" {
			engine.HandleWebSocketRequest(w, r)
			return
		}
	}))
	defer gatewayServer.Close()

	gatewayWSURL := "ws" + strings.TrimPrefix(gatewayServer.URL, "http") + "/v1/responses?model=gpt-4"
	clientConn, _, err := websocket.DefaultDialer.Dial(gatewayWSURL, nil)
	assert.NoError(t, err)

	assert.NoError(t, clientConn.WriteMessage(websocket.TextMessage, []byte(`{"type": "response.create"}`)))

	_, p, err := clientConn.ReadMessage()
	assert.NoError(t, err)
	assert.Contains(t, string(p), "response.created")

	_, p, err = clientConn.ReadMessage()
	assert.NoError(t, err)
	assert.Contains(t, string(p), "response.output_text.delta")

	// Simulate downstream client disconnect
	clientConn.Close()

	select {
	case res := <-settleChan:
		assert.True(t, errors.Is(res.Err, ErrClientDisconnected), "expected ErrClientDisconnected, got %v", res.Err)
		assert.Equal(t, StatusClientClosedRequest, res.StatusCode)
		assert.Equal(t, 9, res.CompletionTokens)
		assert.Equal(t, 0, res.PromptTokens)
		assert.Equal(t, len("PartialTextContent"), res.TransmittedChars)
		assert.True(t, res.IsStream)
		assert.True(t, res.Delivery.Committed)
		assert.False(t, res.Delivery.Completed)
		assert.NotEqual(t, CircuitOpen, cb.GetState(ep.ID))
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for length fallback settlement")
	}
}

func TestEngine_HandleWebSocketRequest_ResponseCompletedAndDeduplication(t *testing.T) {
	cases := []struct {
		name      string
		terminals []string
	}{
		{
			name: "completed only",
			terminals: []string{
				`{"type":"response.completed","response":{"id":"resp_comp_1","model":"gpt-4","usage":{"input_tokens":8,"output_tokens":4}}}`,
			},
		},
		{
			name: "done followed by completed settles once",
			terminals: []string{
				`{"type":"response.done","response":{"id":"resp_comp_1","model":"gpt-4","usage":{"input_tokens":8,"output_tokens":4}}}`,
				`{"type":"response.completed","response":{"id":"resp_comp_1","model":"gpt-4","usage":{"input_tokens":8,"output_tokens":4}}}`,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			upgrader := websocket.Upgrader{}
			upstreamServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer conn.Close()
				mt, _, err := conn.ReadMessage()
				if err != nil {
					return
				}
				_ = conn.WriteMessage(mt, []byte(`{"type":"response.created","response":{"id":"resp_comp_1","model":"gpt-4"}}`))
				for _, term := range tc.terminals {
					_ = conn.WriteMessage(mt, []byte(term))
				}
			}))
			defer upstreamServer.Close()

			ep := &Endpoint{ID: "ep-ws-comp", Provider: "openai", Model: "gpt-4", URL: upstreamServer.URL, RequestTypes: []RequestType{RequestTypeResponses}, ProviderProtocol: "openai"}
			settleChan := make(chan TestSettleResult, 4)
			engine, _, _ := newWSTestEngine([]*Endpoint{ep}, settleChan, nil)

			gatewayServer := httptest.NewServer(http.HandlerFunc(engine.HandleWebSocketRequest))
			defer gatewayServer.Close()

			gatewayWSURL := "ws" + strings.TrimPrefix(gatewayServer.URL, "http") + "/v1/responses?model=gpt-4"
			clientConn, _, err := websocket.DefaultDialer.Dial(gatewayWSURL, nil)
			assert.NoError(t, err)
			defer clientConn.Close()

			assert.NoError(t, clientConn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create"}`)))

			select {
			case res := <-settleChan:
				assert.NoError(t, res.Err)
				assert.True(t, res.Delivery.Completed)
				assert.Equal(t, 8, res.PromptTokens)
				assert.Equal(t, 4, res.CompletionTokens)
			case <-time.After(2 * time.Second):
				t.Fatal("timeout waiting for terminal settlement")
			}

			// Ensure no duplicate settlement arrives
			select {
			case dup := <-settleChan:
				t.Fatalf("expected exactly one settlement, got duplicate: %+v", dup)
			case <-time.After(80 * time.Millisecond):
			}
		})
	}
}

func TestEngine_HandleWebSocketRequest_UpstreamDisconnectMarksErrorAndTripsBreaker(t *testing.T) {
	upgrader := websocket.Upgrader{}
	upstreamServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		_, _, err = conn.ReadMessage()
		if err != nil {
			_ = conn.Close()
			return
		}
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.created","response":{"id":"resp_up_drop","model":"gpt-4"}}`))
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.output_text.delta","response_id":"resp_up_drop","delta":"abc"}}`))
		time.Sleep(15 * time.Millisecond)
		// Drop upstream connection before sending any terminal event
		_ = conn.UnderlyingConn().Close()
	}))
	defer upstreamServer.Close()

	ep := &Endpoint{ID: "ep-ws-updrop", Provider: "openai", Model: "gpt-4", URL: upstreamServer.URL, RequestTypes: []RequestType{RequestTypeResponses}, ProviderProtocol: "openai"}
	settleChan := make(chan TestSettleResult, 4)
	engine, _, cb := newWSTestEngine([]*Endpoint{ep}, settleChan, singleFailureCBPolicy())

	gatewayServer := httptest.NewServer(http.HandlerFunc(engine.HandleWebSocketRequest))
	defer gatewayServer.Close()

	gatewayWSURL := "ws" + strings.TrimPrefix(gatewayServer.URL, "http") + "/v1/responses?model=gpt-4"
	clientConn, _, err := websocket.DefaultDialer.Dial(gatewayWSURL, nil)
	assert.NoError(t, err)
	defer clientConn.Close()

	assert.NoError(t, clientConn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create"}`)))

	select {
	case res := <-settleChan:
		assert.Error(t, res.Err)
		assert.False(t, errors.Is(res.Err, ErrClientDisconnected), "upstream drop must not be classified as client disconnect: %v", res.Err)
		assert.NoError(t, res.DetachedCtxErr)
		assert.False(t, res.Delivery.Completed)
		assert.Equal(t, CircuitOpen, cb.GetState(ep.ID))
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for upstream-disconnect settlement")
	}
}

func TestEngine_HandleWebSocketRequest_ResponseFailedTerminalEvent(t *testing.T) {
	upgrader := websocket.Upgrader{}
	upstreamServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		mt, _, err := conn.ReadMessage()
		if err != nil {
			return
		}
		_ = conn.WriteMessage(mt, []byte(`{"type":"response.created","response":{"id":"resp_fail_1","model":"gpt-4"}}`))
		_ = conn.WriteMessage(mt, []byte(`{"type":"response.failed","response":{"id":"resp_fail_1","model":"gpt-4","error":{"message":"model overloaded"}}}`))
	}))
	defer upstreamServer.Close()

	ep := &Endpoint{ID: "ep-ws-fail", Provider: "openai", Model: "gpt-4", URL: upstreamServer.URL, RequestTypes: []RequestType{RequestTypeResponses}, ProviderProtocol: "openai"}
	settleChan := make(chan TestSettleResult, 4)
	engine, _, cb := newWSTestEngine([]*Endpoint{ep}, settleChan, singleFailureCBPolicy())

	gatewayServer := httptest.NewServer(http.HandlerFunc(engine.HandleWebSocketRequest))
	defer gatewayServer.Close()

	gatewayWSURL := "ws" + strings.TrimPrefix(gatewayServer.URL, "http") + "/v1/responses?model=gpt-4"
	clientConn, _, err := websocket.DefaultDialer.Dial(gatewayWSURL, nil)
	assert.NoError(t, err)
	defer clientConn.Close()

	assert.NoError(t, clientConn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create"}`)))

	select {
	case res := <-settleChan:
		assert.Error(t, res.Err)
		assert.Contains(t, res.Err.Error(), "model overloaded")
		assert.False(t, errors.Is(res.Err, ErrClientDisconnected))
		assert.True(t, res.Delivery.TerminalErrorDelivered)
		assert.False(t, res.Delivery.Completed)
		assert.Equal(t, CircuitOpen, cb.GetState(ep.ID))
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for response.failed settlement")
	}

	select {
	case dup := <-settleChan:
		t.Fatalf("expected single settlement for response.failed, got duplicate: %+v", dup)
	case <-time.After(80 * time.Millisecond):
	}
}

func TestEngine_HandleWebSocketRequest_HandshakeRetryAndObservation(t *testing.T) {
	badServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "bad gateway", http.StatusBadGateway)
	}))
	defer badServer.Close()

	upgrader := websocket.Upgrader{}
	goodServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		mt, _, err := conn.ReadMessage()
		if err != nil {
			return
		}
		_ = conn.WriteMessage(mt, []byte(`{"type":"response.created","response":{"id":"resp_retry_ok","model":"gpt-4"}}`))
		_ = conn.WriteMessage(mt, []byte(`{"type":"response.completed","response":{"id":"resp_retry_ok","usage":{"input_tokens":2,"output_tokens":3}}}`))
	}))
	defer goodServer.Close()

	epBad := &Endpoint{ID: "ep-ws-bad", Provider: "openai", Model: "gpt-4", URL: badServer.URL, RequestTypes: []RequestType{RequestTypeResponses}, ProviderProtocol: "openai"}
	epGood := &Endpoint{ID: "ep-ws-good", Provider: "openai", Model: "gpt-4", URL: goodServer.URL, RequestTypes: []RequestType{RequestTypeResponses}, ProviderProtocol: "openai"}

	settleChan := make(chan TestSettleResult, 4)
	engine, ss, cb := newWSTestEngine([]*Endpoint{epBad, epGood}, settleChan, singleFailureCBPolicy())

	gatewayServer := httptest.NewServer(http.HandlerFunc(engine.HandleWebSocketRequest))
	defer gatewayServer.Close()

	gatewayWSURL := "ws" + strings.TrimPrefix(gatewayServer.URL, "http") + "/v1/responses?model=gpt-4"
	clientConn, _, err := websocket.DefaultDialer.Dial(gatewayWSURL, nil)
	assert.NoError(t, err)
	defer clientConn.Close()

	assert.NoError(t, clientConn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create"}`)))

	select {
	case res := <-settleChan:
		assert.NoError(t, res.Err)
		assert.Equal(t, "ep-ws-good", res.SelectedEndpointID)
		assert.Equal(t, 2, res.PromptTokens)
		assert.Equal(t, 3, res.CompletionTokens)
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for retry settlement")
	}

	assert.Equal(t, CircuitOpen, cb.GetState(epBad.ID))
	ss.mu.Lock()
	_, recorded := ss.latency[epGood.ID]
	ss.mu.Unlock()
	assert.True(t, recorded, "expected latency recorded for winning endpoint %s", epGood.ID)
}
