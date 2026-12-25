package core

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"fmt"

	"github.com/tokenlive/tokenlive-gateway/pkg/compensation"
	"github.com/tokenlive/tokenlive-gateway/pkg/policy"

	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// ===== 测试辅助 mock =====

type testInvokerBuilder struct{}

func (b *testInvokerBuilder) BuildInvoker(cfg *InvokerConfig, r InvokerDependencyResolver) (Invoker, error) {
	routers := r.ResolveRouters(cfg.Routers)
	lb := r.ResolveLoadBalancer("") // default round_robin
	return &testClusterInvoker{
		discovery:  r.Discovery(),
		routers:    routers,
		lb:         lb,
		stateStore: r.StateStore(),
	}, nil
}

type testClusterInvoker struct {
	discovery  Discovery
	routers    []Router
	lb         LoadBalancer
	stateStore StateStore
}

func (ci *testClusterInvoker) Invoke(gctx *GatewayContext) error {
	eps, err := ci.discovery.List(gctx.Ctx, gctx.Model)
	if err != nil {
		return err
	}
	for _, r := range ci.routers {
		eps = r.Route(gctx, eps)
	}
	if len(eps) == 0 {
		return fmt.Errorf("no available endpoint")
	}
	selected := ci.lb.Select(gctx, eps)
	if selected == nil {
		return fmt.Errorf("no available endpoint")
	}
	return selected.Invoke(gctx)
}

func (ci *testClusterInvoker) Endpoint() *Endpoint {
	return nil
}

// testInboundFilter 可控的 InboundFilter mock
type testInboundFilter struct {
	name     string
	order    int
	onReqErr error
	called   bool
}

func (f *testInboundFilter) Name() string { return f.name }
func (f *testInboundFilter) Order() int   { return f.order }
func (f *testInboundFilter) OnRequest(gctx *GatewayContext) error {
	f.called = true
	return f.onReqErr
}

// testOutboundFilter 可控的 OutboundFilter mock
type testOutboundFilter struct {
	name     string
	order    int
	onResErr error
	called   bool
}

func (f *testOutboundFilter) Name() string                   { return f.name }
func (f *testOutboundFilter) Order() int                     { return f.order }
func (f *testOutboundFilter) Criticality() FilterCriticality { return BestEffort }
func (f *testOutboundFilter) OnResponse(gctx *GatewayContext) error {
	f.called = true
	return f.onResErr
}

// testHTTPError 带 Code() 方法的错误，用于测试 getErrorCode 的 interface 路径
type testHTTPError struct {
	code    int
	message string
}

func (e *testHTTPError) Error() string { return e.message }
func (e *testHTTPError) Code() int     { return e.code }

// reflectHTTPError 模拟 filters.HTTPError：有 Code int 字段但无 Code() 方法
// 用于测试 getErrorCode 的 reflect 路径
type reflectHTTPError struct {
	Code    int
	Message string
}

func (e *reflectHTTPError) Error() string { return e.Message }

// newTestEngine 创建用于测试的 Engine，手动设置 pipelines
func newTestEngine(pipelines map[string]*Pipeline) *Engine {
	logger, _ := zap.NewDevelopment()
	ctx, cancel := context.WithCancel(context.Background())
	e := &Engine{
		config:          &EngineConfig{},
		discovery:       &mockDiscovery{endpoints: []*Endpoint{{ID: "ep-1", Provider: "openai", Model: "gpt-4"}}},
		pipelines:       pipelines,
		stateStore:      newMockStateStore(),
		logger:          logger,
		filterRegistry:  make(map[string]interface{}),
		routerFactories: make(map[string]RouterFactory),
		lbFactories:     make(map[string]LoadBalancerFactory),
		ctx:             ctx,
		cancel:          cancel,
	}
	registerTestDefaults(e)
	return e
}

// registerTestDefaults 注册测试用的默认 Router/LB 工厂
func registerTestDefaults(e *Engine) {
	e.RegisterRouterFactory("capability", func(cfg RouterConfig, _ StateStore, _ *zap.Logger) Router {
		return &testCapabilityRouter{}
	})
	e.RegisterRouterFactory("circuit_breaker", func(cfg RouterConfig, ss StateStore, logger *zap.Logger) Router {
		return &testCircuitBreakerRouter{stateStore: ss, logger: logger}
	})
	e.RegisterLoadBalancerFactory("round_robin", func(_ StateStore) LoadBalancer {
		return &testRoundRobin{}
	})
}

// ===== TestResolveRequestType =====

func TestResolveRequestType(t *testing.T) {
	tests := []struct {
		path string
		want RequestType
	}{
		{"/v1/chat/completions", RequestTypeChatCompletion},
		{"/v1/messages", RequestTypeMessages},
		{"/v1/embeddings", RequestTypeEmbedding},
		{"/v1/images/generations", RequestTypeImageGeneration},
		{"/v1/responses", RequestTypeResponses},
		{"/v1beta/models/gemini-2.5-flash:generateContent", RequestTypeGeminiGenerateContent},
		{"/v1beta/models/gemini-2.5-flash:streamGenerateContent", RequestTypeGeminiGenerateContent},
		{"/v1/interactions", RequestTypeGeminiInteractions},
		{"/v1beta/interactions", RequestTypeGeminiInteractions},
		{"/v1beta/interactions/int_1", RequestTypeGeminiInteractions},
		{"/v1beta/interactions/int_1/cancel", RequestTypeGeminiInteractions},
		{"/unknown/path", RequestTypeChatCompletion}, // default
		{"", RequestTypeChatCompletion},              // empty path -> default
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			got := resolveRequestType(tt.path)
			if got != tt.want {
				t.Errorf("resolveRequestType(%q) = %q, want %q", tt.path, got, tt.want)
			}
		})
	}
}

func TestParseRequest_GeminiModelAndStreamFromPath(t *testing.T) {
	tests := []struct {
		name       string
		path       string
		body       string
		wantModel  string
		wantStream bool
	}{
		{
			name:       "generate content extracts model from URL and ignores body model",
			path:       "/v1beta/models/gemini-2.5-flash:generateContent",
			body:       `{"model":"ignored","contents":[{"parts":[{"text":"hi"}]}],"stream":true}`,
			wantModel:  "gemini-2.5-flash",
			wantStream: false,
		},
		{
			name:       "stream generate content sets stream from URL suffix",
			path:       "/v1beta/models/gemini-2.5-flash:streamGenerateContent?alt=sse",
			body:       `{"contents":[{"parts":[{"text":"hi"}]}],"stream":false}`,
			wantModel:  "gemini-2.5-flash",
			wantStream: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := &Engine{}
			req := httptest.NewRequest(http.MethodPost, tt.path, strings.NewReader(tt.body))
			gctx := AcquireContext(httptest.NewRecorder(), req)
			defer ReleaseContext(gctx)

			if err := e.parseRequest(gctx); err != nil {
				t.Fatalf("parseRequest returned error: %v", err)
			}
			if gctx.RequestType != RequestTypeGeminiGenerateContent {
				t.Fatalf("RequestType=%s, want %s", gctx.RequestType, RequestTypeGeminiGenerateContent)
			}
			if gctx.Model != tt.wantModel {
				t.Fatalf("Model=%q, want %q", gctx.Model, tt.wantModel)
			}
			if gctx.OriginalModel != tt.wantModel {
				t.Fatalf("OriginalModel=%q, want %q", gctx.OriginalModel, tt.wantModel)
			}
			if gctx.IsStream != tt.wantStream {
				t.Fatalf("IsStream=%v, want %v", gctx.IsStream, tt.wantStream)
			}
		})
	}
}

func TestParseRequestReadsAPIKeyIdentityHeaders(t *testing.T) {
	e := &Engine{}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o"}`))
	req.Header.Set("Authorization", "Bearer tl_live_test")
	req.Header.Set("X-API-Key-ID", "ak_1")
	req.Header.Set("X-API-Key-Hash", "hash_1")
	req.Header.Set("X-Workspace-ID", "wsp_1")

	gctx := AcquireContext(httptest.NewRecorder(), req)
	defer ReleaseContext(gctx)

	if err := e.parseRequest(gctx); err != nil {
		t.Fatalf("parseRequest returned error: %v", err)
	}
	if gctx.APIKeyID != "ak_1" {
		t.Fatalf("APIKeyID = %q, want ak_1", gctx.APIKeyID)
	}
	if gctx.APIKeyHash != "hash_1" {
		t.Fatalf("APIKeyHash = %q, want hash_1", gctx.APIKeyHash)
	}
}

// ===== TestExtractModel / TestExtractStream =====

func TestExtractModel(t *testing.T) {
	engine := &Engine{}

	tests := []struct {
		name string
		body string
		want string
	}{
		{"normal", `{"model":"gpt-4","messages":[]}`, "gpt-4"},
		{"empty model", `{"model":""}`, ""},
		{"no model field", `{"messages":[]}`, ""},
		{"invalid json", `{broken`, ""},
		{"empty body", "", ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := engine.extractModel([]byte(tt.body))
			if got != tt.want {
				t.Errorf("extractModel(%q) = %q, want %q", tt.body, got, tt.want)
			}
		})
	}
}

func TestExtractStream(t *testing.T) {
	engine := &Engine{}

	tests := []struct {
		name string
		body string
		want bool
	}{
		{"stream true", `{"model":"gpt-4","stream":true}`, true},
		{"stream false", `{"model":"gpt-4","stream":false}`, false},
		{"no stream field", `{"model":"gpt-4"}`, false},
		{"invalid json", `{broken`, false},
		{"empty body", "", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := engine.extractStream([]byte(tt.body))
			if got != tt.want {
				t.Errorf("extractStream(%q) = %v, want %v", tt.body, got, tt.want)
			}
		})
	}
}

// ===== TestEngine_Init =====

func TestEngine_Init(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	ss := newMockStateStore()
	discovery := &mockDiscovery{endpoints: []*Endpoint{{ID: "ep-1", Provider: "openai", Model: "gpt-4"}}}

	config := &EngineConfig{
		Pipelines: map[string]*PipelineConfig{
			"default": {
				Name:            "default",
				RequestTypes:    []RequestType{RequestTypeChatCompletion},
				InboundFilters:  []string{"test_inbound"},
				OutboundFilters: []string{"test_outbound"},
				Invoker: InvokerConfig{
					Type: "cluster",
				},
			},
		},
	}

	engine := NewEngine(config, discovery, ss, nil, logger)
	engine.SetInvokerBuilder(&testInvokerBuilder{})
	registerTestDefaults(engine)

	// 注册 filter
	inbound := &testInboundFilter{name: "test_inbound", order: 10}
	outbound := &testOutboundFilter{name: "test_outbound", order: 10}
	engine.RegisterFilter("test_inbound", inbound)
	engine.RegisterFilter("test_outbound", outbound)

	err := engine.Init()
	if err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	if len(engine.pipelines) != 1 {
		t.Fatalf("expected 1 pipeline, got %d", len(engine.pipelines))
	}

	p := engine.pipelines["default"]
	if p == nil {
		t.Fatal("expected 'default' pipeline")
	}
	if p.Name != "default" {
		t.Errorf("pipeline name = %q, want %q", p.Name, "default")
	}
	if len(p.InboundFilters) != 1 {
		t.Errorf("expected 1 inbound filter, got %d", len(p.InboundFilters))
	}
	if len(p.OutboundFilters) != 1 {
		t.Errorf("expected 1 outbound filter, got %d", len(p.OutboundFilters))
	}
	if p.Invoker == nil {
		t.Error("expected Invoker to be set")
	}
}

func TestEngine_Init_MissingFilter(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	ss := newMockStateStore()
	discovery := &mockDiscovery{endpoints: []*Endpoint{}}

	config := &EngineConfig{
		Pipelines: map[string]*PipelineConfig{
			"default": {
				Name:           "default",
				RequestTypes:   []RequestType{RequestTypeChatCompletion},
				InboundFilters: []string{"nonexistent"},
				Invoker:        InvokerConfig{Type: "cluster"},
			},
		},
	}

	engine := NewEngine(config, discovery, ss, nil, logger)
	engine.SetInvokerBuilder(&testInvokerBuilder{})
	registerTestDefaults(engine)
	// 不注册 filter

	err := engine.Init()
	if err == nil {
		t.Fatal("expected error for missing filter")
	}
	if !strings.Contains(err.Error(), "nonexistent") {
		t.Errorf("expected error to mention filter name, got: %v", err)
	}
}

// ===== TestEngine_HandleRequest =====

func TestEngine_HandleRequest(t *testing.T) {
	ep := &Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4", RequestTypes: []RequestType{RequestTypeChatCompletion}}
	provider := &mockProvider{name: "openai"}
	discovery := &mockDiscovery{endpoints: []*Endpoint{ep}}
	lb := &mockLoadBalancer{provider: provider}
	ss := newMockStateStore()
	logger, _ := zap.NewDevelopment()

	engine := &Engine{
		config:    &EngineConfig{},
		discovery: discovery,
		pipelines: map[string]*Pipeline{
			"default": {
				Name:         "default",
				RequestTypes: []RequestType{RequestTypeChatCompletion},
				Invoker: &testClusterInvoker{
					discovery:  discovery,
					routers:    []Router{},
					lb:         lb,
					stateStore: ss,
				},
			},
		},
		stateStore:      ss,
		logger:          logger,
		filterRegistry:  make(map[string]interface{}),
		routerFactories: make(map[string]RouterFactory),
		lbFactories:     make(map[string]LoadBalancerFactory),
	}

	body := `{"model":"gpt-4","messages":[{"role":"user","content":"hello"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	w := httptest.NewRecorder()

	engine.HandleRequest(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", w.Code)
	}
}

func TestEngine_HandleRequest_NoPipeline(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	ss := newMockStateStore()

	engine := &Engine{
		config:          &EngineConfig{},
		discovery:       &mockDiscovery{endpoints: []*Endpoint{}},
		pipelines:       map[string]*Pipeline{}, // 空 pipelines
		stateStore:      ss,
		logger:          logger,
		filterRegistry:  make(map[string]interface{}),
		routerFactories: make(map[string]RouterFactory),
		lbFactories:     make(map[string]LoadBalancerFactory),
	}

	body := `{"model":"gpt-4","messages":[]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	w := httptest.NewRecorder()

	engine.HandleRequest(w, req)

	if w.Code != http.StatusInternalServerError {
		t.Errorf("expected status 500, got %d", w.Code)
	}

	// 验证响应是 JSON 错误
	var resp map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON response, got: %s", w.Body.String())
	}
	errObj, ok := resp["error"].(map[string]interface{})
	if !ok {
		t.Fatal("expected error object in response")
	}
	if !strings.Contains(errObj["message"].(string), "no pipeline") {
		t.Errorf("expected 'no pipeline' in error message, got: %v", errObj["message"])
	}
}

func TestEngine_HandleRequest_InboundFilterError(t *testing.T) {
	ep := &Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4", RequestTypes: []RequestType{RequestTypeChatCompletion}}
	provider := &mockProvider{name: "openai"}
	discovery := &mockDiscovery{endpoints: []*Endpoint{ep}}
	lb := &mockLoadBalancer{provider: provider}
	ss := newMockStateStore()
	logger, _ := zap.NewDevelopment()

	// 创建一个返回 401 错误的 InboundFilter
	authFilter := &testInboundFilter{
		name:     "auth",
		order:    10,
		onReqErr: &testHTTPError{code: 401, message: "unauthorized"},
	}

	engine := &Engine{
		config:    &EngineConfig{},
		discovery: discovery,
		pipelines: map[string]*Pipeline{
			"default": {
				Name:           "default",
				RequestTypes:   []RequestType{RequestTypeChatCompletion},
				InboundFilters: []InboundFilter{authFilter},
				Invoker: &testClusterInvoker{
					discovery:  discovery,
					routers:    []Router{},
					lb:         lb,
					stateStore: ss,
				},
			},
		},
		stateStore:      ss,
		logger:          logger,
		filterRegistry:  make(map[string]interface{}),
		routerFactories: make(map[string]RouterFactory),
		lbFactories:     make(map[string]LoadBalancerFactory),
	}

	body := `{"model":"gpt-4","messages":[]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	w := httptest.NewRecorder()

	engine.HandleRequest(w, req)

	// 应该返回 401（从 InboundFilter 的错误中提取）
	if w.Code != http.StatusUnauthorized {
		t.Errorf("expected status 401, got %d", w.Code)
	}

	// 验证 filter 被调用
	if !authFilter.called {
		t.Error("expected auth filter to be called")
	}

	// 验证响应是 JSON 错误
	var resp map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON response, got: %s", w.Body.String())
	}
	errObj, ok := resp["error"].(map[string]interface{})
	if !ok {
		t.Fatal("expected error object in response")
	}
	if errObj["message"] != "unauthorized" {
		t.Errorf("expected error message 'unauthorized', got: %v", errObj["message"])
	}
}

func TestEngine_HandleRequest_OutboundFilterCalled(t *testing.T) {
	ep := &Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4", RequestTypes: []RequestType{RequestTypeChatCompletion}}
	provider := &mockProvider{name: "openai"}
	discovery := &mockDiscovery{endpoints: []*Endpoint{ep}}
	lb := &mockLoadBalancer{provider: provider}
	ss := newMockStateStore()
	logger, _ := zap.NewDevelopment()

	outbound := &testOutboundFilter{name: "metrics", order: 10}

	engine := &Engine{
		config:    &EngineConfig{},
		discovery: discovery,
		pipelines: map[string]*Pipeline{
			"default": {
				Name:            "default",
				RequestTypes:    []RequestType{RequestTypeChatCompletion},
				OutboundFilters: []OutboundFilter{outbound},
				Invoker: &testClusterInvoker{
					discovery:  discovery,
					routers:    []Router{},
					lb:         lb,
					stateStore: ss,
				},
			},
		},
		stateStore:      ss,
		logger:          logger,
		filterRegistry:  make(map[string]interface{}),
		routerFactories: make(map[string]RouterFactory),
		lbFactories:     make(map[string]LoadBalancerFactory),
	}

	body := `{"model":"gpt-4","messages":[]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	w := httptest.NewRecorder()

	engine.HandleRequest(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", w.Code)
	}

	// 验证 outbound filter 被调用
	if !outbound.called {
		t.Error("expected outbound filter to be called")
	}
}

func TestEngine_HandleRequest_InvokerError(t *testing.T) {
	// Provider 返回错误
	provider := &mockProvider{name: "openai", invokeErr: errors.New("upstream timeout")}
	ep := &Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4", RequestTypes: []RequestType{RequestTypeChatCompletion}}
	discovery := &mockDiscovery{endpoints: []*Endpoint{ep}}
	lb := &mockLoadBalancer{provider: provider}
	ss := newMockStateStore()
	logger, _ := zap.NewDevelopment()

	engine := &Engine{
		config:    &EngineConfig{},
		discovery: discovery,
		pipelines: map[string]*Pipeline{
			"default": {
				Name:         "default",
				RequestTypes: []RequestType{RequestTypeChatCompletion},
				Invoker: &testClusterInvoker{
					discovery:  discovery,
					routers:    []Router{},
					lb:         lb,
					stateStore: ss,
				},
			},
		},
		stateStore:      ss,
		logger:          logger,
		filterRegistry:  make(map[string]interface{}),
		routerFactories: make(map[string]RouterFactory),
		lbFactories:     make(map[string]LoadBalancerFactory),
	}

	body := `{"model":"gpt-4","messages":[]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	w := httptest.NewRecorder()

	engine.HandleRequest(w, req)

	// 应该返回 500（默认错误码）
	if w.Code != http.StatusInternalServerError {
		t.Errorf("expected status 500, got %d", w.Code)
	}
}

// ===== TestEngine_UpdateConfig =====

func TestEngine_UpdateConfig(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	ss := newMockStateStore()
	discovery := &mockDiscovery{endpoints: []*Endpoint{{ID: "ep-1", Provider: "openai", Model: "gpt-4"}}}

	config1 := &EngineConfig{
		Pipelines: map[string]*PipelineConfig{
			"default": {
				Name:         "default",
				RequestTypes: []RequestType{RequestTypeChatCompletion},
				Invoker:      InvokerConfig{Type: "cluster"},
			},
		},
	}

	engine := NewEngine(config1, discovery, ss, nil, logger)
	engine.SetInvokerBuilder(&testInvokerBuilder{})
	registerTestDefaults(engine)
	err := engine.Init()
	if err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	if len(engine.pipelines) != 1 {
		t.Fatalf("expected 1 pipeline after init, got %d", len(engine.pipelines))
	}

	// 更新配置：添加第二个 pipeline
	config2 := &EngineConfig{
		Pipelines: map[string]*PipelineConfig{
			"default": {
				Name:         "default",
				RequestTypes: []RequestType{RequestTypeChatCompletion},
				Invoker:      InvokerConfig{Type: "cluster"},
			},
			"embedding": {
				Name:         "embedding",
				RequestTypes: []RequestType{RequestTypeEmbedding},
				Invoker:      InvokerConfig{Type: "cluster"},
			},
		},
	}

	err = engine.UpdateConfig(config2)
	if err != nil {
		t.Fatalf("UpdateConfig() error: %v", err)
	}

	if len(engine.pipelines) != 2 {
		t.Errorf("expected 2 pipelines after update, got %d", len(engine.pipelines))
	}

	if engine.pipelines["embedding"] == nil {
		t.Error("expected 'embedding' pipeline after update")
	}

	// 验证 config 也被替换了
	if engine.config != config2 {
		t.Error("expected config to be replaced")
	}
}

// ===== TestEngine_RegisterFilter =====

func TestEngine_RegisterFilter(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	engine := NewEngine(&EngineConfig{}, nil, nil, nil, logger)
	engine.SetInvokerBuilder(&testInvokerBuilder{})

	inbound := &testInboundFilter{name: "auth", order: 10}
	outbound := &testOutboundFilter{name: "metrics", order: 30}

	engine.RegisterFilter("auth", inbound)
	engine.RegisterFilter("metrics", outbound)

	// 验证可以通过 getInboundFilter 获取
	f, ok := engine.getInboundFilter("auth")
	if !ok {
		t.Fatal("expected to find inbound filter 'auth'")
	}
	if f.Name() != "auth" {
		t.Errorf("expected filter name 'auth', got %q", f.Name())
	}

	// 验证可以通过 getOutboundFilter 获取
	of, ok := engine.getOutboundFilter("metrics")
	if !ok {
		t.Fatal("expected to find outbound filter 'metrics'")
	}
	if of.Name() != "metrics" {
		t.Errorf("expected filter name 'metrics', got %q", of.Name())
	}

	// 验证类型不匹配时返回 false
	_, ok = engine.getInboundFilter("metrics")
	if ok {
		t.Error("expected outbound filter to not be retrievable as inbound")
	}

	_, ok = engine.getOutboundFilter("auth")
	if ok {
		t.Error("expected inbound filter to not be retrievable as outbound")
	}
}

// ===== TestGetErrorCode =====

func TestGetErrorCode(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	engine := &Engine{logger: logger}

	tests := []struct {
		name string
		err  error
		want int
	}{
		{"http error with Code method", &testHTTPError{code: 401, message: "unauthorized"}, 401},
		{"http error with Code field (reflect)", &reflectHTTPError{Code: 429, Message: "rate limited"}, 429},
		{"no available endpoint", errors.New("no available endpoint"), http.StatusServiceUnavailable},
		{"all fallback exhausted", errors.New("all fallback models exhausted"), http.StatusServiceUnavailable},
		{"generic error", errors.New("something went wrong"), http.StatusInternalServerError},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := engine.getErrorCode(tt.err)
			if got != tt.want {
				t.Errorf("getErrorCode(%v) = %d, want %d", tt.err, got, tt.want)
			}
		})
	}
}

// ===== TestWriteError =====

func TestWriteError(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	engine := &Engine{logger: logger}

	w := httptest.NewRecorder()
	engine.writeError(w, http.StatusNotFound, errors.New("resource not found"), nil)

	if w.Code != http.StatusNotFound {
		t.Errorf("expected status 404, got %d", w.Code)
	}

	ct := w.Header().Get("Content-Type")
	if ct != "application/json" {
		t.Errorf("expected Content-Type application/json, got %s", ct)
	}

	var resp map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON, got: %s", w.Body.String())
	}

	errObj, ok := resp["error"].(map[string]interface{})
	if !ok {
		t.Fatal("expected error object")
	}
	if errObj["message"] != "resource not found" {
		t.Errorf("expected message 'resource not found', got %v", errObj["message"])
	}
	if errObj["code"].(float64) != 404 {
		t.Errorf("expected code 404, got %v", errObj["code"])
	}
}

// ===== TestWriteJSON =====

func TestWriteJSON(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	engine := &Engine{logger: logger}

	w := httptest.NewRecorder()
	engine.writeJSON(w, map[string]string{"status": "ok"})

	if w.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", w.Code)
	}

	var resp map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON, got: %s", w.Body.String())
	}
	if resp["status"] != "ok" {
		t.Errorf("expected status 'ok', got %q", resp["status"])
	}
}

// ===== TestMatchPipeline =====

func TestMatchPipeline(t *testing.T) {
	pipelines := map[string]*Pipeline{
		"chat_completion": {
			Name:         "chat_completion",
			RequestTypes: []RequestType{RequestTypeChatCompletion},
		},
		"embedding": {
			Name:         "embedding",
			RequestTypes: []RequestType{RequestTypeEmbedding},
		},
		"default": {
			Name:         "default",
			RequestTypes: []RequestType{RequestTypeResponses},
		},
	}

	engine := newTestEngine(pipelines)

	tests := []struct {
		name       string
		reqType    RequestType
		expectPipe string
	}{
		{"chat completion", RequestTypeChatCompletion, "chat_completion"},
		{"embedding", RequestTypeEmbedding, "embedding"},
		{"responses falls to default", RequestTypeResponses, "default"},
		{"unknown falls to chat_completion fallback", RequestTypeImageGeneration, "chat_completion"}, // ImageGeneration 回退匹配至 chat_completion
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pipe := engine.matchPipeline(tt.reqType)
			if pipe == nil {
				t.Fatal("expected pipeline, got nil")
			}
			if pipe.Name != tt.expectPipe {
				t.Errorf("expected pipeline %q, got %q", tt.expectPipe, pipe.Name)
			}
		})
	}
}

func TestMatchPipeline_NoDefault(t *testing.T) {
	pipelines := map[string]*Pipeline{
		"chat_completion": {
			Name:         "chat_completion",
			RequestTypes: []RequestType{RequestTypeChatCompletion},
		},
	}

	engine := newTestEngine(pipelines)

	pipe := engine.matchPipeline(RequestTypeEmbedding)
	if pipe != nil {
		t.Errorf("expected nil pipeline for unmatched request type without default, got %v", pipe)
	}
}

// ===== TestEngine_Close =====

func TestEngine_Close(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	ss := newMockStateStore()
	disc := &mockDiscovery{endpoints: []*Endpoint{{ID: "ep-1", Provider: "openai"}}}

	engine := NewEngine(&EngineConfig{}, disc, ss, nil, logger)
	engine.SetInvokerBuilder(&testInvokerBuilder{})
	err := engine.Close()
	if err != nil {
		t.Fatalf("Close() error: %v", err)
	}
}

func TestEngine_Close_WithCompQueue(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	ss := newMockStateStore()
	disc := &mockDiscovery{endpoints: []*Endpoint{}}
	queue := &mockCompQueue{}

	engine := NewEngine(&EngineConfig{}, disc, ss, nil, logger)
	engine.SetInvokerBuilder(&testInvokerBuilder{})
	engine.SetCompQueue(queue)

	err := engine.Close()
	if err != nil {
		t.Fatalf("Close() error: %v", err)
	}
	if !queue.closed {
		t.Error("expected compQueue.Close() to be called")
	}
}

func TestEngine_Close_Idempotent(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	ss := newMockStateStore()
	disc := &mockDiscovery{endpoints: []*Endpoint{}}

	engine := NewEngine(&EngineConfig{}, disc, ss, nil, logger)
	engine.SetInvokerBuilder(&testInvokerBuilder{})
	_ = engine.Close()
	_ = engine.Close() // 不应 panic
}

// ===== TestEngine_CriticalOutboundFilter_Compensation =====

// mockCompQueue 实现 compensation.Queue 接口
type mockCompQueue struct {
	enqueued []*compensation.CompensationTask
	closed   bool
}

func (q *mockCompQueue) Enqueue(_ context.Context, task *compensation.CompensationTask) error {
	q.enqueued = append(q.enqueued, task)
	return nil
}

func (q *mockCompQueue) Close() error {
	q.closed = true
	return nil
}

func TestEngine_CriticalOutboundFilter_EnqueuesCompensation(t *testing.T) {
	ep := &Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4", RequestTypes: []RequestType{RequestTypeChatCompletion}}
	provider := &mockProvider{name: "openai"}
	disc := &mockDiscovery{endpoints: []*Endpoint{ep}}
	lb := &mockLoadBalancer{provider: provider}
	ss := newMockStateStore()
	logger, _ := zap.NewDevelopment()
	queue := &mockCompQueue{}

	criticalFilter := &testOutboundFilter{name: "token_settlement", order: 10, onResErr: errors.New("settlement failed")}

	engine := &Engine{
		config:    &EngineConfig{},
		discovery: disc,
		pipelines: map[string]*Pipeline{
			"default": {
				Name:                    "default",
				RequestTypes:            []RequestType{RequestTypeChatCompletion},
				OutboundFilters:         []OutboundFilter{criticalFilter},
				CriticalOutboundFilters: map[string]bool{"token_settlement": true},
				Invoker: &testClusterInvoker{
					discovery:  disc,
					routers:    []Router{},
					lb:         lb,
					stateStore: ss,
				},
			},
		},
		stateStore:      ss,
		compQueue:       queue,
		logger:          logger,
		filterRegistry:  make(map[string]interface{}),
		routerFactories: make(map[string]RouterFactory),
		lbFactories:     make(map[string]LoadBalancerFactory),
	}

	body := `{"model":"gpt-4","messages":[]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	w := httptest.NewRecorder()

	engine.HandleRequest(w, req)

	if len(queue.enqueued) != 1 {
		t.Fatalf("expected 1 enqueued compensation task, got %d", len(queue.enqueued))
	}
	if queue.enqueued[0].FilterName != "token_settlement" {
		t.Errorf("expected filter 'token_settlement', got %q", queue.enqueued[0].FilterName)
	}
	if queue.enqueued[0].Payload["model"] != "gpt-4" {
		t.Errorf("expected model 'gpt-4' in payload, got %v", queue.enqueued[0].Payload["model"])
	}
}

func TestEngine_NonCriticalFilter_DoesNotEnqueue(t *testing.T) {
	ep := &Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4", RequestTypes: []RequestType{RequestTypeChatCompletion}}
	provider := &mockProvider{name: "openai"}
	disc := &mockDiscovery{endpoints: []*Endpoint{ep}}
	lb := &mockLoadBalancer{provider: provider}
	ss := newMockStateStore()
	logger, _ := zap.NewDevelopment()
	queue := &mockCompQueue{}

	nonCriticalFilter := &testOutboundFilter{name: "access_log", order: 10, onResErr: errors.New("log failed")}

	engine := &Engine{
		config:    &EngineConfig{},
		discovery: disc,
		pipelines: map[string]*Pipeline{
			"default": {
				Name:                    "default",
				RequestTypes:            []RequestType{RequestTypeChatCompletion},
				OutboundFilters:         []OutboundFilter{nonCriticalFilter},
				CriticalOutboundFilters: map[string]bool{}, // 不含 access_log
				Invoker: &testClusterInvoker{
					discovery:  disc,
					routers:    []Router{},
					lb:         lb,
					stateStore: ss,
				},
			},
		},
		stateStore:      ss,
		compQueue:       queue,
		logger:          logger,
		filterRegistry:  make(map[string]interface{}),
		routerFactories: make(map[string]RouterFactory),
		lbFactories:     make(map[string]LoadBalancerFactory),
	}

	body := `{"model":"gpt-4","messages":[]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	w := httptest.NewRecorder()

	engine.HandleRequest(w, req)

	if len(queue.enqueued) != 0 {
		t.Errorf("expected 0 enqueued tasks for non-critical filter, got %d", len(queue.enqueued))
	}
}

func TestEngine_NilCompQueue_CriticalError_NoPanic(t *testing.T) {
	ep := &Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4", RequestTypes: []RequestType{RequestTypeChatCompletion}}
	provider := &mockProvider{name: "openai"}
	disc := &mockDiscovery{endpoints: []*Endpoint{ep}}
	lb := &mockLoadBalancer{provider: provider}
	ss := newMockStateStore()
	logger, _ := zap.NewDevelopment()

	criticalFilter := &testOutboundFilter{name: "token_settlement", order: 10, onResErr: errors.New("settlement failed")}

	engine := &Engine{
		config:    &EngineConfig{},
		discovery: disc,
		pipelines: map[string]*Pipeline{
			"default": {
				Name:                    "default",
				RequestTypes:            []RequestType{RequestTypeChatCompletion},
				OutboundFilters:         []OutboundFilter{criticalFilter},
				CriticalOutboundFilters: map[string]bool{"token_settlement": true},
				Invoker: &testClusterInvoker{
					discovery:  disc,
					routers:    []Router{},
					lb:         lb,
					stateStore: ss,
				},
			},
		},
		stateStore:      ss,
		compQueue:       nil, // 没有补偿队列
		logger:          logger,
		filterRegistry:  make(map[string]interface{}),
		routerFactories: make(map[string]RouterFactory),
		lbFactories:     make(map[string]LoadBalancerFactory),
	}

	body := `{"model":"gpt-4","messages":[]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	w := httptest.NewRecorder()

	// 不应 panic
	engine.HandleRequest(w, req)
}

func TestEngine_HandleRequest_CircuitBreakerDegradation(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	ss := newMockStateStore()
	disc := &mockDiscovery{endpoints: []*Endpoint{}}

	degradePolicy := &policy.Policy{
		CircuitBreakPolicies: []*policy.CircuitBreakPolicy{
			{
				Name: "cb-gpt-4",
				DegradeConfig: &policy.DegradeConfig{
					ResponseCode: 503,
					ResponseBody: `{"error":{"message":"custom circuit broken error message","type":"gateway_error","code":"service_unavailable"}}`,
				},
			},
		},
	}

	engine := &Engine{
		config:    &EngineConfig{},
		discovery: disc,
		pipelines: map[string]*Pipeline{
			"default": {
				Name:         "default",
				RequestTypes: []RequestType{RequestTypeChatCompletion},
				Invoker: &testClusterInvoker{
					discovery:  disc,
					routers:    []Router{},
					lb:         &mockLoadBalancer{},
					stateStore: ss,
				},
			},
		},
		stateStore:      ss,
		logger:          logger,
		filterRegistry:  make(map[string]interface{}),
		routerFactories: make(map[string]RouterFactory),
		lbFactories:     make(map[string]LoadBalancerFactory),
		policyProvider:  &mockPolicyProvider{policy: degradePolicy},
	}

	body := `{"model":"gpt-4","messages":[]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	w := httptest.NewRecorder()

	engine.HandleRequest(w, req)

	if w.Code != 503 {
		t.Errorf("expected status 503, got %d", w.Code)
	}

	var resp map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected JSON, got: %s", w.Body.String())
	}

	errObj, ok := resp["error"].(map[string]interface{})
	if !ok {
		t.Fatal("expected error object")
	}

	if errObj["message"] != "custom circuit broken error message" {
		t.Errorf("expected message 'custom circuit broken error message', got %v", errObj["message"])
	}
	if errObj["code"] != "service_unavailable" {
		t.Errorf("expected code 'service_unavailable', got %v", errObj["code"])
	}
}

type mockPolicyProvider struct {
	policy *policy.Policy
}

func (m *mockPolicyProvider) GetPolicy(ctx context.Context, tenantCode, userID, model string) (*policy.Policy, error) {
	return m.policy, nil
}

type testHedgingInvoker struct {
	called chan bool
}

func (hi *testHedgingInvoker) Invoke(gctx *GatewayContext) error {
	hi.called <- true
	return nil
}

func (hi *testHedgingInvoker) Endpoint() *Endpoint {
	return nil
}

func TestEngine_HandleRequest_PolymorphicInvoker(t *testing.T) {
	ep := &Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4", RequestTypes: []RequestType{RequestTypeChatCompletion}}
	provider := &mockProvider{name: "openai"}
	discovery := &mockDiscovery{endpoints: []*Endpoint{ep}}
	lb := &mockLoadBalancer{provider: provider}
	ss := newMockStateStore()
	logger, _ := zap.NewDevelopment()

	hedgingInvoker := &testHedgingInvoker{called: make(chan bool, 1)}

	defaultInvoker := &testClusterInvoker{
		discovery:  discovery,
		routers:    []Router{},
		lb:         lb,
		stateStore: ss,
	}

	pipeline := &Pipeline{
		Name:         "default",
		RequestTypes: []RequestType{RequestTypeChatCompletion},
		Invoker:      defaultInvoker,
		Invokers: map[string]Invoker{
			"failover":     defaultInvoker,
			"test_hedging": hedgingInvoker,
		},
	}

	testPolicy := &policy.Policy{
		InvocationPolicy: &policy.InvocationPolicy{
			Type: "test_hedging",
		},
	}

	engine := &Engine{
		config:    &EngineConfig{},
		discovery: discovery,
		pipelines: map[string]*Pipeline{
			"default": pipeline,
		},
		stateStore:      ss,
		logger:          logger,
		filterRegistry:  make(map[string]interface{}),
		routerFactories: make(map[string]RouterFactory),
		lbFactories:     make(map[string]LoadBalancerFactory),
		policyProvider:  &mockPolicyProvider{policy: testPolicy},
	}

	body := `{"model":"gpt-4","messages":[{"role":"user","content":"hello"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	w := httptest.NewRecorder()

	engine.HandleRequest(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", w.Code)
	}

	select {
	case called := <-hedgingInvoker.called:
		if !called {
			t.Error("expected testHedgingInvoker to be called")
		}
	default:
		t.Error("testHedgingInvoker was not called")
	}
}

type testCapabilityRouter struct{}

func (r *testCapabilityRouter) Name() string { return "capability" }
func (r *testCapabilityRouter) Route(gctx *GatewayContext, endpoints []*Endpoint) []*Endpoint {
	return endpoints
}

type testCircuitBreakerRouter struct {
	stateStore StateStore
	logger     *zap.Logger
}

func (r *testCircuitBreakerRouter) Name() string { return "circuit_breaker" }
func (r *testCircuitBreakerRouter) Route(gctx *GatewayContext, endpoints []*Endpoint) []*Endpoint {
	return endpoints
}

type testRoundRobin struct{}

func (lb *testRoundRobin) Select(gctx *GatewayContext, endpoints []*Endpoint) Invoker {
	if len(endpoints) == 0 {
		return nil
	}
	return &testRoundRobinInvoker{endpoint: endpoints[0]}
}

type testRoundRobinInvoker struct {
	endpoint *Endpoint
}

func (pi *testRoundRobinInvoker) Invoke(gctx *GatewayContext) error {
	return nil
}
func (pi *testRoundRobinInvoker) Endpoint() *Endpoint {
	return pi.endpoint
}

// ===== TestEndpointProtocol =====

func TestEndpointProtocol(t *testing.T) {
	ep := &Endpoint{ProviderProtocol: "anthropic"}
	if ep.Protocol() != ProtocolAnthropic {
		t.Errorf("expected ProtocolAnthropic, got %q", ep.Protocol())
	}
	ep2 := &Endpoint{ProviderProtocol: "openai"}
	if ep2.Protocol() != ProtocolOpenAI {
		t.Errorf("expected ProtocolOpenAI, got %q", ep2.Protocol())
	}
	ep3 := &Endpoint{ProviderProtocol: ""}
	if ep3.Protocol() != "" {
		t.Errorf("expected empty, got %q", ep3.Protocol())
	}
}

// ===== TestEngine_EndpointHealthCheck =====

func TestEngine_EndpointHealthCheck(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	ss := newMockStateStore()

	// 1. 创建本地 Mock HTTP 服务作为探测目标
	var mu sync.Mutex
	hitCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hitCount++
		mu.Unlock()
		w.WriteHeader(http.StatusOK) // 成功
	}))
	defer server.Close()

	// 2. 构造 Endpoint
	ep := &Endpoint{
		ID:       "ep-test-health",
		Provider: "openai",
		Model:    "gpt-4",
		Metadata: map[string]string{
			"health_check_url": server.URL,
		},
	}

	sd := NewStaticDiscovery()
	sd.RegisterService("gpt-4", []*Endpoint{ep})

	engine := NewEngine(&EngineConfig{}, sd, ss, nil, logger)
	engine.SetStaticDiscovery(sd)

	// 3. 将熔断器强行设为 Open 状态
	engine.cbManager.RecordRaw(ep.ID, false, 5, 2, 1, 10*time.Second)
	engine.cbManager.RecordRaw(ep.ID, false, 5, 2, 1, 10*time.Second)

	// 验证确实是 Open
	assert.Equal(t, CircuitOpen, engine.cbManager.GetState(ep.ID))

	// 4. 手动触发 3 次健康检查
	for i := 0; i < 3; i++ {
		if val, ok := sd.endpointCheckStates.Load(ep.ID); ok {
			s := val.(*endpointCheckState)
			sd.endpointCheckStates.Store(ep.ID, &endpointCheckState{
				lastCheck:    time.Now().Add(-10 * time.Second),
				successCount: s.successCount,
			})
		}

		sd.runEndpointHealthChecks(context.Background(), engine.cbManager, logger)
		// 由于探测是异步的，我们稍微等待
		time.Sleep(50 * time.Millisecond)
	}

	// 5. 验证熔断状态已经重置为 Closed
	assert.Equal(t, CircuitClosed, engine.cbManager.GetState(ep.ID))
	mu.Lock()
	finalHitCount := hitCount
	mu.Unlock()
	assert.True(t, finalHitCount >= 3, "expected at least 3 health check hits")
}

type countingHealthProvider struct {
	name string
	n    atomic.Int32
}

func (p *countingHealthProvider) Name() string       { return p.name }
func (p *countingHealthProvider) Type() ProviderType { return ProviderOpenAI }
func (p *countingHealthProvider) RequestTypes() []RequestType {
	return []RequestType{RequestTypeChatCompletion}
}
func (p *countingHealthProvider) Invoke(gctx *GatewayContext) error { return nil }
func (p *countingHealthProvider) HealthCheck(ctx context.Context) error {
	p.n.Add(1)
	return nil
}
func (p *countingHealthProvider) ValidateConfig() error { return nil }

func TestEngine_HealthCheckUsesLatestProviders(t *testing.T) {
	logger := zap.NewNop()
	sd := NewStaticDiscovery()
	engine := NewEngine(&EngineConfig{}, sd, newMockStateStore(), nil, logger)
	engine.SetStaticDiscovery(sd)
	t.Cleanup(func() { _ = engine.Close() })

	stale := &countingHealthProvider{name: "openai-local"}
	engine.SetProviders(map[string]Provider{"openai-local": stale})
	engine.StartHealthCheck(engine.Context(), 15*time.Millisecond, false)

	current := &countingHealthProvider{name: "joycode"}
	engine.SetProviders(map[string]Provider{"joycode": current})

	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if current.n.Load() > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	if stale.n.Load() != 0 {
		t.Fatalf("stale provider still health-checked: %d", stale.n.Load())
	}
	if current.n.Load() == 0 {
		t.Fatal("current provider was never health-checked")
	}
}

// ===== TestEngine_HandleRequest_Responses =====

type mockResponsesProvider struct {
	name      string
	invokeErr error
}

func (p *mockResponsesProvider) Name() string       { return p.name }
func (p *mockResponsesProvider) Type() ProviderType { return ProviderOpenAI }
func (p *mockResponsesProvider) RequestTypes() []RequestType {
	return []RequestType{RequestTypeResponses}
}
func (p *mockResponsesProvider) Invoke(gctx *GatewayContext) error {
	gctx.UpstreamBody = []byte(`{"responses": "ok"}`)
	return p.invokeErr
}
func (p *mockResponsesProvider) HealthCheck(ctx context.Context) error { return nil }
func (p *mockResponsesProvider) ValidateConfig() error                 { return nil }

type mockResponsesInvoker struct {
	provider Provider
	endpoint *Endpoint
}

func (i *mockResponsesInvoker) Invoke(gctx *GatewayContext) error {
	gctx.SelectedEndpoint = i.endpoint
	return i.provider.Invoke(gctx)
}

func (i *mockResponsesInvoker) Endpoint() *Endpoint {
	return i.endpoint
}

func TestEngine_HandleRequest_Responses(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	ss := newMockStateStore()

	// 1. 创建 mock responses provider
	provider := &mockResponsesProvider{name: "openai"}

	// 2. 注册 endpoint
	ep := &Endpoint{
		ID:           "ep-responses",
		Provider:     "openai",
		Model:        "gpt-4",
		RequestTypes: []RequestType{RequestTypeResponses},
	}
	sd := NewStaticDiscovery()
	sd.RegisterService("gpt-4", []*Endpoint{ep})

	// 3. 构建 Engine，并手动注册 responses 管道
	pipeline := &Pipeline{
		Name:         "responses",
		RequestTypes: []RequestType{RequestTypeResponses},
		Invoker: &mockResponsesInvoker{
			provider: provider,
			endpoint: ep,
		},
	}
	pipelines := map[string]*Pipeline{
		"responses": pipeline,
	}
	engine := newTestEngine(pipelines)
	engine.discovery = sd
	engine.stateStore = ss
	engine.logger = logger
	engine.providers = map[string]Provider{"openai": provider}

	// 4. 模拟请求发送
	reqBody := `{"model": "gpt-4", "prompt": "hello"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")

	rec := httptest.NewRecorder()
	engine.HandleRequest(rec, req)

	// 5. 验证结果
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, `{"responses": "ok"}`, rec.Body.String())
}

func TestEngine_HandleRequest_ClientDisconnectDoesNotWriteUpstreamError(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	provider := &mockResponsesProvider{
		name:      "openai",
		invokeErr: fmt.Errorf("%w: context canceled", ErrClientDisconnected),
	}
	ep := &Endpoint{
		ID:           "ep-responses",
		Provider:     "openai",
		Model:        "gpt-4",
		RequestTypes: []RequestType{RequestTypeResponses},
	}
	pipeline := &Pipeline{
		Name:         "responses",
		RequestTypes: []RequestType{RequestTypeResponses},
		Invoker: &mockResponsesInvoker{
			provider: provider,
			endpoint: ep,
		},
	}
	engine := newTestEngine(map[string]*Pipeline{"responses": pipeline})
	engine.logger = logger

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-4","stream":true}`))
	rec := httptest.NewRecorder()

	engine.HandleRequest(rec, req)

	if rec.Body.Len() != 0 {
		t.Fatalf("client disconnect must not write an error response: %q", rec.Body.String())
	}
}

// ===== TestEngine_HandleRequest_Messages_Translation =====

type mockOpenAIMessagesProvider struct {
	t        *testing.T
	name     string
	expected map[string]interface{}
}

func (p *mockOpenAIMessagesProvider) Name() string       { return p.name }
func (p *mockOpenAIMessagesProvider) Type() ProviderType { return ProviderOpenAI }
func (p *mockOpenAIMessagesProvider) RequestTypes() []RequestType {
	return []RequestType{RequestTypeMessages}
}
func (p *mockOpenAIMessagesProvider) HealthCheck(ctx context.Context) error { return nil }
func (p *mockOpenAIMessagesProvider) ValidateConfig() error                 { return nil }

func (p *mockOpenAIMessagesProvider) Invoke(gctx *GatewayContext) error {
	// 1. 翻译请求体 (Anthropic -> OpenAI)
	var payload map[string]interface{}
	if err := json.Unmarshal(gctx.RawBody, &payload); err != nil {
		return fmt.Errorf("parse raw body: %w", err)
	}

	// 处理 system prompt
	var openAIMessages []interface{}
	if systemPrompt, ok := payload["system"].(string); ok && systemPrompt != "" {
		openAIMessages = append(openAIMessages, map[string]interface{}{
			"role":    "system",
			"content": systemPrompt,
		})
	}

	// 合并 messages
	if msgs, ok := payload["messages"].([]interface{}); ok {
		openAIMessages = append(openAIMessages, msgs...)
	}
	payload["messages"] = openAIMessages
	delete(payload, "system")

	// 映射 max_tokens 到 max_completion_tokens
	if maxTokens, ok := payload["max_tokens"]; ok {
		payload["max_completion_tokens"] = maxTokens
		delete(payload, "max_tokens")
	}

	newBody, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal translated body: %w", err)
	}
	gctx.RawBody = newBody

	// 验证被翻译后的请求参数
	var checkReq map[string]interface{}
	if err := json.Unmarshal(newBody, &checkReq); err != nil {
		return err
	}
	msgs, ok := checkReq["messages"].([]interface{})
	if !ok || len(msgs) != 2 {
		return fmt.Errorf("expected 2 messages (system + user), got: %d", len(msgs))
	}
	sysMsg, ok := msgs[0].(map[string]interface{})
	if !ok || sysMsg["role"] != "system" || sysMsg["content"] != "You are a helpful assistant" {
		return fmt.Errorf("invalid translated system message")
	}
	userMsg, ok := msgs[1].(map[string]interface{})
	if !ok || userMsg["role"] != "user" || userMsg["content"] != "hi" {
		return fmt.Errorf("invalid translated user message")
	}
	if checkReq["max_completion_tokens"].(float64) != 50 {
		return fmt.Errorf("expected max_completion_tokens to be 50, got: %v", checkReq["max_completion_tokens"])
	}

	// 2. 模拟上游返回的 OpenAI 响应
	openaiRespBytes := []byte(`{
		"id": "chatcmpl-mock",
		"choices": [{"message": {"role": "assistant", "content": "translated response content"}, "finish_reason": "stop"}],
		"usage": {"prompt_tokens": 12, "completion_tokens": 8}
	}`)
	gctx.UpstreamBody = openaiRespBytes

	// 3. 翻译响应体 (OpenAI -> Anthropic)
	var oaiResp struct {
		ID      string `json:"id"`
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}

	if err := json.Unmarshal(openaiRespBytes, &oaiResp); err != nil {
		return err
	}

	stopReason := "end_turn"
	if len(oaiResp.Choices) > 0 && oaiResp.Choices[0].FinishReason == "length" {
		stopReason = "max_tokens"
	}

	content := ""
	if len(oaiResp.Choices) > 0 {
		content = oaiResp.Choices[0].Message.Content
	}

	anthropicResp := map[string]interface{}{
		"id":    oaiResp.ID,
		"type":  "message",
		"role":  "assistant",
		"model": gctx.Model,
		"content": []map[string]interface{}{
			{
				"type": "text",
				"text": content,
			},
		},
		"stop_reason":   stopReason,
		"stop_sequence": nil,
		"usage": map[string]int{
			"input_tokens":  oaiResp.Usage.PromptTokens,
			"output_tokens": oaiResp.Usage.CompletionTokens,
		},
	}

	translatedBody, err := json.Marshal(anthropicResp)
	if err != nil {
		return err
	}

	gctx.UpstreamBody = translatedBody

	var result map[string]interface{}
	if err := json.Unmarshal(translatedBody, &result); err != nil {
		return err
	}
	gctx.Response = result

	return nil
}

type mockOpenAIMessagesInvoker struct {
	provider Provider
	endpoint *Endpoint
}

func (i *mockOpenAIMessagesInvoker) Invoke(gctx *GatewayContext) error {
	gctx.SelectedEndpoint = i.endpoint
	return i.provider.Invoke(gctx)
}

func (i *mockOpenAIMessagesInvoker) Endpoint() *Endpoint {
	return i.endpoint
}

func TestEngine_HandleRequest_Messages_Translation(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	ss := newMockStateStore()

	provider := &mockOpenAIMessagesProvider{t: t, name: "openai"}

	ep := &Endpoint{
		ID:           "ep-messages-integration",
		Provider:     "openai",
		Model:        "gpt-4",
		RequestTypes: []RequestType{RequestTypeMessages},
	}
	sd := NewStaticDiscovery()
	sd.RegisterService("gpt-4", []*Endpoint{ep})

	pipeline := &Pipeline{
		Name:         "messages",
		RequestTypes: []RequestType{RequestTypeMessages},
		Invoker: &mockOpenAIMessagesInvoker{
			provider: provider,
			endpoint: ep,
		},
	}
	pipelines := map[string]*Pipeline{
		"messages": pipeline,
	}

	engine := newTestEngine(pipelines)
	engine.discovery = sd
	engine.stateStore = ss
	engine.logger = logger
	engine.providers = map[string]Provider{"openai": provider}

	reqBody := `{"model": "gpt-4", "system": "You are a helpful assistant", "messages": [{"role": "user", "content": "hi"}], "max_tokens": 50}`
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")

	rec := httptest.NewRecorder()
	engine.HandleRequest(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)

	var resp map[string]interface{}
	err := json.Unmarshal(rec.Body.Bytes(), &resp)
	assert.NoError(t, err)

	assert.Equal(t, "message", resp["type"])
	assert.Equal(t, "assistant", resp["role"])
	contentList, ok := resp["content"].([]interface{})
	assert.True(t, ok)
	assert.Len(t, contentList, 1)
	firstContent, ok := contentList[0].(map[string]interface{})
	assert.True(t, ok)
	assert.Equal(t, "text", firstContent["type"])
	assert.Equal(t, "translated response content", firstContent["text"])
	assert.Equal(t, "end_turn", resp["stop_reason"])
}

// ===== TestShouldDynamicFallback =====

func TestShouldDynamicFallback(t *testing.T) {
	// 1. 无错误时不降级
	assert.False(t, shouldDynamicFallback(nil, nil))

	// 2. 普通上游错误不触发模型级 fallback，即使没有 RetryPolicy。
	{
		gctx1 := &GatewayContext{
			UpstreamResponse: &http.Response{StatusCode: 400},
		}
		assert.False(t, shouldDynamicFallback(gctx1, errors.New("bad request")))

		gctx2 := &GatewayContext{
			UpstreamResponse: &http.Response{StatusCode: 401},
		}
		assert.False(t, shouldDynamicFallback(gctx2, errors.New("unauthorized")))

		gctx3 := &GatewayContext{}
		assert.False(t, shouldDynamicFallback(gctx3, errors.New("network error")))
	}

	// 3. RetryPolicy 只控制同模型重试，不触发跨模型 fallback。
	{
		rp1 := &policy.Policy{
			InvocationPolicy: &policy.InvocationPolicy{
				RetryPolicy: &policy.RetryPolicy{
					ErrorCodes: []string{"502", "503"},
				},
			},
		}
		gctx1 := &GatewayContext{
			Policy:           rp1,
			UpstreamResponse: &http.Response{StatusCode: 502},
		}
		assert.False(t, shouldDynamicFallback(gctx1, errors.New("bad gateway")))

		gctx2 := &GatewayContext{
			Policy:           rp1,
			UpstreamResponse: &http.Response{StatusCode: 500},
		}
		assert.False(t, shouldDynamicFallback(gctx2, errors.New("internal error")))

		rp2 := &policy.Policy{
			InvocationPolicy: &policy.InvocationPolicy{
				RetryPolicy: &policy.RetryPolicy{
					ErrorMessages: []string{"overloaded"},
				},
			},
		}
		gctx3 := &GatewayContext{
			Policy: rp2,
		}
		assert.False(t, shouldDynamicFallback(gctx3, errors.New("model is overloaded currently")))

		// 3.1. 只有当前模型无可用端点才允许 fallback。
		gctx4 := &GatewayContext{
			Policy: &policy.Policy{
				InvocationPolicy: &policy.InvocationPolicy{
					RetryPolicy: &policy.RetryPolicy{
						ErrorCodes: []string{"503"},
					},
				},
			},
		}
		assert.True(t, shouldDynamicFallback(gctx4, ErrNoAvailableEndpoint))
	}

	// 4. 端点亲和性策略下 allowDegrade = false 屏蔽跨模型降级 (Fallback)
	{
		gctx5 := &GatewayContext{
			Policy: &policy.Policy{
				LoadBalancePolicy: &policy.LoadBalancePolicy{
					Type: "endpoint_affinity",
					Params: map[string]interface{}{
						"allow_degrade": false,
					},
				},
				InvocationPolicy: &policy.InvocationPolicy{
					FallbackPolicy: &policy.FallbackPolicy{
						Targets: []string{"gpt-3.5-turbo"},
					},
				},
			},
		}
		assert.False(t, shouldDynamicFallback(gctx5, ErrNoAvailableEndpoint))

		// allowDegrade 设为 true 时应该允许降级
		gctx6 := &GatewayContext{
			Policy: &policy.Policy{
				LoadBalancePolicy: &policy.LoadBalancePolicy{
					Type: "endpoint_affinity",
					Params: map[string]interface{}{
						"allow_degrade": true,
					},
				},
				InvocationPolicy: &policy.InvocationPolicy{
					FallbackPolicy: &policy.FallbackPolicy{
						Targets: []string{"gpt-3.5-turbo"},
					},
				},
			},
		}
		assert.True(t, shouldDynamicFallback(gctx6, ErrNoAvailableEndpoint))
	}
}

type testInspectDiscovery struct {
	endpoints map[string][]*Endpoint
}

func (d *testInspectDiscovery) List(ctx context.Context, model string) ([]*Endpoint, error) {
	return d.endpoints[model], nil
}

func (d *testInspectDiscovery) Watch(ctx context.Context, model string) (<-chan []*Endpoint, error) {
	ch := make(chan []*Endpoint)
	close(ch)
	return ch, nil
}

func (d *testInspectDiscovery) Close() error { return nil }

type testInspectInvoker struct {
	invokeFunc func(gctx *GatewayContext) error
}

func (i *testInspectInvoker) Invoke(gctx *GatewayContext) error {
	return i.invokeFunc(gctx)
}

func (i *testInspectInvoker) Endpoint() *Endpoint {
	return nil
}

func TestInspectDynamicFallback(t *testing.T) {
	// 1. 初始化 Mock 依赖
	engineConfig := &EngineConfig{}
	discovery := &testInspectDiscovery{
		endpoints: map[string][]*Endpoint{
			"model-a": {{ID: "ep-a", Provider: "openai", Model: "model-a"}},
			"model-b": {{ID: "ep-b", Provider: "openai", Model: "model-b"}},
			"model-c": {{ID: "ep-c", Provider: "openai", Model: "model-c"}},
		},
	}
	store := newMockStateStore()

	// 配置动态降级策略：普通 502 只允许同模型重试，不允许跨模型 fallback。
	testPolicy := &policy.Policy{
		Permissions: []string{"*"},
		InvocationPolicy: &policy.InvocationPolicy{
			Type: "cluster",
			RetryPolicy: &policy.RetryPolicy{
				Retry:      0,
				ErrorCodes: []string{"502"},
			},
			FallbackPolicy: &policy.FallbackPolicy{
				Targets: []string{"model-b", "model-c"},
			},
		},
	}

	provider := &mockPolicyProvider{policy: testPolicy}
	logger, _ := zap.NewDevelopment()

	engine := NewEngine(engineConfig, discovery, store, provider, logger)

	invokerCalls := make(map[string]int)
	mockInv := &testInspectInvoker{
		invokeFunc: func(gctx *GatewayContext) error {
			invokerCalls[gctx.Model]++
			if gctx.Model == "model-a" || gctx.Model == "model-b" {
				gctx.UpstreamResponse = &http.Response{StatusCode: 502}
				gctx.UpstreamError = fmt.Errorf("upstream error: status 502")
				return fmt.Errorf("upstream error: status 502")
			}
			gctx.UpstreamResponse = &http.Response{StatusCode: 200}
			return nil
		},
	}
	engine.pipelines = map[string]*Pipeline{
		"chat_completion": {
			Name:           "chat_completion",
			InboundFilters: nil,
			Invoker:        mockInv,
		},
	}

	// 2. 发起模拟请求到 model-a
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"model-a"}`))
	req.Header.Set("X-API-Key", "test-key")
	req.Header.Set("X-User-ID", "test-user")
	w := httptest.NewRecorder()

	engine.HandleRequest(w, req)

	// 3. 验证调用流程
	// 普通上游错误不触发跨模型 fallback。
	assert.Equal(t, http.StatusBadGateway, w.Code)
	assert.Equal(t, 1, invokerCalls["model-a"])
	assert.Equal(t, 0, invokerCalls["model-b"])
	assert.Equal(t, 0, invokerCalls["model-c"])
}

func TestInspectDynamicFallbackOnlyWhenNoAvailableEndpoint(t *testing.T) {
	engineConfig := &EngineConfig{}
	discovery := &testInspectDiscovery{
		endpoints: map[string][]*Endpoint{
			"model-a": {{ID: "ep-a", Provider: "openai", Model: "model-a"}},
			"model-b": {{ID: "ep-b", Provider: "openai", Model: "model-b"}},
		},
	}
	store := newMockStateStore()
	testPolicy := &policy.Policy{
		Permissions: []string{"*"},
		InvocationPolicy: &policy.InvocationPolicy{
			Type: "cluster",
			RetryPolicy: &policy.RetryPolicy{
				Retry:      0,
				ErrorCodes: []string{"502"},
			},
			FallbackPolicy: &policy.FallbackPolicy{
				Targets: []string{"model-b"},
			},
		},
	}

	provider := &mockPolicyProvider{policy: testPolicy}
	logger, _ := zap.NewDevelopment()
	engine := NewEngine(engineConfig, discovery, store, provider, logger)

	invokerCalls := make(map[string]int)
	mockInv := &testInspectInvoker{
		invokeFunc: func(gctx *GatewayContext) error {
			invokerCalls[gctx.Model]++
			if gctx.Model == "model-a" {
				return ErrNoAvailableEndpoint
			}
			return nil
		},
	}
	engine.pipelines = map[string]*Pipeline{
		"chat_completion": {
			Name:           "chat_completion",
			InboundFilters: nil,
			Invoker:        mockInv,
		},
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"model-a"}`))
	req.Header.Set("X-API-Key", "test-key")
	req.Header.Set("X-User-ID", "test-user")
	w := httptest.NewRecorder()

	engine.HandleRequest(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, 1, invokerCalls["model-a"])
	assert.Equal(t, 1, invokerCalls["model-b"])
}

func TestParseRequest_GeminiInteractionsLifecycle(t *testing.T) {
	e := &Engine{}

	t.Run("POST /v1/interactions create with x-goog-api-key", func(t *testing.T) {
		body := `{"model":"gemini-2.5-flash","input":"hi","stream":true,"previous_interaction_id":"int_0","store":false,"background":false}`
		req := httptest.NewRequest(http.MethodPost, "/v1/interactions", strings.NewReader(body))
		req.Header.Set("x-goog-api-key", "goog-secret")
		gctx := AcquireContext(httptest.NewRecorder(), req)
		defer ReleaseContext(gctx)

		if err := e.parseRequest(gctx); err != nil {
			t.Fatalf("parseRequest error: %v", err)
		}
		assert.Equal(t, RequestTypeGeminiInteractions, gctx.RequestType)
		assert.Equal(t, InteractionOpCreate, gctx.InteractionOp)
		assert.Equal(t, "gemini-2.5-flash", gctx.Model)
		assert.Equal(t, "gemini-2.5-flash", gctx.OriginalModel)
		assert.True(t, gctx.IsStream)
		assert.Equal(t, "int_0", gctx.PreviousInteractionID)
		if assert.NotNil(t, gctx.InteractionStore) {
			assert.False(t, *gctx.InteractionStore)
		}
		assert.False(t, gctx.InteractionBackground)
		assert.Equal(t, "goog-secret", gctx.APIKey)
	})

	t.Run("GET /v1beta/interactions/int%2F1 with stream=true and key query", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1beta/interactions/int%2F1?stream=true&key=client-secret", nil)
		gctx := AcquireContext(httptest.NewRecorder(), req)
		defer ReleaseContext(gctx)

		if err := e.parseRequest(gctx); err != nil {
			t.Fatalf("parseRequest error: %v", err)
		}
		assert.Equal(t, RequestTypeGeminiInteractions, gctx.RequestType)
		assert.Equal(t, InteractionOpGet, gctx.InteractionOp)
		assert.Equal(t, "int/1", gctx.InteractionID)
		assert.True(t, gctx.IsStream)
		assert.Equal(t, "client-secret", gctx.APIKey)
	})

	t.Run("POST /v1beta/interactions/int_1/cancel", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1beta/interactions/int_1/cancel", nil)
		gctx := AcquireContext(httptest.NewRecorder(), req)
		defer ReleaseContext(gctx)

		if err := e.parseRequest(gctx); err != nil {
			t.Fatalf("parseRequest error: %v", err)
		}
		assert.Equal(t, RequestTypeGeminiInteractions, gctx.RequestType)
		assert.Equal(t, InteractionOpCancel, gctx.InteractionOp)
		assert.Equal(t, "int_1", gctx.InteractionID)
		assert.False(t, gctx.IsStream)
	})

	t.Run("DELETE /v1/interactions/int_1", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodDelete, "/v1/interactions/int_1", nil)
		gctx := AcquireContext(httptest.NewRecorder(), req)
		defer ReleaseContext(gctx)

		if err := e.parseRequest(gctx); err != nil {
			t.Fatalf("parseRequest error: %v", err)
		}
		assert.Equal(t, RequestTypeGeminiInteractions, gctx.RequestType)
		assert.Equal(t, InteractionOpDelete, gctx.InteractionOp)
		assert.Equal(t, "int_1", gctx.InteractionID)
		assert.False(t, gctx.IsStream)
	})

	t.Run("rejects dot-segment interaction ids as invalid", func(t *testing.T) {
		cases := []struct {
			method string
			path   string
		}{
			{http.MethodGet, "/v1/interactions/."},
			{http.MethodGet, "/v1/interactions/.."},
			{http.MethodGet, "/v1beta/interactions/%2e"},
			{http.MethodDelete, "/v1beta/interactions/%2e%2e"},
			{http.MethodPost, "/v1/interactions/./cancel"},
			{http.MethodPost, "/v1beta/interactions/%2e%2e/cancel"},
		}
		for _, tc := range cases {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			gctx := AcquireContext(httptest.NewRecorder(), req)
			err := e.parseRequest(gctx)
			ReleaseContext(gctx)
			assert.Error(t, err, "%s %s", tc.method, tc.path)
		}

		// End-to-end HandleRequest returns 400 Bad Request.
		eng := NewEngine(&EngineConfig{}, nil, nil, nil, zap.NewNop())
		defer func() { _ = eng.Close() }()
		for _, tc := range cases {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			rec := httptest.NewRecorder()
			eng.HandleRequest(rec, req)
			assert.Equal(t, http.StatusBadRequest, rec.Code, "%s %s", tc.method, tc.path)
		}
	})
}

func TestErrorFormatter_GeminiInteractions(t *testing.T) {
	formatter := ErrorFormatterForRequestType(RequestTypeGeminiInteractions)

	formatted := formatter.Format(http.StatusNotFound, errors.New("interaction not found"))
	raw, err := json.Marshal(formatted)
	if err != nil {
		t.Fatalf("marshal formatted error: %v", err)
	}
	assert.JSONEq(t, `{"error":{"code":404,"message":"interaction not found","status":"NOT_FOUND"}}`, string(raw))

	sse := formatter.FormatSSE(http.StatusInternalServerError, errors.New("boom"))
	assert.True(t, strings.HasPrefix(sse, "event: error\ndata: "))
	assert.True(t, strings.HasSuffix(sse, "\n\n"))
	dataLine := strings.TrimSuffix(strings.TrimPrefix(sse, "event: error\ndata: "), "\n\n")
	assert.JSONEq(t, `{"event_type":"error","error":{"code":500,"message":"boom","status":"INTERNAL"}}`, dataLine)

	httpErr := NewInteractionHTTPError(http.StatusNotFound, "interaction not found")
	assert.Equal(t, "interaction not found", httpErr.Error())
	assert.Equal(t, http.StatusNotFound, httpErr.Code())
	assert.False(t, httpErr.Retryable())
}

type mockAliasResolver struct {
	aliases map[string]string
	err     error
}

func (m *mockAliasResolver) Resolve(_ context.Context, model string) (string, error) {
	if m.err != nil {
		return "", m.err
	}
	if resolved, ok := m.aliases[model]; ok {
		return resolved, nil
	}
	return model, nil
}

type testInboundSafeOutboundFilter struct {
	name      string
	order     int
	called    bool
	lastError error
}

func (f *testInboundSafeOutboundFilter) Name() string                   { return f.name }
func (f *testInboundSafeOutboundFilter) Order() int                     { return f.order }
func (f *testInboundSafeOutboundFilter) Criticality() FilterCriticality { return BestEffort }
func (f *testInboundSafeOutboundFilter) InboundSafe()                   {}
func (f *testInboundSafeOutboundFilter) OnResponse(gctx *GatewayContext) error {
	f.called = true
	f.lastError = gctx.Err
	return nil
}

type testPinnedEndpointRouter struct{}

func (r *testPinnedEndpointRouter) Name() string { return "pinned_endpoint" }
func (r *testPinnedEndpointRouter) Route(gctx *GatewayContext, endpoints []*Endpoint) []*Endpoint {
	if gctx == nil || !gctx.PinEndpointRequired {
		return endpoints
	}
	var out []*Endpoint
	switch {
	case gctx.PinnedEndpointID != "":
		for _, ep := range endpoints {
			if ep != nil && ep.ID == gctx.PinnedEndpointID {
				if gctx.PinnedUpstreamKeyHash != "" && HashUpstreamKey(ep.APIKey) != gctx.PinnedUpstreamKeyHash {
					continue
				}
				out = append(out, ep)
			}
		}
	case gctx.PinnedProviderCode != "":
		for _, ep := range endpoints {
			if ep == nil {
				continue
			}
			pc := ep.ProviderCode
			if pc == "" {
				pc = ep.Provider
			}
			if pc == gctx.PinnedProviderCode && HashUpstreamKey(ep.APIKey) == gctx.PinnedUpstreamKeyHash {
				out = append(out, ep)
			}
		}
	}
	return out
}

type funcInteractionsProvider struct {
	name   string
	invoke func(gctx *GatewayContext) error
}

func (p *funcInteractionsProvider) Name() string       { return p.name }
func (p *funcInteractionsProvider) Type() ProviderType { return ProviderGemini }
func (p *funcInteractionsProvider) RequestTypes() []RequestType {
	return []RequestType{RequestTypeGeminiInteractions}
}
func (p *funcInteractionsProvider) Invoke(gctx *GatewayContext) error {
	return p.invoke(gctx)
}
func (p *funcInteractionsProvider) HealthCheck(context.Context) error { return nil }
func (p *funcInteractionsProvider) ValidateConfig() error             { return nil }

func newGeminiInteractionsTestEngine(t *testing.T, ss StateStore, endpoints map[string][]*Endpoint, prov Provider, outFilters ...OutboundFilter) *Engine {
	t.Helper()
	logger := zap.NewNop()
	disc := &testInspectDiscovery{endpoints: endpoints}
	lb := &mockLoadBalancer{provider: prov}
	pipe := &Pipeline{
		Name:            string(RequestTypeGeminiInteractions),
		RequestTypes:    []RequestType{RequestTypeGeminiInteractions},
		OutboundFilters: outFilters,
		Invoker: &testClusterInvoker{
			discovery:  disc,
			routers:    []Router{&testPinnedEndpointRouter{}},
			lb:         lb,
			stateStore: ss,
		},
	}
	engine := NewEngine(&EngineConfig{}, disc, ss, nil, logger)
	engine.pipelines = map[string]*Pipeline{
		string(RequestTypeGeminiInteractions): pipe,
	}
	t.Cleanup(func() { _ = engine.Close() })
	return engine
}

func TestEngine_GeminiInteractions_ControlBindingAndOwnership(t *testing.T) {
	ctx := context.Background()

	t.Run("missing binding returns 404 NOT_FOUND and runs InboundSafe OutboundFilter", func(t *testing.T) {
		ss := newMockStateStore()
		var upstreamCalls int
		prov := &funcInteractionsProvider{
			name: "gemini",
			invoke: func(gctx *GatewayContext) error {
				upstreamCalls++
				return nil
			},
		}
		safeOut := &testInboundSafeOutboundFilter{name: "safe_out", order: 10}
		regularOut := &testOutboundFilter{name: "regular_out", order: 20}
		engine := newGeminiInteractionsTestEngine(t, ss, nil, prov, safeOut, regularOut)

		req := httptest.NewRequest(http.MethodGet, "/v1beta/interactions/int_missing", nil)
		req.Header.Set("X-Tenant-ID", "t1")
		rec := httptest.NewRecorder()
		engine.HandleRequest(rec, req)

		assert.Equal(t, http.StatusNotFound, rec.Code)
		assert.Equal(t, 0, upstreamCalls)
		assert.True(t, safeOut.called, "InboundSafe outbound filter must run on 404")
		assert.NotNil(t, safeOut.lastError)
		assert.False(t, regularOut.called, "non-InboundSafe outbound filter must not run on 404")

		var errBody map[string]map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &errBody); err != nil {
			t.Fatalf("unmarshal 404 body: %v (%s)", err, rec.Body.String())
		}
		assert.Equal(t, float64(404), errBody["error"]["code"])
		assert.Equal(t, "NOT_FOUND", errBody["error"]["status"])
	})

	t.Run("tenant user and apikeyhash mismatches return 404 without invoking upstream", func(t *testing.T) {
		ss := newMockStateStore()
		assert.NoError(t, ss.SaveInteractionBinding(ctx, &InteractionBinding{
			InteractionID: "int_tenant",
			EndpointID:    "ep-2",
			ProviderCode:  "google",
			Model:         "gemini-2.5-flash",
			Tenant:        "t1",
			UserID:        "u1",
		}, time.Minute))
		assert.NoError(t, ss.SaveInteractionBinding(ctx, &InteractionBinding{
			InteractionID: "int_toc",
			EndpointID:    "ep-2",
			ProviderCode:  "google",
			Model:         "gemini-2.5-flash",
			UserID:        "u1",
		}, time.Minute))
		assert.NoError(t, ss.SaveInteractionBinding(ctx, &InteractionBinding{
			InteractionID: "int_keyhash",
			EndpointID:    "ep-2",
			ProviderCode:  "google",
			Model:         "gemini-2.5-flash",
			APIKeyHash:    HashUpstreamKey("client-key-a"),
		}, time.Minute))

		var upstreamCalls int
		prov := &funcInteractionsProvider{
			name: "gemini",
			invoke: func(gctx *GatewayContext) error {
				upstreamCalls++
				gctx.UpstreamBody = []byte(`{"id":"ok"}`)
				return nil
			},
		}
		endpoints := map[string][]*Endpoint{
			"gemini-2.5-flash": {
				{ID: "ep-1", Provider: "gemini", Model: "gemini-2.5-flash"},
				{ID: "ep-2", Provider: "gemini", Model: "gemini-2.5-flash"},
			},
		}
		engine := newGeminiInteractionsTestEngine(t, ss, endpoints, prov)

		cases := []struct {
			name    string
			method  string
			path    string
			headers map[string]string
			want    int
		}{
			{
				name:    "tenant mismatch",
				method:  http.MethodGet,
				path:    "/v1/interactions/int_tenant",
				headers: map[string]string{"X-Tenant-ID": "t2", "X-User-ID": "u1"},
				want:    http.StatusNotFound,
			},
			{
				name:    "tenant match but user mismatch",
				method:  http.MethodPost,
				path:    "/v1/interactions/int_tenant/cancel",
				headers: map[string]string{"X-Tenant-ID": "t1", "X-User-ID": "u2"},
				want:    http.StatusNotFound,
			},
			{
				name:    "toc user mismatch",
				method:  http.MethodDelete,
				path:    "/v1/interactions/int_toc",
				headers: map[string]string{"X-User-ID": "u2"},
				want:    http.StatusNotFound,
			},
			{
				name:    "toc binding rejects tenant scoped request with same user",
				method:  http.MethodGet,
				path:    "/v1/interactions/int_toc",
				headers: map[string]string{"X-Tenant-ID": "t1", "X-User-ID": "u1"},
				want:    http.StatusNotFound,
			},
			{
				name:    "apikeyhash fallback mismatch",
				method:  http.MethodGet,
				path:    "/v1beta/interactions/int_keyhash",
				headers: map[string]string{"x-goog-api-key": "client-key-b"},
				want:    http.StatusNotFound,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				req := httptest.NewRequest(tc.method, tc.path, nil)
				for k, v := range tc.headers {
					req.Header.Set(k, v)
				}
				rec := httptest.NewRecorder()
				engine.HandleRequest(rec, req)
				assert.Equal(t, tc.want, rec.Code)
				assert.Equal(t, 0, upstreamCalls)
			})
		}

		// Matching raw API key via fallback HashUpstreamKey succeeds.
		req := httptest.NewRequest(http.MethodGet, "/v1beta/interactions/int_keyhash", nil)
		req.Header.Set("x-goog-api-key", "client-key-a")
		rec := httptest.NewRecorder()
		engine.HandleRequest(rec, req)
		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, 1, upstreamCalls)
	})

	t.Run("matching owner on GET populates context and invokes pinned endpoint", func(t *testing.T) {
		ss := newMockStateStore()
		assert.NoError(t, ss.SaveInteractionBinding(ctx, &InteractionBinding{
			InteractionID:   "int_get",
			EndpointID:      "ep-2",
			ProviderCode:    "google",
			UpstreamKeyHash: HashUpstreamKey("key-b"),
			Model:           "gemini-2.5-flash",
			Tenant:          "t1",
			UserID:          "u1",
			UsageSettled:    true,
		}, time.Minute))

		var gotModel, gotOrigModel, gotPinnedID, gotPinnedKeyHash, gotSelectedID string
		var gotPinReq, gotSettled bool
		prov := &funcInteractionsProvider{
			name: "gemini",
			invoke: func(gctx *GatewayContext) error {
				gotModel = gctx.Model
				gotOrigModel = gctx.OriginalModel
				gotPinnedID = gctx.PinnedEndpointID
				gotPinnedKeyHash = gctx.PinnedUpstreamKeyHash
				gotPinReq = gctx.PinEndpointRequired
				gotSettled = gctx.InteractionUsageSettled
				if gctx.SelectedEndpoint != nil {
					gotSelectedID = gctx.SelectedEndpoint.ID
				}
				gctx.UpstreamBody = []byte(`{"id":"int_get","status":"completed"}`)
				return nil
			},
		}
		endpoints := map[string][]*Endpoint{
			"gemini-2.5-flash": {
				{ID: "ep-1", Provider: "gemini", APIKey: "key-a", Model: "gemini-2.5-flash"},
				{ID: "ep-2", Provider: "gemini", APIKey: "key-b", Model: "gemini-2.5-flash"},
			},
		}
		engine := newGeminiInteractionsTestEngine(t, ss, endpoints, prov)
		// Control ops must skip aliasService.Resolve completely after binding restore.
		engine.SetAliasService(&mockAliasResolver{err: errors.New("alias service should not be called on control ops")})

		req := httptest.NewRequest(http.MethodGet, "/v1/interactions/int_get", nil)
		req.Header.Set("X-Tenant-ID", "t1")
		req.Header.Set("X-User-ID", "u1")
		rec := httptest.NewRecorder()
		engine.HandleRequest(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "gemini-2.5-flash", gotModel)
		assert.Equal(t, "gemini-2.5-flash", gotOrigModel)
		assert.Equal(t, "ep-2", gotPinnedID)
		assert.Equal(t, HashUpstreamKey("key-b"), gotPinnedKeyHash)
		assert.True(t, gotPinReq)
		assert.True(t, gotSettled)
		assert.Equal(t, "ep-2", gotSelectedID)
		assert.JSONEq(t, `{"id":"int_get","status":"completed"}`, rec.Body.String())
	})

	t.Run("DELETE logs warn when DeleteInteractionBinding fails", func(t *testing.T) {
		baseSS := newMockStateStore()
		assert.NoError(t, baseSS.SaveInteractionBinding(ctx, &InteractionBinding{
			InteractionID: "int_del_err",
			EndpointID:    "ep-1",
			ProviderCode:  "google",
			Model:         "gemini-2.5-flash",
			Tenant:        "t1",
		}, time.Minute))
		errSS := &deleteErrStateStore{StateStore: baseSS, deleteErr: errors.New("redis delete failed")}
		prov := &funcInteractionsProvider{
			name: "gemini",
			invoke: func(gctx *GatewayContext) error {
				gctx.UpstreamResponse = &http.Response{StatusCode: http.StatusNoContent}
				return nil
			},
		}
		endpoints := map[string][]*Endpoint{
			"gemini-2.5-flash": {{ID: "ep-1", Provider: "gemini", Model: "gemini-2.5-flash"}},
		}
		observedCore, logs := observer.New(zap.WarnLevel)
		engine := newGeminiInteractionsTestEngine(t, errSS, endpoints, prov)
		engine.logger = zap.New(observedCore)

		req := httptest.NewRequest(http.MethodDelete, "/v1/interactions/int_del_err", nil)
		req.Header.Set("X-Tenant-ID", "t1")
		rec := httptest.NewRecorder()
		engine.HandleRequest(rec, req)

		assert.Equal(t, http.StatusNoContent, rec.Code)
		warnEntries := logs.FilterMessage("failed to delete interaction binding").All()
		if assert.Len(t, warnEntries, 1) {
			assert.Equal(t, "int_del_err", warnEntries[0].ContextMap()["interaction_id"])
		}
	})

	t.Run("matching owner on DELETE cleans binding on 200 empty, 204, and upstream 404", func(t *testing.T) {
		deleteCases := []struct {
			name        string
			id          string
			status      int
			body        []byte
			invokeErr   error
			wantDeleted bool
		}{
			{
				name:        "upstream 200 empty body",
				id:          "int_del_200",
				status:      http.StatusOK,
				body:        []byte{},
				wantDeleted: true,
			},
			{
				name:        "upstream 204 no content",
				id:          "int_del_204",
				status:      http.StatusNoContent,
				body:        nil,
				wantDeleted: true,
			},
			{
				name:        "upstream 404 still cleans binding",
				id:          "int_del_404",
				status:      http.StatusNotFound,
				invokeErr:   NewInteractionHTTPError(http.StatusNotFound, "not found upstream"),
				wantDeleted: true,
			},
			{
				name:        "upstream 500 keeps binding",
				id:          "int_del_500",
				status:      http.StatusInternalServerError,
				invokeErr:   errors.New("upstream error: status 500"),
				wantDeleted: false,
			},
		}

		for _, tc := range deleteCases {
			t.Run(tc.name, func(t *testing.T) {
				ss := newMockStateStore()
				assert.NoError(t, ss.SaveInteractionBinding(ctx, &InteractionBinding{
					InteractionID: tc.id,
					EndpointID:    "ep-1",
					ProviderCode:  "google",
					Model:         "gemini-2.5-flash",
					Tenant:        "t1",
				}, time.Minute))

				prov := &funcInteractionsProvider{
					name: "gemini",
					invoke: func(gctx *GatewayContext) error {
						gctx.UpstreamResponse = &http.Response{StatusCode: tc.status}
						gctx.UpstreamBody = tc.body
						return tc.invokeErr
					},
				}
				endpoints := map[string][]*Endpoint{
					"gemini-2.5-flash": {{ID: "ep-1", Provider: "gemini", Model: "gemini-2.5-flash"}},
				}
				engine := newGeminiInteractionsTestEngine(t, ss, endpoints, prov)

				req := httptest.NewRequest(http.MethodDelete, "/v1/interactions/"+tc.id, nil)
				req.Header.Set("X-Tenant-ID", "t1")
				rec := httptest.NewRecorder()
				engine.HandleRequest(rec, req)

				assert.Equal(t, tc.status, rec.Code)
				if tc.status == http.StatusNoContent {
					assert.Empty(t, rec.Body.Bytes())
					assert.Empty(t, rec.Header().Get("Content-Type"))
				}
				if tc.status == http.StatusOK {
					assert.Empty(t, rec.Body.Bytes())
					assert.Empty(t, rec.Header().Get("Content-Type"))
				}

				got, err := ss.GetInteractionBinding(ctx, tc.id)
				assert.NoError(t, err)
				if tc.wantDeleted {
					assert.Nil(t, got)
				} else {
					assert.NotNil(t, got)
				}
			})
		}
	})
}

func TestEngine_GeminiInteractions_AliasAndRealModelPreservedInBinding(t *testing.T) {
	ss := newMockStateStore()
	ep := &Endpoint{
		ID:            "ep-real-1",
		Provider:      "gemini",
		ProviderCode:  "google-ai",
		APIKey:        "upstream-secret-key",
		Model:         "gemini-2.5-flash",
		UpstreamModel: "models/gemini-2.5-flash-001",
		RequestTypes:  []RequestType{RequestTypeGeminiInteractions},
	}

	var observedProviderModel string
	prov := &funcInteractionsProvider{
		name: "gemini",
		invoke: func(gctx *GatewayContext) error {
			orig := gctx.Model
			gctx.Model = ep.EffectiveModel()
			defer func() { gctx.Model = orig }()
			observedProviderModel = gctx.Model
			if gctx.OnInteractionCreated != nil {
				gctx.OnInteractionCreated("int_alias_1")
			}
			gctx.UpstreamBody = []byte(`{"id":"int_alias_1","status":"completed"}`)
			return nil
		},
	}

	endpoints := map[string][]*Endpoint{
		"gemini-2.5-flash": {ep},
	}
	engine := newGeminiInteractionsTestEngine(t, ss, endpoints, prov)
	engine.SetAliasService(&mockAliasResolver{
		aliases: map[string]string{"fast-gemini": "gemini-2.5-flash"},
	})
	engine.SetInteractionBindingTTL(2 * time.Hour)

	req := httptest.NewRequest(http.MethodPost, "/v1beta/interactions", strings.NewReader(`{"model":"fast-gemini","input":"hello"}`))
	req.Header.Set("X-Tenant-ID", "t1")
	req.Header.Set("X-User-ID", "u1")
	req.Header.Set("x-goog-api-key", "client-secret")
	rec := httptest.NewRecorder()

	engine.HandleRequest(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "models/gemini-2.5-flash-001", observedProviderModel)

	binding, err := ss.GetInteractionBinding(context.Background(), "int_alias_1")
	assert.NoError(t, err)
	if binding == nil {
		t.Fatal("expected stored InteractionBinding, got nil")
	}
	assert.Equal(t, "gemini-2.5-flash", binding.Model)
	assert.Equal(t, "ep-real-1", binding.EndpointID)
	assert.Equal(t, "google-ai", binding.ProviderCode)
	assert.Equal(t, HashUpstreamKey("upstream-secret-key"), binding.UpstreamKeyHash)
	assert.NotContains(t, binding.UpstreamKeyHash, "upstream-secret-key")
	assert.Equal(t, "t1", binding.Tenant)
	assert.Equal(t, "u1", binding.UserID)
	assert.Equal(t, HashUpstreamKey("client-secret"), binding.APIKeyHash)

	assert.Equal(t, 2*time.Hour, engine.effectiveInteractionBindingTTL())
	engine.SetInteractionBindingTTL(0)
	assert.Equal(t, 7*24*time.Hour, engine.effectiveInteractionBindingTTL())
	engine.SetInteractionBindingTTL(-time.Second)
	assert.Equal(t, 7*24*time.Hour, engine.effectiveInteractionBindingTTL())

	t.Run("store=false disables OnInteractionCreated persistence", func(t *testing.T) {
		var sawCallback bool
		provNoStore := &funcInteractionsProvider{
			name: "gemini",
			invoke: func(gctx *GatewayContext) error {
				sawCallback = gctx.OnInteractionCreated != nil
				gctx.UpstreamBody = []byte(`{"id":"int_nostore"}`)
				return nil
			},
		}
		engNoStore := newGeminiInteractionsTestEngine(t, ss, endpoints, provNoStore)
		reqNoStore := httptest.NewRequest(http.MethodPost, "/v1/interactions", strings.NewReader(`{"model":"gemini-2.5-flash","input":"hi","store":false}`))
		recNoStore := httptest.NewRecorder()
		engNoStore.HandleRequest(recNoStore, reqNoStore)

		assert.Equal(t, http.StatusOK, recNoStore.Code)
		assert.False(t, sawCallback)
		b, err := ss.GetInteractionBinding(context.Background(), "int_nostore")
		assert.NoError(t, err)
		assert.Nil(t, b)
	})
}

func TestEngine_GeminiInteractions_PreviousInteractionBindingAndOwnership(t *testing.T) {
	ctx := context.Background()

	t.Run("same model pins previous endpoint id", func(t *testing.T) {
		ss := newMockStateStore()
		assert.NoError(t, ss.SaveInteractionBinding(ctx, &InteractionBinding{
			InteractionID:   "prev_same",
			EndpointID:      "ep-2",
			ProviderCode:    "google-a",
			UpstreamKeyHash: HashUpstreamKey("key-a"),
			Model:           "gemini-2.5-flash",
			Tenant:          "t1",
		}, time.Minute))

		var gotPinnedID, gotPinnedProvider, gotPinnedKeyHash string
		var gotPinRequired, gotUnbound bool
		prov := &funcInteractionsProvider{
			name: "gemini",
			invoke: func(gctx *GatewayContext) error {
				gotPinnedID = gctx.PinnedEndpointID
				gotPinnedProvider = gctx.PinnedProviderCode
				gotPinnedKeyHash = gctx.PinnedUpstreamKeyHash
				gotPinRequired = gctx.PinEndpointRequired
				gotUnbound = gctx.PreviousInteractionUnbound
				gctx.UpstreamBody = []byte(`{"id":"int_next"}`)
				return nil
			},
		}
		endpoints := map[string][]*Endpoint{
			"gemini-2.5-flash": {
				{ID: "ep-1", ProviderCode: "google-a", APIKey: "key-a", Model: "gemini-2.5-flash"},
				{ID: "ep-2", ProviderCode: "google-a", APIKey: "key-a", Model: "gemini-2.5-flash"},
			},
		}
		engine := newGeminiInteractionsTestEngine(t, ss, endpoints, prov)

		body := `{"model":"gemini-2.5-flash","input":"continue","previous_interaction_id":"prev_same"}`
		req := httptest.NewRequest(http.MethodPost, "/v1/interactions", strings.NewReader(body))
		req.Header.Set("X-Tenant-ID", "t1")
		rec := httptest.NewRecorder()
		engine.HandleRequest(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "ep-2", gotPinnedID)
		assert.Empty(t, gotPinnedProvider)
		assert.Equal(t, HashUpstreamKey("key-a"), gotPinnedKeyHash)
		assert.True(t, gotPinRequired)
		assert.False(t, gotUnbound)
	})

	t.Run("same model with shared EndpointID pins both EndpointID and UpstreamKeyHash", func(t *testing.T) {
		ss := newMockStateStore()
		assert.NoError(t, ss.SaveInteractionBinding(ctx, &InteractionBinding{
			InteractionID:   "prev_shared",
			EndpointID:      "ep-shared",
			ProviderCode:    "google",
			UpstreamKeyHash: HashUpstreamKey("key-b"),
			Model:           "gemini-2.5-flash",
			Tenant:          "t1",
		}, time.Minute))

		var selectedAPIKey string
		prov := &funcInteractionsProvider{
			name: "gemini",
			invoke: func(gctx *GatewayContext) error {
				if gctx.SelectedEndpoint != nil {
					selectedAPIKey = gctx.SelectedEndpoint.APIKey
				}
				gctx.UpstreamBody = []byte(`{"id":"int_next_shared"}`)
				return nil
			},
		}
		endpoints := map[string][]*Endpoint{
			"gemini-2.5-flash": {
				{ID: "ep-shared", ProviderCode: "google", APIKey: "key-a", Model: "gemini-2.5-flash"},
				{ID: "ep-shared", ProviderCode: "google", APIKey: "key-b", Model: "gemini-2.5-flash"},
			},
		}
		engine := newGeminiInteractionsTestEngine(t, ss, endpoints, prov)

		body := `{"model":"gemini-2.5-flash","input":"continue","previous_interaction_id":"prev_shared"}`
		req := httptest.NewRequest(http.MethodPost, "/v1/interactions", strings.NewReader(body))
		req.Header.Set("X-Tenant-ID", "t1")
		rec := httptest.NewRecorder()
		engine.HandleRequest(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "key-b", selectedAPIKey)
	})

	t.Run("different logical model pins provider code and upstream key hash", func(t *testing.T) {
		ss := newMockStateStore()
		assert.NoError(t, ss.SaveInteractionBinding(ctx, &InteractionBinding{
			InteractionID:   "prev_diff",
			EndpointID:      "ep-flash-1",
			ProviderCode:    "google-b",
			UpstreamKeyHash: HashUpstreamKey("key-b"),
			Model:           "gemini-2.5-flash",
			Tenant:          "t1",
		}, time.Minute))

		var gotPinnedID, gotPinnedProvider, gotPinnedKeyHash, gotSelectedID string
		var gotPinRequired, gotUnbound bool
		prov := &funcInteractionsProvider{
			name: "gemini",
			invoke: func(gctx *GatewayContext) error {
				gotPinnedID = gctx.PinnedEndpointID
				gotPinnedProvider = gctx.PinnedProviderCode
				gotPinnedKeyHash = gctx.PinnedUpstreamKeyHash
				gotPinRequired = gctx.PinEndpointRequired
				gotUnbound = gctx.PreviousInteractionUnbound
				if gctx.SelectedEndpoint != nil {
					gotSelectedID = gctx.SelectedEndpoint.ID
				}
				gctx.UpstreamBody = []byte(`{"id":"int_pro"}`)
				return nil
			},
		}
		endpoints := map[string][]*Endpoint{
			"gemini-2.5-pro": {
				{ID: "ep-pro-a", ProviderCode: "google-a", APIKey: "key-a", Model: "gemini-2.5-pro"},
				{ID: "ep-pro-b", ProviderCode: "google-b", APIKey: "key-b", Model: "gemini-2.5-pro"},
			},
		}
		engine := newGeminiInteractionsTestEngine(t, ss, endpoints, prov)

		body := `{"model":"gemini-2.5-pro","input":"switch","previous_interaction_id":"prev_diff"}`
		req := httptest.NewRequest(http.MethodPost, "/v1/interactions", strings.NewReader(body))
		req.Header.Set("X-Tenant-ID", "t1")
		rec := httptest.NewRecorder()
		engine.HandleRequest(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Empty(t, gotPinnedID)
		assert.Equal(t, "google-b", gotPinnedProvider)
		assert.Equal(t, HashUpstreamKey("key-b"), gotPinnedKeyHash)
		assert.True(t, gotPinRequired)
		assert.False(t, gotUnbound)
		assert.Equal(t, "ep-pro-b", gotSelectedID)
	})

	t.Run("cross-tenant previous_interaction_id returns 404 without invoking upstream", func(t *testing.T) {
		ss := newMockStateStore()
		assert.NoError(t, ss.SaveInteractionBinding(ctx, &InteractionBinding{
			InteractionID: "prev_other",
			EndpointID:    "ep-1",
			Model:         "gemini-2.5-flash",
			Tenant:        "t1",
		}, time.Minute))

		var upstreamCalls int
		prov := &funcInteractionsProvider{
			name: "gemini",
			invoke: func(gctx *GatewayContext) error {
				upstreamCalls++
				return nil
			},
		}
		endpoints := map[string][]*Endpoint{
			"gemini-2.5-flash": {{ID: "ep-1", Provider: "gemini", Model: "gemini-2.5-flash"}},
		}
		engine := newGeminiInteractionsTestEngine(t, ss, endpoints, prov)

		body := `{"model":"gemini-2.5-flash","input":"hijack","previous_interaction_id":"prev_other"}`
		req := httptest.NewRequest(http.MethodPost, "/v1/interactions", strings.NewReader(body))
		req.Header.Set("X-Tenant-ID", "t2")
		rec := httptest.NewRecorder()
		engine.HandleRequest(rec, req)

		assert.Equal(t, http.StatusNotFound, rec.Code)
		assert.Equal(t, 0, upstreamCalls)
	})

	t.Run("missing previous_interaction_id marks PreviousInteractionUnbound", func(t *testing.T) {
		ss := newMockStateStore()
		var gotUnbound, gotPinRequired bool
		prov := &funcInteractionsProvider{
			name: "gemini",
			invoke: func(gctx *GatewayContext) error {
				gotUnbound = gctx.PreviousInteractionUnbound
				gotPinRequired = gctx.PinEndpointRequired
				gctx.UpstreamBody = []byte(`{"id":"int_unbound"}`)
				return nil
			},
		}
		endpoints := map[string][]*Endpoint{
			"gemini-2.5-flash": {{ID: "ep-1", Provider: "gemini", Model: "gemini-2.5-flash"}},
		}
		engine := newGeminiInteractionsTestEngine(t, ss, endpoints, prov)

		body := `{"model":"gemini-2.5-flash","input":"orphan","previous_interaction_id":"prev_missing"}`
		req := httptest.NewRequest(http.MethodPost, "/v1/interactions", strings.NewReader(body))
		req.Header.Set("X-Tenant-ID", "t1")
		rec := httptest.NewRecorder()
		engine.HandleRequest(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		assert.True(t, gotUnbound)
		assert.False(t, gotPinRequired)
	})
}

func TestEngine_GeminiInteractions_StreamPrematureEOFVsBackground(t *testing.T) {
	endpoints := map[string][]*Endpoint{
		"gemini-2.5-flash": {{ID: "ep-1", Provider: "gemini", Model: "gemini-2.5-flash"}},
	}

	t.Run("non-background stream premature EOF error seen by Outbound and emits SSE error frame", func(t *testing.T) {
		ss := newMockStateStore()
		var observedErr error
		prov := &funcInteractionsProvider{
			name: "gemini",
			invoke: func(gctx *GatewayContext) error {
				gctx.ResponseWriter.Header().Set("Content-Type", "text/event-stream")
				gctx.ResponseWriter.WriteHeader(http.StatusOK)
				_, _ = gctx.ResponseWriter.Write([]byte("event: interaction.created\ndata: {\"event_type\":\"interaction.created\"}\n\n"))
				gctx.MarkCommitted()
				return ErrStreamPrematureEOF
			},
		}
		engine := newGeminiInteractionsTestEngine(t, ss, endpoints, prov)
		for _, p := range engine.pipelines {
			p.OutboundFilters = append(p.OutboundFilters, &funcOutboundFilter{
				name: "capture",
				fn: func(gctx *GatewayContext) error {
					observedErr = gctx.Err
					return nil
				},
			})
		}

		req := httptest.NewRequest(http.MethodPost, "/v1beta/interactions", strings.NewReader(`{"model":"gemini-2.5-flash","input":"hi","stream":true,"background":false}`))
		rec := httptest.NewRecorder()
		engine.HandleRequest(rec, req)

		assert.ErrorIs(t, observedErr, ErrStreamPrematureEOF)
		assert.Equal(t, http.StatusOK, rec.Code)
		body := rec.Body.String()
		assert.Contains(t, body, "event: error\n")
		assert.Contains(t, body, `"event_type":"error"`)
	})

	t.Run("background stream without terminal event does not emit premature EOF error", func(t *testing.T) {
		ss := newMockStateStore()
		prov := &funcInteractionsProvider{
			name: "gemini",
			invoke: func(gctx *GatewayContext) error {
				gctx.ResponseWriter.Header().Set("Content-Type", "text/event-stream")
				gctx.ResponseWriter.WriteHeader(http.StatusOK)
				_, _ = gctx.ResponseWriter.Write([]byte("event: interaction.created\ndata: {\"event_type\":\"interaction.created\"}\n\n"))
				gctx.MarkCommitted()
				return nil
			},
		}
		engine := newGeminiInteractionsTestEngine(t, ss, endpoints, prov)

		req := httptest.NewRequest(http.MethodPost, "/v1beta/interactions", strings.NewReader(`{"model":"gemini-2.5-flash","input":"hi","stream":true,"background":true}`))
		rec := httptest.NewRecorder()
		engine.HandleRequest(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		body := rec.Body.String()
		assert.Contains(t, body, "event: interaction.created")
		assert.NotContains(t, body, "event: error")
	})

	t.Run("non-background stream with terminal event succeeds cleanly", func(t *testing.T) {
		ss := newMockStateStore()
		prov := &funcInteractionsProvider{
			name: "gemini",
			invoke: func(gctx *GatewayContext) error {
				gctx.ResponseWriter.Header().Set("Content-Type", "text/event-stream")
				gctx.ResponseWriter.WriteHeader(http.StatusOK)
				_, _ = gctx.ResponseWriter.Write([]byte("event: interaction.completed\ndata: {\"event_type\":\"interaction.completed\"}\n\n"))
				gctx.MarkCommitted()
				gctx.Delivery.Completed = true
				return nil
			},
		}
		engine := newGeminiInteractionsTestEngine(t, ss, endpoints, prov)

		req := httptest.NewRequest(http.MethodPost, "/v1beta/interactions", strings.NewReader(`{"model":"gemini-2.5-flash","input":"hi","stream":true}`))
		rec := httptest.NewRecorder()
		engine.HandleRequest(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		assert.NotContains(t, rec.Body.String(), "event: error")
	})

	t.Run("terminal error already delivered suppresses duplicate SSE frame", func(t *testing.T) {
		ss := newMockStateStore()
		var observedErr error
		prov := &funcInteractionsProvider{
			name: "gemini",
			invoke: func(gctx *GatewayContext) error {
				gctx.ResponseWriter.Header().Set("Content-Type", "text/event-stream")
				gctx.ResponseWriter.WriteHeader(http.StatusOK)
				_, _ = gctx.ResponseWriter.Write([]byte("event: error\ndata: {\"error\":\"already sent\"}\n\n"))
				gctx.MarkCommitted()
				gctx.Delivery.TerminalErrorDelivered = true
				return errors.New("upstream error event")
			},
		}
		engine := newGeminiInteractionsTestEngine(t, ss, endpoints, prov)
		for _, p := range engine.pipelines {
			p.OutboundFilters = append(p.OutboundFilters, &funcOutboundFilter{
				name: "capture",
				fn: func(gctx *GatewayContext) error {
					observedErr = gctx.Err
					return nil
				},
			})
		}

		req := httptest.NewRequest(http.MethodPost, "/v1beta/interactions", strings.NewReader(`{"model":"gemini-2.5-flash","input":"hi","stream":true}`))
		rec := httptest.NewRecorder()
		engine.HandleRequest(rec, req)

		assert.Error(t, observedErr)
		assert.Equal(t, 1, strings.Count(rec.Body.String(), "event: error"))
	})
}

func TestEngine_NonStreamErrorAfterTriggerFirstByteWritesJSONNotSSE(t *testing.T) {
	provider := &funcResponsesProvider{
		name: "openai",
		fn: func(gctx *GatewayContext) error {
			gctx.TriggerFirstByte()
			return errors.New("parse response: invalid JSON")
		},
	}
	pipe := &Pipeline{
		Name:         "responses",
		RequestTypes: []RequestType{RequestTypeResponses},
		Invoker: &mockResponsesInvoker{
			provider: provider,
			endpoint: &Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4", RequestTypes: []RequestType{RequestTypeResponses}},
		},
	}
	engine := newTestEngine(map[string]*Pipeline{"responses": pipe})
	engine.logger = zap.NewNop()

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-4","input":"hi","stream":false}`))
	rec := httptest.NewRecorder()
	engine.HandleRequest(rec, req)

	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	assert.NotContains(t, rec.Body.String(), "event: response.done")
}

type funcResponsesProvider struct {
	name string
	fn   func(*GatewayContext) error
}

func (p *funcResponsesProvider) Name() string                  { return p.name }
func (p *funcResponsesProvider) Type() ProviderType            { return ProviderOpenAI }
func (p *funcResponsesProvider) RequestTypes() []RequestType   { return []RequestType{RequestTypeResponses} }
func (p *funcResponsesProvider) HealthCheck(context.Context) error { return nil }
func (p *funcResponsesProvider) ValidateConfig() error         { return nil }
func (p *funcResponsesProvider) Invoke(gctx *GatewayContext) error { return p.fn(gctx) }

type funcOutboundFilter struct {
	name string
	fn   func(*GatewayContext) error
}

func (f *funcOutboundFilter) Name() string                        { return f.name }
func (f *funcOutboundFilter) Order() int                          { return 10 }
func (f *funcOutboundFilter) Criticality() FilterCriticality      { return BestEffort }
func (f *funcOutboundFilter) OnResponse(gctx *GatewayContext) error { return f.fn(gctx) }

type deleteErrStateStore struct {
	StateStore
	deleteErr error
}

func (s *deleteErrStateStore) DeleteInteractionBinding(ctx context.Context, interactionID string) error {
	return s.deleteErr
}

type funcPolicyProvider struct {
	fn func(ctx context.Context, tenantCode, userID, model string) (*policy.Policy, error)
}

func (f *funcPolicyProvider) GetPolicy(ctx context.Context, tenantCode, userID, model string) (*policy.Policy, error) {
	return f.fn(ctx, tenantCode, userID, model)
}

type authLikeInboundFilter struct {
	calls int
}

func (f *authLikeInboundFilter) Name() string { return "auth" }
func (f *authLikeInboundFilter) Order() int   { return 10 }
func (f *authLikeInboundFilter) OnRequest(gctx *GatewayContext) error {
	f.calls++
	if gctx.UserID == "" && gctx.Tenant == "" {
		return &testHTTPError{code: http.StatusUnauthorized, message: "missing authentication user or tenant"}
	}
	if gctx.Policy == nil {
		return &testHTTPError{code: http.StatusForbidden, message: "no policy matched"}
	}
	for _, perm := range gctx.Policy.Permissions {
		if perm == "*" || perm == gctx.Model {
			return nil
		}
	}
	return &testHTTPError{code: http.StatusForbidden, message: "access denied to model: " + gctx.Model}
}

func TestEngine_HandleRequest_GeminiInteractions_AgentRejectedBeforePolicyAndAuth(t *testing.T) {
	ss := newMockStateStore()
	disc := &testInspectDiscovery{
		endpoints: map[string][]*Endpoint{
			"gemini-2.5-flash": {{ID: "ep-1", Provider: "gemini", Model: "gemini-2.5-flash"}},
		},
	}
	var invokerCalls int
	prov := &funcInteractionsProvider{
		name: "gemini",
		invoke: func(gctx *GatewayContext) error {
			invokerCalls++
			gctx.UpstreamBody = []byte(`{"id":"int_ok","status":"completed"}`)
			return nil
		},
	}
	var policyCalls int
	pp := &funcPolicyProvider{
		fn: func(ctx context.Context, tenantCode, userID, model string) (*policy.Policy, error) {
			policyCalls++
			if model == "" {
				return nil, nil
			}
			return &policy.Policy{
				Permissions: []string{"gemini-2.5-flash"},
				Billing:     &policy.BillingPolicy{},
			}, nil
		},
	}
	authFilter := &authLikeInboundFilter{}

	engine := NewEngine(&EngineConfig{}, disc, ss, pp, zap.NewNop())
	engine.pipelines = map[string]*Pipeline{
		string(RequestTypeGeminiInteractions): {
			Name:           string(RequestTypeGeminiInteractions),
			RequestTypes:   []RequestType{RequestTypeGeminiInteractions},
			InboundFilters: []InboundFilter{authFilter},
			Invoker: &testClusterInvoker{
				discovery:  disc,
				routers:    []Router{},
				lb:         &mockLoadBalancer{provider: prov},
				stateStore: ss,
			},
		},
	}
	t.Cleanup(func() { _ = engine.Close() })

	for _, tc := range []struct {
		name string
		path string
		body string
	}{
		{name: "v1beta_agent_without_model", path: "/v1beta/interactions", body: `{"agent":"deep-research-v1","input":"hi"}`},
		{name: "v1_agent_without_model", path: "/v1/interactions", body: `{"agent":"deep-research-v1","input":"hi"}`},
		{name: "whitespace_model_with_agent", path: "/v1beta/interactions", body: `{"agent":"deep-research-v1","model":"   ","input":"hi"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			req.Header.Set("X-Tenant-ID", "t1")
			rec := httptest.NewRecorder()
			engine.HandleRequest(rec, req)

			assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
			var errResp struct {
				Error struct {
					Code    int    `json:"code"`
					Message string `json:"message"`
					Status  string `json:"status"`
				} `json:"error"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
				t.Fatalf("unmarshal 400 body: %v (%s)", err, rec.Body.String())
			}
			assert.Equal(t, http.StatusBadRequest, errResp.Error.Code)
			assert.Equal(t, "INVALID_ARGUMENT", errResp.Error.Status)
			assert.Equal(t, "agent interactions are not supported; model is required", errResp.Error.Message)
			assert.Equal(t, 0, policyCalls)
			assert.Equal(t, 0, authFilter.calls)
			assert.Equal(t, 0, invokerCalls)
		})
	}

	t.Run("model_present_with_agent_proceeds", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1beta/interactions", strings.NewReader(`{"agent":"deep-research-v1","model":"gemini-2.5-flash","input":"hi"}`))
		req.Header.Set("X-Tenant-ID", "t1")
		rec := httptest.NewRecorder()
		engine.HandleRequest(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, 1, policyCalls)
		assert.Equal(t, 1, authFilter.calls)
		assert.Equal(t, 1, invokerCalls)
	})
}
