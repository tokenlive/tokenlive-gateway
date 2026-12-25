package invoker

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/policy"
	"github.com/tokenlive/tokenlive-gateway/pkg/routers"

	"go.uber.org/zap"
)

// mockStateStore 实现 StateStore 接口，用于测试
type mockStateStore struct {
	mu      sync.Mutex
	latency map[string]time.Duration
	ttft    map[string]time.Duration
}

func newMockStateStore() *mockStateStore {
	return &mockStateStore{
		latency: make(map[string]time.Duration),
		ttft:    make(map[string]time.Duration),
	}
}

func (m *mockStateStore) RecordLatency(ctx context.Context, endpointID string, latency time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.latency[endpointID] = latency
	return nil
}

func (m *mockStateStore) GetAvgLatency(ctx context.Context, endpointID string, window time.Duration) (time.Duration, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if lat, ok := m.latency[endpointID]; ok {
		return lat, nil
	}
	return 0, nil
}

func (m *mockStateStore) RecordTTFT(ctx context.Context, endpointID string, ttft time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ttft[endpointID] = ttft
	return nil
}

func (m *mockStateStore) GetAvgTTFT(ctx context.Context, endpointID string, window time.Duration) (time.Duration, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if v, ok := m.ttft[endpointID]; ok {
		return v, nil
	}
	return 0, nil
}

func (m *mockStateStore) RateLimitIncr(ctx context.Context, key string, tokens int64, window time.Duration) (int64, error) {
	return 10000, nil
}

func (m *mockStateStore) RateLimitRefund(ctx context.Context, key string, tokens int64) error {
	return nil
}

func (m *mockStateStore) RateLimitTake(ctx context.Context, key string, tokens int64, limit int64, capacity int64, window time.Duration, now time.Time) (bool, int64, error) {
	return true, capacity - tokens, nil
}

func (m *mockStateStore) RateLimitAdjust(ctx context.Context, key string, tokens int64, rate int64, capacity int64, window time.Duration, now time.Time) (int64, error) {
	return capacity - tokens, nil
}

func (m *mockStateStore) GetEMA(ctx context.Context, key string) (float64, error) {
	return 0, nil
}

func (m *mockStateStore) UpdateEMA(ctx context.Context, key string, actual int64, alpha float64) (float64, error) {
	return 0, nil
}

func (m *mockStateStore) SaveInteractionBinding(ctx context.Context, binding *core.InteractionBinding, ttl time.Duration) error {
	return nil
}

func (m *mockStateStore) GetInteractionBinding(ctx context.Context, interactionID string) (*core.InteractionBinding, error) {
	return nil, nil
}

func (m *mockStateStore) DeleteInteractionBinding(ctx context.Context, interactionID string) error {
	return nil
}

func (m *mockStateStore) ClaimInteractionUsageSettlement(ctx context.Context, interactionID string, ttl time.Duration) (bool, error) {
	return false, nil
}

func (m *mockStateStore) Close() error { return nil }

// mockDiscovery 实现 Discovery 接口
type mockDiscovery struct {
	endpoints []*core.Endpoint
	err       error
}

func (m *mockDiscovery) List(ctx context.Context, model string) ([]*core.Endpoint, error) {
	return m.endpoints, m.err
}

func (m *mockDiscovery) Watch(ctx context.Context, model string) (<-chan []*core.Endpoint, error) {
	ch := make(chan []*core.Endpoint)
	close(ch)
	return ch, nil
}

func (m *mockDiscovery) Close() error { return nil }

// mockLoadBalancer 实现 LoadBalancer 接口，始终选择第一个 endpoint
type mockLoadBalancer struct {
	provider  core.Provider
	callCount int
}

func (m *mockLoadBalancer) Select(gctx *core.GatewayContext, endpoints []*core.Endpoint) core.Invoker {
	m.callCount++
	if len(endpoints) == 0 {
		return nil
	}
	return NewProviderInvoker(m.provider, endpoints[0])
}

// passThroughRouter 实现 Router 接口，透传所有 endpoints
type passThroughRouter struct{}

func (r *passThroughRouter) Name() string { return "pass_through" }
func (r *passThroughRouter) Route(gctx *core.GatewayContext, endpoints []*core.Endpoint) []*core.Endpoint {
	return endpoints
}

func newTestClusterInvoker(
	discovery core.Discovery,
	lb core.LoadBalancer,
	retry *policy.RetryPolicy,
) *ClusterInvoker {
	logger, _ := zap.NewDevelopment()
	stateStore := newMockStateStore()
	cbManager := core.NewCircuitBreakerManager()
	return NewClusterInvoker(
		discovery,
		[]core.Router{&passThroughRouter{}},
		map[string]core.LoadBalancer{"round_robin": lb},
		retry,
		cbManager,
		stateStore,
		logger,
		nil,
	)
}

func newTestGatewayContext() *core.GatewayContext {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	gctx := core.AcquireContext(w, r)
	gctx.Model = "gpt-4"
	return gctx
}

func TestClusterInvoker_Success(t *testing.T) {
	ep := &core.Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4"}
	provider := &mockProvider{name: "openai"}

	discovery := &mockDiscovery{endpoints: []*core.Endpoint{ep}}
	lb := &mockLoadBalancer{provider: provider}
	retry := &policy.RetryPolicy{
		Retry:       2,
		BackoffType: "exponential_jitter",
		BaseMs:      10,
		ErrorCodes:  []string{"500", "502", "503"},
	}

	ci := newTestClusterInvoker(discovery, lb, retry)
	gctx := newTestGatewayContext()
	defer core.ReleaseContext(gctx)

	err := ci.Invoke(gctx)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if gctx.AttemptCount != 1 {
		t.Errorf("expected 1 attempt, got %d", gctx.AttemptCount)
	}
	if gctx.SelectedEndpoint == nil || gctx.SelectedEndpoint.ID != "ep-1" {
		t.Errorf("expected selected endpoint ep-1, got %v", gctx.SelectedEndpoint)
	}
}

func TestClusterInvoker_Retry(t *testing.T) {
	// 两个 endpoint：第一个会失败并被排除，第二个会成功
	ep1 := &core.Endpoint{ID: "ep-1", Code: "endpoint-code-1", Provider: "openai", Model: "gpt-4"}
	ep2 := &core.Endpoint{ID: "ep-2", Code: "endpoint-code-2", Provider: "openai", Model: "gpt-4"}

	failingProvider := &countingProvider{
		name:      "openai",
		failCount: 1, // 前1次失败
	}

	// discovery 返回两个 endpoint
	discovery := &mockDiscovery{endpoints: []*core.Endpoint{ep1, ep2}}
	lb := &mockLoadBalancer{provider: failingProvider}
	retry := &policy.RetryPolicy{
		Retry:       2,
		BackoffType: "exponential_jitter",
		BaseMs:      1,
		ErrorCodes:  []string{"500", "502", "503"},
	}

	ci := newTestClusterInvoker(discovery, lb, retry)
	gctx := newTestGatewayContext()
	defer core.ReleaseContext(gctx)

	err := ci.Invoke(gctx)
	if err != nil {
		t.Fatalf("expected no error after retry, got %v", err)
	}
	if gctx.AttemptCount != 2 {
		t.Errorf("expected 2 attempts, got %d", gctx.AttemptCount)
	}
	if len(gctx.History) != 2 {
		t.Fatalf("expected 2 history records, got %d", len(gctx.History))
	}
	firstAttempt := gctx.History[0]
	if firstAttempt.Success {
		t.Fatal("expected first attempt to be recorded as failed")
	}
	if firstAttempt.EndpointID != "ep-1" {
		t.Errorf("expected first attempt endpoint ep-1, got %q", firstAttempt.EndpointID)
	}
	if firstAttempt.EndpointCode != "endpoint-code-1" {
		t.Errorf("expected first attempt endpoint code endpoint-code-1, got %q", firstAttempt.EndpointCode)
	}
	if firstAttempt.StatusCode != 500 {
		t.Errorf("expected first attempt status 500, got %d", firstAttempt.StatusCode)
	}
	if firstAttempt.Error != "upstream error: status 500" {
		t.Errorf("expected first attempt error to be recorded, got %q", firstAttempt.Error)
	}
}

func TestClusterInvoker_ClientDisconnectDoesNotRetryOrPenalizeEndpoint(t *testing.T) {
	ep := &core.Endpoint{ID: "ep-client-cancel", Provider: "openai", Model: "gpt-4"}
	provider := &fixedErrorProvider{
		name: "openai",
		err:  fmt.Errorf("%w: context canceled", core.ErrClientDisconnected),
	}
	discovery := &mockDiscovery{endpoints: []*core.Endpoint{ep}}
	lb := &mockLoadBalancer{provider: provider}
	retry := &policy.RetryPolicy{
		Retry:         2,
		BackoffType:   "fixed",
		BaseMs:        1,
		ErrorMessages: []string{"client disconnected"},
	}
	logger, _ := zap.NewDevelopment()
	stateStore := newMockStateStore()
	cbManager := core.NewCircuitBreakerManager()
	ci := NewClusterInvoker(
		discovery,
		[]core.Router{&passThroughRouter{}},
		map[string]core.LoadBalancer{"round_robin": lb},
		retry,
		cbManager,
		stateStore,
		logger,
		nil,
	)

	gctx := newTestGatewayContext()
	defer core.ReleaseContext(gctx)
	gctx.Policy = &policy.Policy{
		CircuitBreakPolicies: []*policy.CircuitBreakPolicy{
			{
				Level:                     "ENDPOINT",
				SlidingWindowType:         "count",
				SlidingWindowSize:         1,
				MinCallsThreshold:         1,
				FailureRateThreshold:      1,
				WaitDurationInOpenState:   60000,
				ErrorMessages:             []string{"client disconnected"},
				SlowCallRateThreshold:     1,
				SlowCallDurationThreshold: 60000,
			},
		},
	}

	err := ci.Invoke(gctx)
	if !errors.Is(err, core.ErrClientDisconnected) {
		t.Fatalf("expected client disconnect, got %v", err)
	}
	if provider.callCount != 1 {
		t.Fatalf("expected no retry after client disconnect, got %d calls", provider.callCount)
	}
	if cbManager.GetState(ep.ID) != core.CircuitClosed {
		t.Fatal("client disconnect must not open the endpoint circuit breaker")
	}
	if _, ok := stateStore.latency[ep.ID]; ok {
		t.Fatal("client disconnect must not record a failure latency penalty")
	}
}

type fixedErrorProvider struct {
	name      string
	err       error
	callCount int
}

type nonRetryableTestError struct {
	message string
}

func (e *nonRetryableTestError) Error() string   { return e.message }
func (e *nonRetryableTestError) Retryable() bool { return false }

func (p *fixedErrorProvider) Name() string            { return p.name }
func (p *fixedErrorProvider) Type() core.ProviderType { return core.ProviderOpenAI }
func (p *fixedErrorProvider) RequestTypes() []core.RequestType {
	return []core.RequestType{core.RequestTypeChatCompletion}
}
func (p *fixedErrorProvider) Invoke(*core.GatewayContext) error {
	p.callCount++
	return p.err
}
func (p *fixedErrorProvider) HealthCheck(context.Context) error { return nil }
func (p *fixedErrorProvider) ValidateConfig() error             { return nil }

func TestClusterInvoker_DoesNotRetryNonRetryableError(t *testing.T) {
	ep := &core.Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4"}
	provider := &fixedErrorProvider{
		name: "openai",
		err:  &nonRetryableTestError{message: "request too large"},
	}
	excludeFailedEndpoint := false
	retry := &policy.RetryPolicy{
		Retry:                 2,
		BackoffType:           "fixed",
		BaseMs:                1,
		ErrorMessages:         []string{"too large"},
		ExcludeFailedEndpoint: &excludeFailedEndpoint,
	}

	ci := newTestClusterInvoker(
		&mockDiscovery{endpoints: []*core.Endpoint{ep}},
		&mockLoadBalancer{provider: provider},
		retry,
	)
	gctx := newTestGatewayContext()
	defer core.ReleaseContext(gctx)

	err := ci.Invoke(gctx)
	if err == nil {
		t.Fatal("expected non-retryable error")
	}
	if provider.callCount != 1 {
		t.Fatalf("provider calls = %d, want 1", provider.callCount)
	}
}

func TestRetryPolicy_ShouldRetryWithReason(t *testing.T) {
	retry := &policy.RetryPolicy{
		Retry:         2,
		BackoffType:   "exponential_jitter",
		BaseMs:        1,
		ErrorCodes:    []string{"502", "503"},
		ErrorMessages: []string{"rate limit exceeded"},
	}

	// 1. 匹配状态码
	shouldRetry, reason := retry.MatchErrorWithReason(502, "application/json", "bad gateway", nil)
	if !shouldRetry || reason != "matched status code '502' in error codes list" {
		t.Errorf("expected matched status code 502, got shouldRetry=%v, reason='%s'", shouldRetry, reason)
	}

	// 2. 匹配消息模式
	shouldRetry, reason = retry.MatchErrorWithReason(500, "application/json", "request hit rate limit exceeded, block", nil)
	if !shouldRetry || reason != "matched error message pattern 'rate limit exceeded' (error: 'request hit rate limit exceeded, block')" {
		t.Errorf("expected matched pattern, got shouldRetry=%v, reason='%s'", shouldRetry, reason)
	}

	// 3. 不匹配任何规则
	shouldRetry, reason = retry.MatchErrorWithReason(500, "application/json", "other internal error", nil)
	if shouldRetry || reason == "" {
		t.Errorf("expected not matched, got shouldRetry=%v, reason='%s'", shouldRetry, reason)
	}
}

func TestClusterInvoker_NoEndpoints(t *testing.T) {
	discovery := &mockDiscovery{endpoints: []*core.Endpoint{}}
	lb := &mockLoadBalancer{provider: &mockProvider{name: "openai"}}
	retry := &policy.RetryPolicy{
		Retry:  1,
		BaseMs: 1,
	}

	ci := newTestClusterInvoker(discovery, lb, retry)
	gctx := newTestGatewayContext()
	defer core.ReleaseContext(gctx)

	err := ci.Invoke(gctx)
	if !errors.Is(err, core.ErrNoAvailableEndpoint) {
		t.Fatalf("expected core.ErrNoAvailableEndpoint, got %v", err)
	}
}

func TestClusterInvoker_NoEndpointsWithZeroRetryReturnsFallbackSignal(t *testing.T) {
	discovery := &mockDiscovery{endpoints: []*core.Endpoint{}}
	lb := &mockLoadBalancer{provider: &mockProvider{name: "openai"}}
	retry := &policy.RetryPolicy{
		Retry:  0,
		BaseMs: 1,
	}

	ci := newTestClusterInvoker(discovery, lb, retry)
	gctx := newTestGatewayContext()
	defer core.ReleaseContext(gctx)

	err := ci.Invoke(gctx)
	if !errors.Is(err, core.ErrNoAvailableEndpoint) {
		t.Fatalf("expected core.ErrNoAvailableEndpoint, got %v", err)
	}
	if gctx.AttemptCount != 0 {
		t.Fatalf("expected no physical attempts when no endpoints exist, got %d", gctx.AttemptCount)
	}
}

func TestClusterInvoker_AllRetriesFail(t *testing.T) {
	// 三个 endpoint，全部失败后无可用 endpoint
	ep1 := &core.Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4"}
	ep2 := &core.Endpoint{ID: "ep-2", Provider: "openai", Model: "gpt-4"}
	ep3 := &core.Endpoint{ID: "ep-3", Provider: "openai", Model: "gpt-4"}

	failingProvider := &countingProvider{
		name:      "openai",
		failCount: 10, // 始终失败
	}

	discovery := &mockDiscovery{endpoints: []*core.Endpoint{ep1, ep2, ep3}}
	lb := &mockLoadBalancer{provider: failingProvider}
	retry := &policy.RetryPolicy{
		Retry:       2,
		BackoffType: "exponential_jitter",
		BaseMs:      1,
		ErrorCodes:  []string{"500", "502", "503"},
	}

	ci := newTestClusterInvoker(discovery, lb, retry)
	gctx := newTestGatewayContext()
	defer core.ReleaseContext(gctx)

	err := ci.Invoke(gctx)
	if err == nil {
		t.Fatal("expected error when all retries fail, got nil")
	}
	// 3 endpoints available, 3 retries (attempt 0 + 2 retries) = 3 attempts
	if gctx.AttemptCount != 3 {
		t.Errorf("expected 3 attempts, got %d", gctx.AttemptCount)
	}
}

func TestClusterInvoker_RetryLimitIsStrictEvenWhenMoreEndpointsExist(t *testing.T) {
	ep1 := &core.Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4"}
	ep2 := &core.Endpoint{ID: "ep-2", Provider: "openai", Model: "gpt-4"}
	ep3 := &core.Endpoint{ID: "ep-3", Provider: "openai", Model: "gpt-4"}
	ep4 := &core.Endpoint{ID: "ep-4", Provider: "openai", Model: "gpt-4"}

	provider := &countingProvider{
		name:      "openai",
		failCount: 10,
	}

	discovery := &mockDiscovery{endpoints: []*core.Endpoint{ep1, ep2, ep3, ep4}}
	lb := &mockLoadBalancer{provider: provider}
	retry := &policy.RetryPolicy{
		Retry:       2,
		BackoffType: "fixed",
		BaseMs:      1,
		ErrorCodes:  []string{"500"},
	}

	ci := newTestClusterInvoker(discovery, lb, retry)
	gctx := newTestGatewayContext()
	defer core.ReleaseContext(gctx)

	err := ci.Invoke(gctx)
	if err == nil {
		t.Fatal("expected error after retry limit is reached")
	}
	if gctx.AttemptCount != 3 {
		t.Fatalf("expected retry=2 to allow exactly 3 attempts, got %d", gctx.AttemptCount)
	}
	for _, rec := range gctx.History {
		if rec.EndpointID == ep4.ID {
			t.Fatalf("expected ep-4 not to be attempted after retry limit, history=%+v", gctx.History)
		}
	}
}

func TestClusterInvoker_RoundRobinRetriesWalkRemainingEndpointsInOrder(t *testing.T) {
	provider := &countingProvider{
		name:      "openai",
		failCount: 10,
	}
	ep1 := &core.Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4", ProviderImpl: provider}
	ep2 := &core.Endpoint{ID: "ep-2", Provider: "openai", Model: "gpt-4", ProviderImpl: provider}
	ep3 := &core.Endpoint{ID: "ep-3", Provider: "openai", Model: "gpt-4", ProviderImpl: provider}
	ep4 := &core.Endpoint{ID: "ep-4", Provider: "openai", Model: "gpt-4", ProviderImpl: provider}

	discovery := &mockDiscovery{endpoints: []*core.Endpoint{ep1, ep2, ep3, ep4}}
	retry := &policy.RetryPolicy{
		Retry:       2,
		BackoffType: "fixed",
		BaseMs:      1,
		ErrorCodes:  []string{"500"},
	}
	ci := newTestClusterInvoker(discovery, &testRoundRobin{}, retry)

	gctx1 := newTestGatewayContext()
	defer core.ReleaseContext(gctx1)
	err := ci.Invoke(gctx1)
	if err == nil {
		t.Fatal("expected first request to fail")
	}
	assertAttemptEndpoints(t, gctx1.History, []string{"ep-1", "ep-2", "ep-3"})

	gctx2 := newTestGatewayContext()
	defer core.ReleaseContext(gctx2)
	err = ci.Invoke(gctx2)
	if err == nil {
		t.Fatal("expected second request to fail")
	}
	assertAttemptEndpoints(t, gctx2.History, []string{"ep-2", "ep-3", "ep-4"})
}

type skipRetryEndpointRouter struct{ id string }

func (r skipRetryEndpointRouter) Name() string { return "skip_retry_endpoint" }
func (r skipRetryEndpointRouter) Route(_ *core.GatewayContext, endpoints []*core.Endpoint) []*core.Endpoint {
	var allowed []*core.Endpoint
	for _, ep := range endpoints {
		if ep.ID != r.id {
			allowed = append(allowed, ep)
		}
	}
	return allowed
}

func TestClusterInvoker_RoundRobinRetriesPreserveOrderWithoutBypassingRouters(t *testing.T) {
	provider := &countingProvider{name: "openai", failCount: 100}
	var endpoints []*core.Endpoint
	for _, id := range []string{"ep-1", "ep-2", "ep-3", "ep-4"} {
		endpoints = append(endpoints, &core.Endpoint{
			ID: id, Provider: "openai", Model: "gpt-4", ProviderImpl: provider,
		})
	}
	ci := newTestClusterInvoker(&mockDiscovery{endpoints: endpoints}, &testRoundRobin{}, &policy.RetryPolicy{
		Retry: 2, BackoffType: "fixed", BaseMs: 1, ErrorCodes: []string{"500"},
	})
	ci.routerChain = []core.Router{skipRetryEndpointRouter{id: "ep-3"}}
	for _, want := range [][]string{
		{"ep-1", "ep-2", "ep-4"},
		{"ep-2", "ep-4", "ep-1"},
		{"ep-4", "ep-1", "ep-2"},
	} {
		gctx := newTestGatewayContext()
		err := ci.Invoke(gctx)
		if err == nil {
			core.ReleaseContext(gctx)
			t.Fatal("expected retries to fail")
		}
		assertAttemptEndpoints(t, gctx.History, want)
		core.ReleaseContext(gctx)
	}
}

func TestClusterInvoker_ReturnsNoAvailableEndpointWhenEndpointsExhaustBeforeRetryLimit(t *testing.T) {
	ep1 := &core.Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4"}
	ep2 := &core.Endpoint{ID: "ep-2", Provider: "openai", Model: "gpt-4"}

	provider := &countingProvider{
		name:      "openai",
		failCount: 10,
	}

	discovery := &mockDiscovery{endpoints: []*core.Endpoint{ep1, ep2}}
	lb := &mockLoadBalancer{provider: provider}
	retry := &policy.RetryPolicy{
		Retry:       3,
		BackoffType: "fixed",
		BaseMs:      1,
		ErrorCodes:  []string{"500"},
	}

	ci := newTestClusterInvoker(discovery, lb, retry)
	gctx := newTestGatewayContext()
	defer core.ReleaseContext(gctx)

	err := ci.Invoke(gctx)
	if !errors.Is(err, core.ErrNoAvailableEndpoint) {
		t.Fatalf("expected ErrNoAvailableEndpoint before retry limit, got %v", err)
	}
	if gctx.AttemptCount != 2 {
		t.Fatalf("expected only 2 physical attempts, got %d", gctx.AttemptCount)
	}
}

func assertAttemptEndpoints(t *testing.T, history []core.AttemptRecord, want []string) {
	t.Helper()
	if len(history) != len(want) {
		t.Fatalf("expected %d attempts, got %d: %+v", len(want), len(history), history)
	}
	for i, rec := range history {
		if rec.EndpointID != want[i] {
			t.Fatalf("attempt %d endpoint mismatch: got %q, want %q; history=%+v", i, rec.EndpointID, want[i], history)
		}
	}
}

// countingProvider 可控制失败次数的 Provider
type countingProvider struct {
	name      string
	failCount int // 前 failCount 次调用返回错误
	callCount int32
}

func (p *countingProvider) Name() string            { return p.name }
func (p *countingProvider) Type() core.ProviderType { return core.ProviderOpenAI }
func (p *countingProvider) RequestTypes() []core.RequestType {
	return []core.RequestType{core.RequestTypeChatCompletion}
}
func (p *countingProvider) Invoke(gctx *core.GatewayContext) error {
	count := int(atomic.AddInt32(&p.callCount, 1))
	if count <= p.failCount {
		// 设置 UpstreamResponse 以便 ShouldRetry 能匹配状态码
		gctx.UpstreamResponse = &http.Response{StatusCode: 500}
		return errors.New("upstream error: status 500")
	}
	return nil
}
func (p *countingProvider) HealthCheck(ctx context.Context) error { return nil }
func (p *countingProvider) ValidateConfig() error                 { return nil }

// 编译时检查
var _ core.Provider = (*countingProvider)(nil)

// ===== 从 engine_cb_test.go 迁移的集成装配测试 =====

type testCapabilityRouter struct{}

func (r *testCapabilityRouter) Name() string { return "capability" }
func (r *testCapabilityRouter) Route(gctx *core.GatewayContext, endpoints []*core.Endpoint) []*core.Endpoint {
	var result []*core.Endpoint
	for _, ep := range endpoints {
		if ep.SupportsRequestType(gctx.RequestType) {
			result = append(result, ep)
		}
	}
	return result
}

type testCircuitBreakerRouter struct {
	cbManager *core.CircuitBreakerManager
	logger    *zap.Logger
}

func (r *testCircuitBreakerRouter) Name() string { return "circuit_breaker" }
func (r *testCircuitBreakerRouter) Route(gctx *core.GatewayContext, endpoints []*core.Endpoint) []*core.Endpoint {
	var result []*core.Endpoint
	for _, ep := range endpoints {
		serviceKey := ep.Provider + ":" + ep.Model
		if r.cbManager.IsServiceOpen(serviceKey) {
			continue
		}
		if r.cbManager.IsInstanceOpen(ep.ID) {
			continue
		}
		result = append(result, ep)
	}
	return result
}

type testRoundRobin struct {
	counter uint64
}

func (lb *testRoundRobin) Select(gctx *core.GatewayContext, endpoints []*core.Endpoint) core.Invoker {
	if len(endpoints) == 0 {
		return nil
	}
	idx := lb.counter
	lb.counter++
	ep := endpoints[idx%uint64(len(endpoints))]
	return NewProviderInvoker(ep.ProviderImpl, ep)
}

func TestBuildClusterInvoker_IncludesCircuitBreakerRouter(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	ss := newMockStateStore()
	discovery := &mockDiscovery{
		endpoints: []*core.Endpoint{
			{ID: "ep-1", Provider: "openai", Model: "gpt-4"},
			{ID: "ep-2", Provider: "openai", Model: "gpt-4"},
		},
	}

	engine := core.NewEngine(&core.EngineConfig{}, discovery, ss, nil, logger)

	// 注册默认工厂
	engine.RegisterRouterFactory("capability", func(cfg core.RouterConfig, ss core.StateStore, logger *zap.Logger) core.Router {
		return &testCapabilityRouter{}
	})
	engine.RegisterRouterFactory("circuit_breaker", func(cfg core.RouterConfig, ss core.StateStore, logger *zap.Logger) core.Router {
		return &testCircuitBreakerRouter{cbManager: engine.CircuitBreakerManager(), logger: logger}
	})
	engine.RegisterLoadBalancerFactory("round_robin", func(ss core.StateStore) core.LoadBalancer {
		return &testRoundRobin{}
	})

	invokerBuilder := NewBuilder()
	invokerInstance, err := invokerBuilder.BuildInvoker(&core.InvokerConfig{Type: "cluster"}, engine)
	if err != nil {
		t.Fatalf("build invoker failed: %v", err)
	}
	ci := invokerInstance.(*ClusterInvoker)

	// 验证 router chain 包含两个 router
	if len(ci.routerChain) != 2 {
		t.Fatalf("expected 2 routers in chain, got %d", len(ci.routerChain))
	}

	// 验证第一个是 CapabilityRouter
	if ci.routerChain[0].Name() != "capability" {
		t.Errorf("expected first router to be 'capability', got %q", ci.routerChain[0].Name())
	}

	// 验证第二个是 CircuitBreakerRouter
	if ci.routerChain[1].Name() != "circuit_breaker" {
		t.Errorf("expected second router to be 'circuit_breaker', got %q", ci.routerChain[1].Name())
	}
}

func TestBuildClusterInvoker_EndToEnd_CircuitBreakerFiltering(t *testing.T) {
	ss := newMockStateStore()

	ep1 := &core.Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4", RequestTypes: []core.RequestType{core.RequestTypeChatCompletion}}
	ep2 := &core.Endpoint{ID: "ep-2", Provider: "openai", Model: "gpt-4", RequestTypes: []core.RequestType{core.RequestTypeChatCompletion}}

	discovery := &mockDiscovery{endpoints: []*core.Endpoint{ep1, ep2}}
	logger, _ := zap.NewDevelopment()

	engine := core.NewEngine(&core.EngineConfig{}, discovery, ss, nil, logger)

	// 将 ep-1 实例级熔断设为 Open
	for i := 0; i < 5; i++ {
		engine.CircuitBreakerManager().RecordRaw("ep-1", false, 0, 0, 0, 0)
	}

	engine.RegisterRouterFactory("capability", func(cfg core.RouterConfig, ss core.StateStore, logger *zap.Logger) core.Router {
		return &testCapabilityRouter{}
	})
	engine.RegisterRouterFactory("circuit_breaker", func(cfg core.RouterConfig, ss core.StateStore, logger *zap.Logger) core.Router {
		return &testCircuitBreakerRouter{cbManager: engine.CircuitBreakerManager(), logger: logger}
	})
	engine.RegisterLoadBalancerFactory("round_robin", func(ss core.StateStore) core.LoadBalancer {
		return &testRoundRobin{}
	})

	invokerBuilder := NewBuilder()
	invokerInstance, err := invokerBuilder.BuildInvoker(&core.InvokerConfig{Type: "cluster"}, engine)
	if err != nil {
		t.Fatalf("build invoker failed: %v", err)
	}
	ci := invokerInstance.(*ClusterInvoker)

	gctx := &core.GatewayContext{
		RequestType: core.RequestTypeChatCompletion,
		Model:       "gpt-4",
	}
	gctx.Ctx = context.Background()
	gctx.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	gctx.ResponseWriter = httptest.NewRecorder()

	// Invoke 应该过滤掉 ep-1，只使用 ep-2
	err = ci.Invoke(gctx)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if gctx.SelectedEndpoint == nil {
		t.Fatal("expected selected endpoint, got nil")
	}
	if gctx.SelectedEndpoint.ID != "ep-2" {
		t.Errorf("expected ep-2 to be selected (ep-1 is circuit-open), got %s", gctx.SelectedEndpoint.ID)
	}
}

type testPriorityRouter struct{}

func (r *testPriorityRouter) Name() string { return "priority" }
func (r *testPriorityRouter) Route(gctx *core.GatewayContext, endpoints []*core.Endpoint) []*core.Endpoint {
	if len(endpoints) == 0 {
		return endpoints
	}
	minPriority := endpoints[0].Priority
	for _, ep := range endpoints[1:] {
		if ep.Priority < minPriority {
			minPriority = ep.Priority
		}
	}
	var result []*core.Endpoint
	for _, ep := range endpoints {
		if ep.Priority == minPriority {
			result = append(result, ep)
		}
	}
	return result
}

func TestClusterInvoker_PriorityFailover(t *testing.T) {
	provider := &countingProvider{
		name:      "openai",
		failCount: 1, // 第一次调用失败
	}

	// ep-1 优先级高 (1)，ep-2 优先级低 (2)
	ep1 := &core.Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4", Priority: 1, ProviderImpl: provider}
	ep2 := &core.Endpoint{ID: "ep-2", Provider: "openai", Model: "gpt-4", Priority: 2, ProviderImpl: provider}

	discovery := &mockDiscovery{endpoints: []*core.Endpoint{ep1, ep2}}
	logger, _ := zap.NewDevelopment()
	stateStore := newMockStateStore()
	cbManager := core.NewCircuitBreakerManager()

	// 这里使用包含 testPriorityRouter 的路由链
	ci := NewClusterInvoker(
		discovery,
		[]core.Router{&testPriorityRouter{}},
		map[string]core.LoadBalancer{"round_robin": &testRoundRobin{}},
		&policy.RetryPolicy{
			Retry:       1,
			BackoffType: "fixed",
			BaseMs:      1,
			ErrorCodes:  []string{"500"},
		},
		cbManager,
		stateStore,
		logger,
		nil,
	)

	gctx := newTestGatewayContext()
	defer core.ReleaseContext(gctx)

	err := ci.Invoke(gctx)
	if err != nil {
		t.Fatalf("expected failover to succeed, got error: %v", err)
	}

	if gctx.AttemptCount != 2 {
		t.Errorf("expected 2 attempts (first failed, second succeeded), got %d", gctx.AttemptCount)
	}

	if gctx.SelectedEndpoint == nil {
		t.Fatal("expected selected endpoint, got nil")
	}
	if gctx.SelectedEndpoint.ID != "ep-2" {
		t.Errorf("expected failover to backup endpoint ep-2 (Priority 2), got %s", gctx.SelectedEndpoint.ID)
	}
}

func TestClusterInvoker_ExcludeFailedEndpointFalse_RetriesOnSameEndpoint(t *testing.T) {
	provider := &countingProvider{
		name:      "openai",
		failCount: 2, // 失败2次，需要第3次才成功
	}

	ep1 := &core.Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4", ProviderImpl: provider}
	ep2 := &core.Endpoint{ID: "ep-2", Provider: "openai", Model: "gpt-4", ProviderImpl: provider}

	discovery := &mockDiscovery{endpoints: []*core.Endpoint{ep1, ep2}}
	logger, _ := zap.NewDevelopment()
	stateStore := newMockStateStore()
	cbManager := core.NewCircuitBreakerManager()

	excludeFalse := false
	ci := NewClusterInvoker(
		discovery,
		[]core.Router{},
		map[string]core.LoadBalancer{"round_robin": &testRoundRobin{}},
		&policy.RetryPolicy{
			Retry:                 2,
			BackoffType:           "fixed",
			BaseMs:                1,
			ErrorCodes:            []string{"500"},
			ExcludeFailedEndpoint: &excludeFalse,
		},
		cbManager,
		stateStore,
		logger,
		nil,
	)

	gctx := newTestGatewayContext()
	defer core.ReleaseContext(gctx)

	err := ci.Invoke(gctx)
	if err != nil {
		t.Fatalf("expected retry on same endpoint to succeed eventually, got error: %v", err)
	}

	if gctx.AttemptCount != 3 {
		t.Errorf("expected 3 attempts, got %d", gctx.AttemptCount)
	}

	// 因为 exclude_failed_endpoint 为 false，所以三次都是分配在 ep-1
	if gctx.SelectedEndpoint == nil || gctx.SelectedEndpoint.ID != "ep-1" {
		t.Errorf("expected selected endpoint to be ep-1, got %v", gctx.SelectedEndpoint)
	}
}

func TestClusterInvoker_ExcludeFailedEndpointFalse_AbortedWhenCircuitBreakerOpen(t *testing.T) {
	provider := &countingProvider{
		name:      "openai",
		failCount: 5, // 总是失败
	}

	ep1 := &core.Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4", ProviderImpl: provider}

	discovery := &mockDiscovery{endpoints: []*core.Endpoint{ep1}}
	logger, _ := zap.NewDevelopment()
	stateStore := newMockStateStore()
	cbManager := core.NewCircuitBreakerManager()

	excludeFalse := false
	ci := NewClusterInvoker(
		discovery,
		[]core.Router{},
		map[string]core.LoadBalancer{"round_robin": &testRoundRobin{}},
		&policy.RetryPolicy{
			Retry:                 3,
			BackoffType:           "fixed",
			BaseMs:                1,
			ErrorCodes:            []string{"500"},
			ExcludeFailedEndpoint: &excludeFalse,
		},
		cbManager,
		stateStore,
		logger,
		nil,
	)

	// 先让 ep-1 连续失败 10 次触发熔断
	for i := 0; i < 10; i++ {
		cbManager.RecordRaw("ep-1", false, 0, 0, 0, 0)
	}

	gctx := newTestGatewayContext()
	defer core.ReleaseContext(gctx)

	err := ci.Invoke(gctx)
	if err == nil {
		t.Fatal("expected error due to circuit breaker Open, got nil")
	}

	// 应该在第 1 次 Attempt 真正请求前（由于已熔断）就直接被阻断返回错误，所以 AttemptCount 应该为 0
	if gctx.AttemptCount != 0 {
		t.Errorf("expected 0 attempts (aborted before execution), got %d", gctx.AttemptCount)
	}
}

func TestClusterInvoker_FatalErrAbortsRetry(t *testing.T) {
	provider := &countingProvider{
		name:      "openai",
		failCount: 5,
	}

	ep1 := &core.Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4", ProviderImpl: provider}
	discovery := &mockDiscovery{endpoints: []*core.Endpoint{ep1}}
	logger, _ := zap.NewDevelopment()
	stateStore := newMockStateStore()
	cbManager := core.NewCircuitBreakerManager()

	ci := NewClusterInvoker(
		discovery,
		[]core.Router{},
		map[string]core.LoadBalancer{"round_robin": &testRoundRobin{}},
		&policy.RetryPolicy{
			Retry:      3,
			ErrorCodes: []string{"500"},
		},
		cbManager,
		stateStore,
		logger,
		nil,
	)

	gctx := newTestGatewayContext()
	defer core.ReleaseContext(gctx)

	// 强制注入 FatalErr
	gctx.FatalErr = core.ErrFatalNoAvailableEndpoint

	err := ci.Invoke(gctx)
	if err == nil || err.Error() != core.ErrFatalNoAvailableEndpoint.Error() {
		t.Fatalf("expected ErrFatalNoAvailableEndpoint, got %v", err)
	}

	// 应该在第 1 次 Attempt 执行前就直接因为 FatalErr 返回，所以 AttemptCount 为 0
	if gctx.AttemptCount != 0 {
		t.Errorf("expected 0 attempts, got %d", gctx.AttemptCount)
	}
}

func TestClusterInvoker_PinnedEndpointCircuitOpenReturnsFatalNoDegrade(t *testing.T) {
	logger := zap.NewNop()
	stateStore := newMockStateStore()
	cbManager := core.NewCircuitBreakerManager()

	p1 := &countingProvider{name: "gemini"}
	p2 := &countingProvider{name: "gemini"}

	ep1 := &core.Endpoint{
		ID:               "ep-1",
		Provider:         "gemini-a",
		ProviderProtocol: string(core.ProtocolGemini),
		Model:            "gemini-2.5-flash",
		RequestTypes:     []core.RequestType{core.RequestTypeGeminiInteractions},
		ProviderImpl:     p1,
	}
	ep2 := &core.Endpoint{
		ID:               "ep-2",
		Provider:         "gemini-b",
		ProviderProtocol: string(core.ProtocolGemini),
		Model:            "gemini-2.5-flash",
		RequestTypes:     []core.RequestType{core.RequestTypeGeminiInteractions},
		ProviderImpl:     p2,
	}

	// Open ep-1 circuit breaker; keep ep-2 closed/healthy.
	cbManager.RecordRaw(ep1.ID, false, 10, 1, 1, 30*time.Second)
	if cbManager.GetState(ep1.ID) != core.CircuitOpen {
		t.Fatalf("expected ep-1 circuit open, got %v", cbManager.GetState(ep1.ID))
	}

	ci := NewClusterInvoker(
		&mockDiscovery{endpoints: []*core.Endpoint{ep1, ep2}},
		[]core.Router{
			routers.NewPinnedEndpointRouter(),
			routers.NewCircuitBreakerRouter(cbManager, false, logger),
		},
		map[string]core.LoadBalancer{"round_robin": &testRoundRobin{}},
		&policy.RetryPolicy{Retry: 1, BaseMs: 1, ErrorCodes: []string{"500"}},
		cbManager,
		stateStore,
		logger,
		nil,
	)

	gctx := newTestGatewayContext()
	defer core.ReleaseContext(gctx)
	gctx.RequestType = core.RequestTypeGeminiInteractions
	gctx.Model = "gemini-2.5-flash"
	gctx.PinEndpointRequired = true
	gctx.PinnedEndpointID = "ep-1"
	gctx.Policy = &policy.Policy{
		CircuitBreakPolicies: []*policy.CircuitBreakPolicy{
			{
				ID:                      "cb-instance",
				Level:                   "INSTANCE",
				SlidingWindowSize:       10,
				MinCallsThreshold:       1,
				FailureRateThreshold:    1,
				WaitDurationInOpenState: 30000,
			},
		},
		InvocationPolicy: &policy.InvocationPolicy{
			FallbackPolicy: &policy.FallbackPolicy{Targets: []string{"gemini-2.5-pro"}},
		},
	}

	err := ci.Invoke(gctx)
	if !errors.Is(err, core.ErrFatalNoAvailableEndpoint) {
		t.Fatalf("expected ErrFatalNoAvailableEndpoint, got %v", err)
	}
	if gctx.FatalErr != core.ErrFatalNoAvailableEndpoint {
		t.Fatalf("expected gctx.FatalErr == ErrFatalNoAvailableEndpoint, got %v", gctx.FatalErr)
	}
	if core.CanFallbackModel(gctx, err) {
		t.Fatal("expected CanFallbackModel == false when pinned endpoint is unavailable")
	}
	if atomic.LoadInt32(&p1.callCount) != 0 {
		t.Fatalf("expected ep-1 not invoked when circuit open, got %d calls", atomic.LoadInt32(&p1.callCount))
	}
	if atomic.LoadInt32(&p2.callCount) != 0 {
		t.Fatalf("expected ep-2 never invoked when ep-1 is pinned, got %d calls", atomic.LoadInt32(&p2.callCount))
	}
}

func TestClusterInvoker_PreviousInteractionUnboundSingleVsMulti(t *testing.T) {
	t.Run("single surviving endpoint after capability filter passes through", func(t *testing.T) {
		logger := zap.NewNop()
		stateStore := newMockStateStore()
		cbManager := core.NewCircuitBreakerManager()

		p1 := &countingProvider{name: "gemini"}
		p2 := &countingProvider{name: "openai"}

		ep1 := &core.Endpoint{
			ID:               "ep-1",
			Provider:         "gemini-a",
			ProviderProtocol: string(core.ProtocolGemini),
			Model:            "gemini-2.5-flash",
			RequestTypes:     []core.RequestType{core.RequestTypeGeminiInteractions},
			ProviderImpl:     p1,
		}
		// ep-2 does not support RequestTypeGeminiInteractions and will be dropped by CapabilityRouter.
		ep2 := &core.Endpoint{
			ID:               "ep-2",
			Provider:         "openai-a",
			ProviderProtocol: string(core.ProtocolOpenAI),
			Model:            "gemini-2.5-flash",
			RequestTypes:     []core.RequestType{core.RequestTypeChatCompletion},
			ProviderImpl:     p2,
		}

		ci := NewClusterInvoker(
			&mockDiscovery{endpoints: []*core.Endpoint{ep1, ep2}},
			[]core.Router{
				routers.NewPinnedEndpointRouter(),
				&routers.CapabilityRouter{},
				routers.NewCircuitBreakerRouter(cbManager, false, logger),
				routers.NewPriorityRouter(logger),
			},
			map[string]core.LoadBalancer{"round_robin": &testRoundRobin{}},
			&policy.RetryPolicy{Retry: 0, BaseMs: 1},
			cbManager,
			stateStore,
			logger,
			nil,
		)

		gctx := newTestGatewayContext()
		defer core.ReleaseContext(gctx)
		gctx.RequestType = core.RequestTypeGeminiInteractions
		gctx.Model = "gemini-2.5-flash"
		gctx.PreviousInteractionUnbound = true

		err := ci.Invoke(gctx)
		if err != nil {
			t.Fatalf("expected single surviving endpoint to succeed, got %v", err)
		}
		if gctx.SelectedEndpoint == nil || gctx.SelectedEndpoint.ID != "ep-1" {
			t.Fatalf("expected selected endpoint ep-1, got %v", gctx.SelectedEndpoint)
		}
		if atomic.LoadInt32(&p1.callCount) != 1 || atomic.LoadInt32(&p2.callCount) != 0 {
			t.Fatalf("expected p1=1 p2=0, got p1=%d p2=%d", atomic.LoadInt32(&p1.callCount), atomic.LoadInt32(&p2.callCount))
		}
	})

	t.Run("multiple surviving endpoints returns 404 even when one has circuit open", func(t *testing.T) {
		logger := zap.NewNop()
		stateStore := newMockStateStore()
		cbManager := core.NewCircuitBreakerManager()

		p1 := &countingProvider{name: "gemini"}
		p2 := &countingProvider{name: "gemini"}

		ep1 := &core.Endpoint{
			ID:               "ep-1",
			Provider:         "gemini-a",
			ProviderProtocol: string(core.ProtocolGemini),
			Model:            "gemini-2.5-flash",
			RequestTypes:     []core.RequestType{core.RequestTypeGeminiInteractions},
			ProviderImpl:     p1,
		}
		ep2 := &core.Endpoint{
			ID:               "ep-2",
			Provider:         "gemini-b",
			ProviderProtocol: string(core.ProtocolGemini),
			Model:            "gemini-2.5-flash",
			RequestTypes:     []core.RequestType{core.RequestTypeGeminiInteractions},
			ProviderImpl:     p2,
		}

		// Even with ep-1 open in circuit breaker, 404 check must occur before circuit_breaker runs.
		cbManager.RecordRaw(ep1.ID, false, 10, 1, 1, 30*time.Second)
		if cbManager.GetState(ep1.ID) != core.CircuitOpen {
			t.Fatalf("expected ep-1 circuit open, got %v", cbManager.GetState(ep1.ID))
		}

		ci := NewClusterInvoker(
			&mockDiscovery{endpoints: []*core.Endpoint{ep1, ep2}},
			[]core.Router{
				routers.NewPinnedEndpointRouter(),
				&routers.CapabilityRouter{},
				routers.NewCircuitBreakerRouter(cbManager, false, logger),
				routers.NewPriorityRouter(logger),
			},
			map[string]core.LoadBalancer{"round_robin": &testRoundRobin{}},
			&policy.RetryPolicy{Retry: 1, BaseMs: 1, ErrorCodes: []string{"500"}},
			cbManager,
			stateStore,
			logger,
			nil,
		)

		gctx := newTestGatewayContext()
		defer core.ReleaseContext(gctx)
		gctx.RequestType = core.RequestTypeGeminiInteractions
		gctx.Model = "gemini-2.5-flash"
		gctx.PreviousInteractionUnbound = true
		gctx.Policy = &policy.Policy{
			CircuitBreakPolicies: []*policy.CircuitBreakPolicy{
				{
					ID:                      "cb-instance",
					Level:                   "INSTANCE",
					SlidingWindowSize:       10,
					MinCallsThreshold:       1,
					FailureRateThreshold:    1,
					WaitDurationInOpenState: 30000,
				},
			},
			InvocationPolicy: &policy.InvocationPolicy{
				FallbackPolicy: &policy.FallbackPolicy{Targets: []string{"gemini-2.5-pro"}},
			},
		}

		err := ci.Invoke(gctx)
		if err == nil {
			t.Fatal("expected 404 GatewayError, got nil")
		}
		var httpErr *core.GatewayError
		if !errors.As(err, &httpErr) {
			t.Fatalf("expected *core.GatewayError, got %T (%v)", err, err)
		}
		if core.HTTPStatusCode(err) != http.StatusNotFound {
			t.Fatalf("expected HTTP status 404, got %d", core.HTTPStatusCode(err))
		}
		if !core.ShouldBypassDegrade(err) {
			t.Fatal("expected interaction 404 to bypass degrade")
		}
		if gctx.FatalErr == nil {
			t.Fatal("expected gctx.FatalErr != nil")
		}
		if core.CanFallbackModel(gctx, err) {
			t.Fatal("expected CanFallbackModel == false for unbound multi-endpoint 404")
		}
		if atomic.LoadInt32(&p1.callCount) != 0 || atomic.LoadInt32(&p2.callCount) != 0 {
			t.Fatalf("expected neither endpoint invoked, got p1=%d p2=%d", atomic.LoadInt32(&p1.callCount), atomic.LoadInt32(&p2.callCount))
		}
	})
}

type pinnedBodyErrorProvider struct {
	name      string
	failUntil int32
	calls     atomic.Int32
	seenKeys  []string
	mu        sync.Mutex
}

func (p *pinnedBodyErrorProvider) Name() string            { return p.name }
func (p *pinnedBodyErrorProvider) Type() core.ProviderType { return core.ProviderGemini }
func (p *pinnedBodyErrorProvider) RequestTypes() []core.RequestType {
	return []core.RequestType{core.RequestTypeGeminiInteractions}
}
func (p *pinnedBodyErrorProvider) Invoke(gctx *core.GatewayContext) error {
	n := p.calls.Add(1)
	if gctx.SelectedEndpoint != nil {
		p.mu.Lock()
		p.seenKeys = append(p.seenKeys, gctx.SelectedEndpoint.APIKey)
		p.mu.Unlock()
	}
	if n <= p.failUntil {
		gctx.UpstreamResponse = &http.Response{
			StatusCode: http.StatusInternalServerError,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
		}
		gctx.UpstreamBody = []byte(`{"error":{"code":500,"message":"upstream boom"}}`)
		return errors.New("upstream error: status 500")
	}
	gctx.UpstreamResponse = &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
	}
	gctx.UpstreamBody = []byte(`{"id":"int_retried","status":"completed"}`)
	return nil
}
func (p *pinnedBodyErrorProvider) HealthCheck(context.Context) error { return nil }
func (p *pinnedBodyErrorProvider) ValidateConfig() error             { return nil }

func TestClusterInvoker_PinnedEndpointRetryPolicyPreservesUpstreamErrorAndTelemetry(t *testing.T) {
	t.Run("single endpoint with ExcludeFailedEndpoint=true returns upstream 500 without backoff sleep", func(t *testing.T) {
		logger := zap.NewNop()
		stateStore := newMockStateStore()
		cbManager := core.NewCircuitBreakerManager()
		p1 := &pinnedBodyErrorProvider{name: "gemini", failUntil: 10}
		ep1 := &core.Endpoint{
			ID:               "ep-1",
			Provider:         "google-a",
			ProviderCode:     "google",
			ProviderProtocol: string(core.ProtocolGemini),
			Model:            "gemini-2.5-flash",
			APIKey:           "key-a",
			RequestTypes:     []core.RequestType{core.RequestTypeGeminiInteractions},
			ProviderImpl:     p1,
		}

		ci := NewClusterInvoker(
			&mockDiscovery{endpoints: []*core.Endpoint{ep1}},
			[]core.Router{routers.NewPinnedEndpointRouter()},
			map[string]core.LoadBalancer{"round_robin": &testRoundRobin{}},
			&policy.RetryPolicy{Retry: 1, BackoffType: "fixed", BaseMs: 250, ErrorCodes: []string{"500"}},
			cbManager,
			stateStore,
			logger,
			nil,
		)

		gctx := newTestGatewayContext()
		defer core.ReleaseContext(gctx)
		gctx.RequestType = core.RequestTypeGeminiInteractions
		gctx.Model = "gemini-2.5-flash"
		gctx.PinEndpointRequired = true
		gctx.PinnedEndpointID = "ep-1"
		gctx.PinnedUpstreamKeyHash = core.HashUpstreamKey("key-a")

		start := time.Now()
		err := ci.Invoke(gctx)
		elapsed := time.Since(start)

		if err == nil || err.Error() != "upstream error: status 500" {
			t.Fatalf("expected upstream 500 error, got %v", err)
		}
		if errors.Is(err, core.ErrNoAvailableEndpoint) || errors.Is(err, core.ErrFatalNoAvailableEndpoint) {
			t.Fatalf("upstream 500 must not be masked by %v", err)
		}
		if gctx.FatalErr != nil {
			t.Fatalf("expected gctx.FatalErr == nil, got %v", gctx.FatalErr)
		}
		if gctx.SelectedEndpoint == nil || gctx.SelectedEndpoint.ID != "ep-1" {
			t.Fatalf("expected SelectedEndpoint ep-1 preserved, got %v", gctx.SelectedEndpoint)
		}
		if gctx.UpstreamResponse == nil || gctx.UpstreamResponse.StatusCode != http.StatusInternalServerError {
			t.Fatalf("expected UpstreamResponse 500 preserved, got %v", gctx.UpstreamResponse)
		}
		if string(gctx.UpstreamBody) != `{"error":{"code":500,"message":"upstream boom"}}` {
			t.Fatalf("expected UpstreamBody preserved, got %q", gctx.UpstreamBody)
		}
		if gctx.AttemptCount != 1 {
			t.Fatalf("expected 1 attempt, got %d", gctx.AttemptCount)
		}
		if elapsed >= 150*time.Millisecond {
			t.Fatalf("expected zero unnecessary backoff sleep, elapsed=%v", elapsed)
		}
	})

	t.Run("multi endpoint with ExcludeFailedEndpoint=true returns upstream 500 without drifting or sleeping", func(t *testing.T) {
		logger := zap.NewNop()
		stateStore := newMockStateStore()
		cbManager := core.NewCircuitBreakerManager()
		p1 := &pinnedBodyErrorProvider{name: "gemini", failUntil: 10}
		p2 := &pinnedBodyErrorProvider{name: "gemini", failUntil: 0}
		ep1 := &core.Endpoint{
			ID:               "ep-1",
			Provider:         "google-a",
			ProviderCode:     "google",
			ProviderProtocol: string(core.ProtocolGemini),
			Model:            "gemini-2.5-flash",
			APIKey:           "key-a",
			RequestTypes:     []core.RequestType{core.RequestTypeGeminiInteractions},
			ProviderImpl:     p1,
		}
		ep2 := &core.Endpoint{
			ID:               "ep-2",
			Provider:         "google-b",
			ProviderCode:     "google",
			ProviderProtocol: string(core.ProtocolGemini),
			Model:            "gemini-2.5-flash",
			APIKey:           "key-b",
			RequestTypes:     []core.RequestType{core.RequestTypeGeminiInteractions},
			ProviderImpl:     p2,
		}

		ci := NewClusterInvoker(
			&mockDiscovery{endpoints: []*core.Endpoint{ep1, ep2}},
			[]core.Router{routers.NewPinnedEndpointRouter()},
			map[string]core.LoadBalancer{"round_robin": &testRoundRobin{}},
			&policy.RetryPolicy{Retry: 2, BackoffType: "fixed", BaseMs: 250, ErrorCodes: []string{"500"}},
			cbManager,
			stateStore,
			logger,
			nil,
		)

		gctx := newTestGatewayContext()
		defer core.ReleaseContext(gctx)
		gctx.RequestType = core.RequestTypeGeminiInteractions
		gctx.Model = "gemini-2.5-flash"
		gctx.PinEndpointRequired = true
		gctx.PinnedEndpointID = "ep-1"
		gctx.PinnedUpstreamKeyHash = core.HashUpstreamKey("key-a")

		start := time.Now()
		err := ci.Invoke(gctx)
		elapsed := time.Since(start)

		if err == nil || err.Error() != "upstream error: status 500" {
			t.Fatalf("expected upstream 500 error, got %v", err)
		}
		if gctx.SelectedEndpoint == nil || gctx.SelectedEndpoint.ID != "ep-1" {
			t.Fatalf("expected SelectedEndpoint ep-1 preserved, got %v", gctx.SelectedEndpoint)
		}
		if gctx.UpstreamResponse == nil || gctx.UpstreamResponse.StatusCode != http.StatusInternalServerError {
			t.Fatalf("expected UpstreamResponse 500 preserved, got %v", gctx.UpstreamResponse)
		}
		if string(gctx.UpstreamBody) != `{"error":{"code":500,"message":"upstream boom"}}` {
			t.Fatalf("expected UpstreamBody preserved, got %q", gctx.UpstreamBody)
		}
		if p2.calls.Load() != 0 {
			t.Fatalf("expected unpinned ep-2 never called, got %d", p2.calls.Load())
		}
		if elapsed >= 150*time.Millisecond {
			t.Fatalf("expected zero unnecessary backoff sleep, elapsed=%v", elapsed)
		}
	})

	t.Run("cross-model pinned with ExcludeFailedEndpoint=true preserves upstream 500 and telemetry when matching key exhausted", func(t *testing.T) {
		logger := zap.NewNop()
		stateStore := newMockStateStore()
		cbManager := core.NewCircuitBreakerManager()
		p1 := &pinnedBodyErrorProvider{name: "gemini", failUntil: 10}
		p2 := &pinnedBodyErrorProvider{name: "gemini", failUntil: 0}
		ep1 := &core.Endpoint{
			ID:               "ep-pro-a",
			Provider:         "google-a",
			ProviderCode:     "google",
			ProviderProtocol: string(core.ProtocolGemini),
			Model:            "gemini-2.5-pro",
			APIKey:           "key-a",
			RequestTypes:     []core.RequestType{core.RequestTypeGeminiInteractions},
			ProviderImpl:     p1,
		}
		ep2 := &core.Endpoint{
			ID:               "ep-pro-b",
			Provider:         "google-b",
			ProviderCode:     "google",
			ProviderProtocol: string(core.ProtocolGemini),
			Model:            "gemini-2.5-pro",
			APIKey:           "key-b",
			RequestTypes:     []core.RequestType{core.RequestTypeGeminiInteractions},
			ProviderImpl:     p2,
		}

		ci := NewClusterInvoker(
			&mockDiscovery{endpoints: []*core.Endpoint{ep1, ep2}},
			[]core.Router{routers.NewPinnedEndpointRouter()},
			map[string]core.LoadBalancer{"round_robin": &testRoundRobin{}},
			&policy.RetryPolicy{Retry: 2, BackoffType: "fixed", BaseMs: 250, ErrorCodes: []string{"500"}},
			cbManager,
			stateStore,
			logger,
			nil,
		)

		gctx := newTestGatewayContext()
		defer core.ReleaseContext(gctx)
		gctx.RequestType = core.RequestTypeGeminiInteractions
		gctx.Model = "gemini-2.5-pro"
		gctx.PinEndpointRequired = true
		gctx.PinnedProviderCode = "google"
		gctx.PinnedUpstreamKeyHash = core.HashUpstreamKey("key-a")

		err := ci.Invoke(gctx)
		if err == nil || err.Error() != "upstream error: status 500" {
			t.Fatalf("expected upstream 500 error, got %v", err)
		}
		if gctx.SelectedEndpoint == nil || gctx.SelectedEndpoint.ID != "ep-pro-a" {
			t.Fatalf("expected SelectedEndpoint ep-pro-a preserved, got %v", gctx.SelectedEndpoint)
		}
		if gctx.UpstreamResponse == nil || gctx.UpstreamResponse.StatusCode != http.StatusInternalServerError {
			t.Fatalf("expected UpstreamResponse 500 preserved, got %v", gctx.UpstreamResponse)
		}
		if string(gctx.UpstreamBody) != `{"error":{"code":500,"message":"upstream boom"}}` {
			t.Fatalf("expected UpstreamBody preserved, got %q", gctx.UpstreamBody)
		}
		if p2.calls.Load() != 0 {
			t.Fatalf("expected unpinned key-b ep-pro-b never called, got %d", p2.calls.Load())
		}
	})

	t.Run("cross-model pinned with backup same-key endpoint circuit open restores initial 500 telemetry", func(t *testing.T) {
		logger := zap.NewNop()
		stateStore := newMockStateStore()
		cbManager := core.NewCircuitBreakerManager()
		p1 := &pinnedBodyErrorProvider{name: "gemini", failUntil: 10}
		p2 := &pinnedBodyErrorProvider{name: "gemini", failUntil: 0}
		ep1 := &core.Endpoint{
			ID:               "ep-pro-a1",
			Provider:         "google-a1",
			ProviderCode:     "google",
			ProviderProtocol: string(core.ProtocolGemini),
			Model:            "gemini-2.5-pro",
			APIKey:           "key-a",
			RequestTypes:     []core.RequestType{core.RequestTypeGeminiInteractions},
			ProviderImpl:     p1,
		}
		ep2 := &core.Endpoint{
			ID:               "ep-pro-a2",
			Provider:         "google-a2",
			ProviderCode:     "google",
			ProviderProtocol: string(core.ProtocolGemini),
			Model:            "gemini-2.5-pro",
			APIKey:           "key-a",
			RequestTypes:     []core.RequestType{core.RequestTypeGeminiInteractions},
			ProviderImpl:     p2,
		}
		// Open ep-pro-a2 circuit breaker before invocation.
		cbManager.RecordRaw(ep2.ID, false, 10, 1, 1, 30*time.Second)

		ci := NewClusterInvoker(
			&mockDiscovery{endpoints: []*core.Endpoint{ep1, ep2}},
			[]core.Router{
				routers.NewPinnedEndpointRouter(),
				routers.NewCircuitBreakerRouter(cbManager, false, logger),
			},
			map[string]core.LoadBalancer{"round_robin": &testRoundRobin{}},
			&policy.RetryPolicy{Retry: 2, BackoffType: "fixed", BaseMs: 1, ErrorCodes: []string{"500"}},
			cbManager,
			stateStore,
			logger,
			nil,
		)

		gctx := newTestGatewayContext()
		defer core.ReleaseContext(gctx)
		gctx.RequestType = core.RequestTypeGeminiInteractions
		gctx.Model = "gemini-2.5-pro"
		gctx.PinEndpointRequired = true
		gctx.PinnedProviderCode = "google"
		gctx.PinnedUpstreamKeyHash = core.HashUpstreamKey("key-a")
		gctx.Policy = &policy.Policy{
			CircuitBreakPolicies: []*policy.CircuitBreakPolicy{
				{
					ID:                      "cb-instance",
					Level:                   "INSTANCE",
					SlidingWindowSize:       10,
					MinCallsThreshold:       1,
					FailureRateThreshold:    1,
					WaitDurationInOpenState: 30000,
				},
			},
		}

		err := ci.Invoke(gctx)
		if err == nil || err.Error() != "upstream error: status 500" {
			t.Fatalf("expected upstream 500 error restored after backup breaker open, got %v", err)
		}
		if gctx.SelectedEndpoint == nil || gctx.SelectedEndpoint.ID != "ep-pro-a1" {
			t.Fatalf("expected SelectedEndpoint ep-pro-a1 restored, got %v", gctx.SelectedEndpoint)
		}
		if gctx.UpstreamResponse == nil || gctx.UpstreamResponse.StatusCode != http.StatusInternalServerError {
			t.Fatalf("expected UpstreamResponse 500 restored, got %v", gctx.UpstreamResponse)
		}
		if string(gctx.UpstreamBody) != `{"error":{"code":500,"message":"upstream boom"}}` {
			t.Fatalf("expected UpstreamBody restored, got %q", gctx.UpstreamBody)
		}
		if p2.calls.Load() != 0 {
			t.Fatalf("expected circuit-open backup never called, got %d", p2.calls.Load())
		}
	})

	t.Run("pinned endpoint with ExcludeFailedEndpoint=false retries same pinned endpoint without drifting to shared-ID peer", func(t *testing.T) {
		logger := zap.NewNop()
		stateStore := newMockStateStore()
		cbManager := core.NewCircuitBreakerManager()
		pA := &pinnedBodyErrorProvider{name: "gemini", failUntil: 1}
		pB := &pinnedBodyErrorProvider{name: "gemini", failUntil: 0}
		epA := &core.Endpoint{
			ID:               "ep-shared",
			Provider:         "google",
			ProviderCode:     "google",
			ProviderProtocol: string(core.ProtocolGemini),
			Model:            "gemini-2.5-flash",
			APIKey:           "key-a",
			RequestTypes:     []core.RequestType{core.RequestTypeGeminiInteractions},
			ProviderImpl:     pA,
		}
		epB := &core.Endpoint{
			ID:               "ep-shared",
			Provider:         "google",
			ProviderCode:     "google",
			ProviderProtocol: string(core.ProtocolGemini),
			Model:            "gemini-2.5-flash",
			APIKey:           "key-b",
			RequestTypes:     []core.RequestType{core.RequestTypeGeminiInteractions},
			ProviderImpl:     pB,
		}

		excludeFalse := false
		ci := NewClusterInvoker(
			&mockDiscovery{endpoints: []*core.Endpoint{epA, epB}},
			[]core.Router{routers.NewPinnedEndpointRouter()},
			map[string]core.LoadBalancer{"round_robin": &testRoundRobin{}},
			&policy.RetryPolicy{
				Retry:                 1,
				BackoffType:           "fixed",
				BaseMs:                1,
				ErrorCodes:            []string{"500"},
				ExcludeFailedEndpoint: &excludeFalse,
			},
			cbManager,
			stateStore,
			logger,
			nil,
		)

		gctx := newTestGatewayContext()
		defer core.ReleaseContext(gctx)
		gctx.RequestType = core.RequestTypeGeminiInteractions
		gctx.Model = "gemini-2.5-flash"
		gctx.PinEndpointRequired = true
		gctx.PinnedEndpointID = "ep-shared"
		gctx.PinnedUpstreamKeyHash = core.HashUpstreamKey("key-a")

		err := ci.Invoke(gctx)
		if err != nil {
			t.Fatalf("expected retry on pinned epA to succeed, got %v", err)
		}
		if gctx.AttemptCount != 2 {
			t.Fatalf("expected 2 attempts, got %d", gctx.AttemptCount)
		}
		if pA.calls.Load() != 2 {
			t.Fatalf("expected epA called 2 times, got %d", pA.calls.Load())
		}
		if pB.calls.Load() != 0 {
			t.Fatalf("expected epB (key-b) called 0 times, got %d", pB.calls.Load())
		}
		if gctx.SelectedEndpoint == nil || gctx.SelectedEndpoint.APIKey != "key-a" {
			t.Fatalf("expected SelectedEndpoint APIKey key-a, got %v", gctx.SelectedEndpoint)
		}
	})
}

func TestClusterInvoker_BackoffRespectsClientCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var calls atomic.Int32
	ep1 := &core.Endpoint{ID: "ep-1", Provider: "openai", Model: "gpt-4"}
	ep2 := &core.Endpoint{ID: "ep-2", Provider: "openai", Model: "gpt-4"}
	prov := &funcProvider{fn: func(g *core.GatewayContext) error {
		calls.Add(1)
		g.UpstreamResponse = &http.Response{StatusCode: http.StatusInternalServerError, Header: http.Header{}}
		go func() {
			time.Sleep(15 * time.Millisecond)
			cancel()
		}()
		return core.NewUpstreamError(http.StatusInternalServerError, nil, true)
	}}
	ep1.ProviderImpl = prov
	ep2.ProviderImpl = prov

	ci := NewClusterInvoker(
		&mockDiscovery{endpoints: []*core.Endpoint{ep1, ep2}},
		nil,
		map[string]core.LoadBalancer{"round_robin": &mockLoadBalancer{provider: prov}},
		&policy.RetryPolicy{
			Retry:      2,
			BaseMs:     5000,
			ErrorCodes: []string{"500"},
		},
		core.NewCircuitBreakerManager(),
		newMockStateStore(),
		zap.NewNop(),
		nil,
	)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(ctx)
	gctx := core.AcquireContext(httptest.NewRecorder(), req)
	defer core.ReleaseContext(gctx)
	gctx.Model = "gpt-4"

	start := time.Now()
	err := ci.Invoke(gctx)
	elapsed := time.Since(start)

	if !errors.Is(err, core.ErrClientDisconnected) {
		t.Fatalf("got err=%v, want ErrClientDisconnected", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected only 1 attempt before cancel during backoff, got %d", calls.Load())
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("backoff did not abort promptly on client cancel: %v", elapsed)
	}
}
