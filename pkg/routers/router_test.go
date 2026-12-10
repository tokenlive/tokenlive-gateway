package routers

import (
	"context"
	"testing"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/policy"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// ===== 辅助构造 =====

func newEndpoint(id string, provider, model string, caps []core.RequestType, meta map[string]string) *core.Endpoint {
	return &core.Endpoint{
		ID:           id,
		Provider:     provider,
		Model:        model,
		RequestTypes: caps,
		Metadata:     meta,
	}
}

func newGctx(rt core.RequestType) *core.GatewayContext {
	return &core.GatewayContext{
		RequestType: rt,
		Ctx:         context.Background(),
	}
}

// newGctxWithCBPolicy 返回带 SERVICE+INSTANCE 熔断策略的 gctx。
// 无策略时 CircuitBreakerRouter 会复位旧熔断状态并全量放行,
// 因此验证过滤路径的测试必须显式携带策略。
func newGctxWithCBPolicy(rt core.RequestType) *core.GatewayContext {
	gctx := newGctx(rt)
	gctx.Policy = &policy.Policy{
		CircuitBreakPolicies: []*policy.CircuitBreakPolicy{
			{
				ID:         "cb-test-service",
				Name:       "test service breaker",
				Level:      "SERVICE",
				ErrorCodes: []string{"500"},
			},
			{
				ID:         "cb-test-instance",
				Name:       "test instance breaker",
				Level:      "INSTANCE",
				ErrorCodes: []string{"500"},
			},
		},
	}
	return gctx
}

func mustNewLogger(t *testing.T) *zap.Logger {
	t.Helper()
	logger, err := zap.NewDevelopment()
	require.NoError(t, err)
	return logger
}

// ===== CapabilityRouter 测试 =====

func TestCapabilityRouter_Name(t *testing.T) {
	r := &CapabilityRouter{}
	assert.Equal(t, "capability", r.Name())
}

func TestCapabilityRouter_FiltersUnsupportedEndpoints(t *testing.T) {
	r := &CapabilityRouter{}
	gctx := newGctx(core.RequestTypeChatCompletion)

	ep1 := newEndpoint("ep1", "openai", "gpt-4", []core.RequestType{core.RequestTypeChatCompletion}, nil)
	ep2 := newEndpoint("ep2", "openai", "text-embedding-3", []core.RequestType{core.RequestTypeEmbedding}, nil)
	ep3 := newEndpoint("ep3", "anthropic", "claude-3", []core.RequestType{core.RequestTypeChatCompletion, core.RequestTypeEmbedding}, nil)

	result := r.Route(gctx, []*core.Endpoint{ep1, ep2, ep3})

	assert.Len(t, result, 2)
	assert.Equal(t, "ep1", result[0].ID)
	assert.Equal(t, "ep3", result[1].ID)
}

func TestCapabilityRouter_EmptyResultWhenNoneSupport(t *testing.T) {
	r := &CapabilityRouter{}
	gctx := newGctx(core.RequestTypeImageGeneration)

	ep1 := newEndpoint("ep1", "openai", "gpt-4", []core.RequestType{core.RequestTypeChatCompletion}, nil)
	ep2 := newEndpoint("ep2", "openai", "text-embedding-3", []core.RequestType{core.RequestTypeEmbedding}, nil)

	result := r.Route(gctx, []*core.Endpoint{ep1, ep2})

	assert.Empty(t, result)
}

func TestCapabilityRouter_EmptyInput(t *testing.T) {
	r := &CapabilityRouter{}
	gctx := newGctx(core.RequestTypeChatCompletion)

	result := r.Route(gctx, []*core.Endpoint{})

	assert.Empty(t, result)
}

func TestCapabilityRouter_AllPass(t *testing.T) {
	r := &CapabilityRouter{}
	gctx := newGctx(core.RequestTypeChatCompletion)

	ep1 := newEndpoint("ep1", "openai", "gpt-4", []core.RequestType{core.RequestTypeChatCompletion}, nil)
	ep2 := newEndpoint("ep2", "anthropic", "claude-3", []core.RequestType{core.RequestTypeChatCompletion}, nil)

	result := r.Route(gctx, []*core.Endpoint{ep1, ep2})

	assert.Len(t, result, 2)
}

func TestCapabilityRouter_ImplicitMessagesSupport(t *testing.T) {
	r := &CapabilityRouter{}
	gctx := newGctx(core.RequestTypeMessages)

	// ep1 只有 chat_completion 能力，但因为支持隐式推导，所以它应该支持 messages。
	ep1 := newEndpoint("ep1", "openai", "gpt-4", []core.RequestType{core.RequestTypeChatCompletion}, nil)
	// ep2 只有 embedding 能力，它不支持 messages。
	ep2 := newEndpoint("ep2", "openai", "text-embedding-3", []core.RequestType{core.RequestTypeEmbedding}, nil)
	// ep3 显式支持 messages。
	ep3 := newEndpoint("ep3", "anthropic", "claude-3", []core.RequestType{core.RequestTypeMessages}, nil)

	result := r.Route(gctx, []*core.Endpoint{ep1, ep2, ep3})

	assert.Len(t, result, 2)
	assert.Equal(t, "ep1", result[0].ID)
	assert.Equal(t, "ep3", result[1].ID)
}

func TestCapabilityRouter_ImplicitResponsesSupport(t *testing.T) {
	r := &CapabilityRouter{}
	gctx := newGctx(core.RequestTypeResponses)

	// ep1 只有 chat_completion 能力，但因为支持隐式推导，所以它应该支持 responses。
	ep1 := newEndpoint("ep1", "openai", "gpt-4", []core.RequestType{core.RequestTypeChatCompletion}, nil)
	// ep2 只有 embedding 能力，它不支持 responses。
	ep2 := newEndpoint("ep2", "openai", "text-embedding-3", []core.RequestType{core.RequestTypeEmbedding}, nil)
	// ep3 显式支持 responses。
	ep3 := newEndpoint("ep3", "openai", "gpt-4-responses", []core.RequestType{core.RequestTypeResponses}, nil)

	result := r.Route(gctx, []*core.Endpoint{ep1, ep2, ep3})

	assert.Len(t, result, 2)
	assert.Equal(t, "ep1", result[0].ID)
	assert.Equal(t, "ep3", result[1].ID)
}

// ===== TagRouter 测试 =====

// ===== CircuitBreakerRouter 测试 =====

func TestCircuitBreakerRouter_Name(t *testing.T) {
	logger := mustNewLogger(t)
	cbm := core.NewCircuitBreakerManager()
	r := NewCircuitBreakerRouter(cbm, false, logger)
	assert.Equal(t, "circuit_breaker", r.Name())
}

func TestCircuitBreakerRouter_AllPassWhenClosed(t *testing.T) {
	logger := mustNewLogger(t)
	cbm := core.NewCircuitBreakerManager()
	r := NewCircuitBreakerRouter(cbm, false, logger)
	gctx := newGctx(core.RequestTypeChatCompletion)

	ep1 := newEndpoint("ep1", "openai", "gpt-4", nil, nil)
	ep2 := newEndpoint("ep2", "anthropic", "claude-3", nil, nil)

	result := r.Route(gctx, []*core.Endpoint{ep1, ep2})

	assert.Len(t, result, 2)
}

func TestCircuitBreakerRouter_FiltersOpenServiceCircuit(t *testing.T) {
	logger := mustNewLogger(t)
	cbm := core.NewCircuitBreakerManager()
	r := NewCircuitBreakerRouter(cbm, false, logger)
	gctx := newGctxWithCBPolicy(core.RequestTypeChatCompletion)

	// 使 openai:gpt-4 的服务级熔断器跳闸
	for i := 0; i < 6; i++ {
		cbm.RecordRaw("openai:gpt-4", false, 0, 0, 0, 0)
	}

	ep1 := newEndpoint("ep1", "openai", "gpt-4", nil, nil)
	ep2 := newEndpoint("ep2", "anthropic", "claude-3", nil, nil)

	result := r.Route(gctx, []*core.Endpoint{ep1, ep2})

	assert.Len(t, result, 1)
	assert.Equal(t, "ep2", result[0].ID)
}

func TestCircuitBreakerRouter_FiltersOpenInstanceCircuit(t *testing.T) {
	logger := mustNewLogger(t)
	cbm := core.NewCircuitBreakerManager()
	r := NewCircuitBreakerRouter(cbm, false, logger)
	gctx := newGctxWithCBPolicy(core.RequestTypeChatCompletion)

	// 使 ep1 的实例级熔断器跳闸
	for i := 0; i < 6; i++ {
		cbm.RecordRaw("ep1", false, 0, 0, 0, 0)
	}

	ep1 := newEndpoint("ep1", "openai", "gpt-4", nil, nil)
	ep2 := newEndpoint("ep2", "openai", "gpt-4", nil, nil) // 同 provider:model，但不同实例

	result := r.Route(gctx, []*core.Endpoint{ep1, ep2})

	assert.Len(t, result, 1)
	assert.Equal(t, "ep2", result[0].ID)
}

func TestCircuitBreakerRouter_FiltersBothLevels(t *testing.T) {
	logger := mustNewLogger(t)
	cbm := core.NewCircuitBreakerManager()
	r := NewCircuitBreakerRouter(cbm, false, logger)
	gctx := newGctxWithCBPolicy(core.RequestTypeChatCompletion)

	// 服务级跳闸
	for i := 0; i < 6; i++ {
		cbm.RecordRaw("openai:gpt-4", false, 0, 0, 0, 0)
	}
	// 实例级跳闸（另一个 provider）
	for i := 0; i < 6; i++ {
		cbm.RecordRaw("ep3", false, 0, 0, 0, 0)
	}

	ep1 := newEndpoint("ep1", "openai", "gpt-4", nil, nil)       // 服务级开
	ep2 := newEndpoint("ep2", "anthropic", "claude-3", nil, nil) // 正常
	ep3 := newEndpoint("ep3", "anthropic", "claude-3", nil, nil) // 实例级开

	result := r.Route(gctx, []*core.Endpoint{ep1, ep2, ep3})

	assert.Len(t, result, 1)
	assert.Equal(t, "ep2", result[0].ID)
}

func TestCircuitBreakerRouter_EmptyResultWhenAllOpen(t *testing.T) {
	logger := mustNewLogger(t)
	cbm := core.NewCircuitBreakerManager()
	r := NewCircuitBreakerRouter(cbm, false, logger)
	gctx := newGctxWithCBPolicy(core.RequestTypeChatCompletion)

	// 所有 endpoint 的服务级熔断跳闸
	for i := 0; i < 6; i++ {
		cbm.RecordRaw("openai:gpt-4", false, 0, 0, 0, 0)
		cbm.RecordRaw("anthropic:claude-3", false, 0, 0, 0, 0)
	}

	ep1 := newEndpoint("ep1", "openai", "gpt-4", nil, nil)
	ep2 := newEndpoint("ep2", "anthropic", "claude-3", nil, nil)

	result := r.Route(gctx, []*core.Endpoint{ep1, ep2})

	assert.Empty(t, result)
}

func TestCircuitBreakerRouter_HalfOpenPasses(t *testing.T) {
	logger := mustNewLogger(t)
	cbm := core.NewCircuitBreakerManager()
	r := NewCircuitBreakerRouter(cbm, false, logger)
	gctx := newGctx(core.RequestTypeChatCompletion)

	// 先跳闸
	for i := 0; i < 6; i++ {
		cbm.RecordRaw("openai:gpt-4", false, 0, 0, 0, 0)
	}

	// 确认是 Open 状态
	state := cbm.GetState("openai:gpt-4")
	assert.Equal(t, core.CircuitOpen, state)

	// 手动重置到 HalfOpen（或者直接重置为 Closed 即可，MemoryStateStore 无需额外测试）
	cbm.Reset("openai:gpt-4")

	ep1 := newEndpoint("ep1", "openai", "gpt-4", nil, nil)
	result := r.Route(gctx, []*core.Endpoint{ep1})

	assert.Len(t, result, 1)
}

func TestCircuitBreakerRouter_EmptyInput(t *testing.T) {
	logger := mustNewLogger(t)
	cbm := core.NewCircuitBreakerManager()
	r := NewCircuitBreakerRouter(cbm, false, logger)
	gctx := newGctx(core.RequestTypeChatCompletion)

	result := r.Route(gctx, []*core.Endpoint{})

	assert.Empty(t, result)
}

// ===== Router 接口一致性测试 =====

func TestRouterInterfaceCompliance(t *testing.T) {
	logger := mustNewLogger(t)
	cbm := core.NewCircuitBreakerManager()

	var _ core.Router = (*CapabilityRouter)(nil)
	var _ core.Router = (*TagRouter)(nil)
	var _ core.Router = (*CircuitBreakerRouter)(nil)
	var _ core.Router = (*PriorityRouter)(nil)

	// 验证 Name() 返回值
	var routers = []core.Router{
		&CapabilityRouter{},
		NewTagRouter(logger),
		NewCircuitBreakerRouter(cbm, false, logger),
		NewPriorityRouter(logger),
	}
	names := make([]string, len(routers))
	for i, r := range routers {
		names[i] = r.Name()
	}
	assert.Contains(t, names, "capability")
	assert.Contains(t, names, "tag")
	assert.Contains(t, names, "circuit_breaker")
	assert.Contains(t, names, "priority")
}

// ===== PriorityRouter 测试 =====

func TestPriorityRouter_Name(t *testing.T) {
	logger := mustNewLogger(t)
	r := NewPriorityRouter(logger)
	assert.Equal(t, "priority", r.Name())
}

func TestPriorityRouter_SelectsMinimumPriority(t *testing.T) {
	logger := mustNewLogger(t)
	r := NewPriorityRouter(logger)
	gctx := newGctx(core.RequestTypeChatCompletion)

	ep1 := newEndpoint("ep1", "openai", "gpt-4", nil, nil)
	ep1.Priority = 2 // 优先级低
	ep2 := newEndpoint("ep2", "openai", "gpt-4", nil, nil)
	ep2.Priority = 1 // 优先级最高 (主)
	ep3 := newEndpoint("ep3", "openai", "gpt-4", nil, nil)
	ep3.Priority = 1 // 优先级最高 (同为主)
	ep4 := newEndpoint("ep4", "openai", "gpt-4", nil, nil)
	ep4.Priority = 3 // 优先级更低

	result := r.Route(gctx, []*core.Endpoint{ep1, ep2, ep3, ep4})

	assert.Len(t, result, 2)
	assert.Equal(t, "ep2", result[0].ID)
	assert.Equal(t, "ep3", result[1].ID)
}

func TestPriorityRouter_EmptyInput(t *testing.T) {
	logger := mustNewLogger(t)
	r := NewPriorityRouter(logger)
	gctx := newGctx(core.RequestTypeChatCompletion)

	result := r.Route(gctx, []*core.Endpoint{})

	assert.Empty(t, result)
}

// ===== TestCircuitBreakerRouter_HalfOpenPermits =====

func TestCircuitBreakerRouter_HalfOpenPermits_DisabledActive(t *testing.T) {
	logger := mustNewLogger(t)
	cbm := core.NewCircuitBreakerManager()

	// 1. 创建处于 HalfOpen 的端点路由（通过主动探测关闭）
	r := NewCircuitBreakerRouter(cbm, false, logger)
	gctx := newGctx(core.RequestTypeChatCompletion)
	gctx.Policy = &policy.Policy{
		CircuitBreakPolicies: []*policy.CircuitBreakPolicy{
			{
				SlidingWindowSize:           5,
				MinCallsThreshold:           2,
				AllowedCallsInHalfOpenState: 1,
				WaitDurationInOpenState:     10,
			},
		},
	}

	ep := newEndpoint("ep-ho-test", "openai", "gpt-4", nil, nil)

	// 强设为 Open 熔断 (设置等待时间为 10ms，便于在测试中流转)
	cbm.RecordRaw(ep.ID, false, 5, 2, 1, 10*time.Millisecond)
	cbm.RecordRaw(ep.ID, false, 5, 2, 1, 10*time.Millisecond)
	assert.Equal(t, core.CircuitOpen, cbm.GetState(ep.ID))

	// 等待 15ms 冷却到期（以便 stateVal 将其变更为 Half-Open）
	time.Sleep(15 * time.Millisecond)

	// 2. 模拟多个请求流经 Router
	// 第一次调用：由于许可限制为 1，且当前 activeCalls 为 0，应当成功放行
	res1 := r.Route(gctx, []*core.Endpoint{ep})
	assert.Len(t, res1, 1)

	// 模拟负载均衡选中并决定调用，抢占半开许可
	ok := cbm.AcquireHalfOpenPermit(ep.ID, false)
	assert.True(t, ok)

	// 第二次调用：并发请求，由于 activeCalls 已经被抢占，第 2 次应当被拦截排除
	res2 := r.Route(gctx, []*core.Endpoint{ep})
	assert.Empty(t, res2)

	// 3. 探路结束，返回成功，自动清理 activeCalls 计数并变更为 Closed
	cbm.RecordSuccess(gctx, ep)

	// 恢复 Closed 状态，后续调用均正常放行
	assert.Equal(t, core.CircuitClosed, cbm.GetState(ep.ID))
	res3 := r.Route(gctx, []*core.Endpoint{ep})
	assert.Len(t, res3, 1)
}

func TestCircuitBreakerRouter_HalfOpenPermits_EnabledActive(t *testing.T) {
	logger := mustNewLogger(t)
	cbm := core.NewCircuitBreakerManager()

	// 1. 创建处于 HalfOpen 的端点路由，且开启了主动健康探测 (enableActive = true)
	r := NewCircuitBreakerRouter(cbm, true, logger)
	gctx := newGctxWithCBPolicy(core.RequestTypeChatCompletion)

	ep := newEndpoint("ep-ho-test2", "openai", "gpt-4", nil, nil)

	// 强设为 Open 熔断
	cbm.RecordRaw(ep.ID, false, 5, 2, 1, 10*time.Millisecond)
	cbm.RecordRaw(ep.ID, false, 5, 2, 1, 10*time.Millisecond)

	// 等待 15ms 冷却到期
	time.Sleep(15 * time.Millisecond)

	// 2. 真实请求流经 Router。由于开启了主动探测，并发探路许可数为 0
	// 即使到了冷却期，因为有主动探测协程负责，任何线上真实用户的请求也必须全部拦截
	res := r.Route(gctx, []*core.Endpoint{ep})
	assert.Empty(t, res, "expected active health checking to fully isolate half-open endpoint from real traffic")
}

func TestCircuitBreakerRouter_OutlierMaxPercentLimit(t *testing.T) {
	logger := mustNewLogger(t)
	cbm := core.NewCircuitBreakerManager()
	r := NewCircuitBreakerRouter(cbm, false, logger)
	gctx := newGctx(core.RequestTypeChatCompletion)
	gctx.Policy = &policy.Policy{
		CircuitBreakPolicies: []*policy.CircuitBreakPolicy{
			{
				Level:                   "INSTANCE",
				SlidingWindowSize:       10,
				MinCallsThreshold:       1,
				OutlierMaxPercent:       20, // 限制最大熔断 20%
				WaitDurationInOpenState: 10,
			},
		},
	}

	ep1 := newEndpoint("ep1", "openai", "gpt-4", nil, nil)
	ep2 := newEndpoint("ep2", "openai", "gpt-4", nil, nil)
	ep3 := newEndpoint("ep3", "openai", "gpt-4", nil, nil)
	ep4 := newEndpoint("ep4", "openai", "gpt-4", nil, nil)
	ep5 := newEndpoint("ep5", "openai", "gpt-4", nil, nil)
	endpoints := []*core.Endpoint{ep1, ep2, ep3, ep4, ep5}

	// 记录 ep1 和 ep2 熔断
	cbm.RecordRaw("ep1", false, 10, 1, 1, 30*time.Second)
	cbm.RecordRaw("ep2", false, 10, 1, 1, 30*time.Second)

	assert.Equal(t, core.CircuitOpen, cbm.GetState("ep1"))
	assert.Equal(t, core.CircuitOpen, cbm.GetState("ep2"))

	result := r.Route(gctx, endpoints)

	// 5 个端点，20% 熔断比例，最大允许熔断数 = floor(5 * 20/100) = 1。
	// 虽然 ep1 和 ep2 都是 Open 状态，但因为排序限制，只有 ep1（字典序较小）被熔断，ep2 被放通。
	// 结果应该为 ep2, ep3, ep4, ep5 (共 4 个)
	assert.Len(t, result, 4)
	assert.Equal(t, "ep2", result[0].ID)
	assert.Equal(t, "ep3", result[1].ID)
	assert.Equal(t, "ep4", result[2].ID)
	assert.Equal(t, "ep5", result[3].ID)
}

func TestCircuitBreakerRouter_OutlierMaxPercentLimit_TimeOrdered(t *testing.T) {
	logger := mustNewLogger(t)
	cbm := core.NewCircuitBreakerManager()
	r := NewCircuitBreakerRouter(cbm, false, logger)
	gctx := newGctx(core.RequestTypeChatCompletion)
	gctx.Policy = &policy.Policy{
		CircuitBreakPolicies: []*policy.CircuitBreakPolicy{
			{
				Level:                   "INSTANCE",
				SlidingWindowSize:       10,
				MinCallsThreshold:       1,
				OutlierMaxPercent:       20, // 限制最大熔断 20%
				WaitDurationInOpenState: 10,
			},
		},
	}

	ep1 := newEndpoint("ep1", "openai", "gpt-4", nil, nil)
	ep2 := newEndpoint("ep2", "openai", "gpt-4", nil, nil)
	ep3 := newEndpoint("ep3", "openai", "gpt-4", nil, nil)
	ep4 := newEndpoint("ep4", "openai", "gpt-4", nil, nil)
	ep5 := newEndpoint("ep5", "openai", "gpt-4", nil, nil)
	endpoints := []*core.Endpoint{ep1, ep2, ep3, ep4, ep5}

	// ep2 先熔断
	cbm.RecordRaw("ep2", false, 10, 1, 1, 30*time.Second)
	// 睡眠以制造时间差
	time.Sleep(10 * time.Millisecond)
	// ep1 后熔断
	cbm.RecordRaw("ep1", false, 10, 1, 1, 30*time.Second)

	assert.Equal(t, core.CircuitOpen, cbm.GetState("ep1"))
	assert.Equal(t, core.CircuitOpen, cbm.GetState("ep2"))

	result := r.Route(gctx, endpoints)

	// 5 个端点，20% 熔断比例，最大允许熔断数 = 1。
	// 按时间排序：ep2 先熔断，应被排在前面，保持熔断状态。
	// ep1 后熔断，应被放通。
	// 结果集应为：ep1, ep3, ep4, ep5 (共 4 个)
	assert.Len(t, result, 4)
	assert.Equal(t, "ep1", result[0].ID)
	assert.Equal(t, "ep3", result[1].ID)
	assert.Equal(t, "ep4", result[2].ID)
	assert.Equal(t, "ep5", result[3].ID)
}

func TestCircuitBreakerRouter_PinnedEndpointBypassesOutlierMaxPercent(t *testing.T) {
	logger := mustNewLogger(t)
	cbm := core.NewCircuitBreakerManager()
	r := NewCircuitBreakerRouter(cbm, false, logger)
	ep1 := newEndpoint("ep1", "gemini", "gemini-2.5-flash", nil, nil)

	cbm.RecordRaw("ep1", false, 10, 1, 1, 30*time.Second)
	require.Equal(t, core.CircuitOpen, cbm.GetState("ep1"))

	pol := &policy.Policy{
		CircuitBreakPolicies: []*policy.CircuitBreakPolicy{
			{
				Level:                   "INSTANCE",
				SlidingWindowSize:       10,
				MinCallsThreshold:       1,
				OutlierMaxPercent:       50,
				WaitDurationInOpenState: 30000,
			},
		},
	}

	t.Run("PinEndpointRequired=true blocks OPEN single endpoint even with OutlierMaxPercent=50", func(t *testing.T) {
		gctx := newGctx(core.RequestTypeGeminiInteractions)
		gctx.Policy = pol
		gctx.PinEndpointRequired = true

		result := r.Route(gctx, []*core.Endpoint{ep1})
		assert.Empty(t, result)
	})

	t.Run("PinEndpointRequired=false retains OutlierMaxPercent release behavior", func(t *testing.T) {
		gctx := newGctx(core.RequestTypeGeminiInteractions)
		gctx.Policy = pol
		gctx.PinEndpointRequired = false

		result := r.Route(gctx, []*core.Endpoint{ep1})
		require.Len(t, result, 1)
		assert.Equal(t, "ep1", result[0].ID)
	})
}

// ===== PinnedEndpointRouter 测试 =====

func TestPinnedEndpointRouter(t *testing.T) {
	r := NewPinnedEndpointRouter()
	assert.Equal(t, "pinned_endpoint", r.Name())
	var _ core.Router = r

	assert.Equal(t, "", core.HashUpstreamKey(""))
	assert.Len(t, core.HashUpstreamKey("key-a"), 64)

	t.Run("PinEndpointRequired=false passes all endpoints unchanged", func(t *testing.T) {
		gctx := newGctx(core.RequestTypeGeminiInteractions)
		gctx.PinEndpointRequired = false
		gctx.PinnedEndpointID = "ep-2"

		ep1 := newEndpoint("ep-1", "gemini", "gemini-2.5-flash", nil, nil)
		ep2 := newEndpoint("ep-2", "gemini", "gemini-2.5-flash", nil, nil)

		got := r.Route(gctx, []*core.Endpoint{ep1, ep2})
		require.Len(t, got, 2)
		assert.Equal(t, "ep-1", got[0].ID)
		assert.Equal(t, "ep-2", got[1].ID)
	})

	t.Run("PinEndpointRequired=true with PinnedEndpointID retains only matching endpoint", func(t *testing.T) {
		ep1 := newEndpoint("ep-1", "gemini", "gemini-2.5-flash", nil, nil)
		ep2 := newEndpoint("ep-2", "gemini", "gemini-2.5-flash", nil, nil)
		ep3 := newEndpoint("ep-3", "gemini", "gemini-2.5-flash", nil, nil)

		gctx := newGctx(core.RequestTypeGeminiInteractions)
		gctx.PinEndpointRequired = true
		gctx.PinnedEndpointID = "ep-2"

		got := r.Route(gctx, []*core.Endpoint{ep1, ep2, ep3})
		require.Len(t, got, 1)
		assert.Equal(t, "ep-2", got[0].ID)

		gctxMissing := newGctx(core.RequestTypeGeminiInteractions)
		gctxMissing.PinEndpointRequired = true
		gctxMissing.PinnedEndpointID = "ep-2"

		gotMissing := r.Route(gctxMissing, []*core.Endpoint{ep1, ep3})
		assert.Empty(t, gotMissing)
	})

	t.Run("PinEndpointRequired=true with PinnedProviderCode and PinnedUpstreamKeyHash filters cross-model", func(t *testing.T) {
		epMatchProviderCode := &core.Endpoint{
			ID:           "ep-1",
			Provider:     "other-name",
			ProviderCode: "gemini-main",
			APIKey:       "key-a",
		}
		epFallbackProvider := &core.Endpoint{
			ID:           "ep-2",
			Provider:     "gemini-main",
			ProviderCode: "",
			APIKey:       "key-a",
		}
		epWrongKey := &core.Endpoint{
			ID:           "ep-3",
			Provider:     "gemini-main",
			ProviderCode: "gemini-main",
			APIKey:       "key-b",
		}
		epDifferentProviderCode := &core.Endpoint{
			ID:           "ep-4",
			Provider:     "gemini-main",
			ProviderCode: "gemini-alt",
			APIKey:       "key-a",
		}
		epDifferentProvider := &core.Endpoint{
			ID:       "ep-5",
			Provider: "gemini-other",
			APIKey:   "key-a",
		}

		gctx := newGctx(core.RequestTypeGeminiInteractions)
		gctx.PinEndpointRequired = true
		gctx.PinnedProviderCode = "gemini-main"
		gctx.PinnedUpstreamKeyHash = core.HashUpstreamKey("key-a")

		got := r.Route(gctx, []*core.Endpoint{
			epMatchProviderCode,
			epFallbackProvider,
			epWrongKey,
			epDifferentProviderCode,
			epDifferentProvider,
		})
		require.Len(t, got, 2)
		assert.Equal(t, "ep-1", got[0].ID)
		assert.Equal(t, "ep-2", got[1].ID)
	})

	t.Run("PinEndpointRequired=true with PinnedEndpointID and PinnedUpstreamKeyHash disambiguates shared EndpointID", func(t *testing.T) {
		epKeyA := &core.Endpoint{
			ID:           "ep-shared",
			Provider:     "google",
			ProviderCode: "google",
			APIKey:       "key-a",
		}
		epKeyB := &core.Endpoint{
			ID:           "ep-shared",
			Provider:     "google",
			ProviderCode: "google",
			APIKey:       "key-b",
		}

		gctxA := newGctx(core.RequestTypeGeminiInteractions)
		gctxA.PinEndpointRequired = true
		gctxA.PinnedEndpointID = "ep-shared"
		gctxA.PinnedUpstreamKeyHash = core.HashUpstreamKey("key-a")

		gotA := r.Route(gctxA, []*core.Endpoint{epKeyA, epKeyB})
		require.Len(t, gotA, 1)
		assert.Equal(t, "key-a", gotA[0].APIKey)

		gctxB := newGctx(core.RequestTypeGeminiInteractions)
		gctxB.PinEndpointRequired = true
		gctxB.PinnedEndpointID = "ep-shared"
		gctxB.PinnedUpstreamKeyHash = core.HashUpstreamKey("key-b")

		gotB := r.Route(gctxB, []*core.Endpoint{epKeyA, epKeyB})
		require.Len(t, gotB, 1)
		assert.Equal(t, "key-b", gotB[0].APIKey)

		gctxMissing := newGctx(core.RequestTypeGeminiInteractions)
		gctxMissing.PinEndpointRequired = true
		gctxMissing.PinnedEndpointID = "ep-shared"
		gctxMissing.PinnedUpstreamKeyHash = core.HashUpstreamKey("key-missing")

		gotMissing := r.Route(gctxMissing, []*core.Endpoint{epKeyA, epKeyB})
		assert.Empty(t, gotMissing)

		// Empty PinnedUpstreamKeyHash remains backward-compatible.
		gctxCompat := newGctx(core.RequestTypeGeminiInteractions)
		gctxCompat.PinEndpointRequired = true
		gctxCompat.PinnedEndpointID = "ep-shared"

		gotCompat := r.Route(gctxCompat, []*core.Endpoint{epKeyA, epKeyB})
		require.Len(t, gotCompat, 2)
	})

	t.Run("PinEndpointRequired=true with empty pin identifiers fails closed", func(t *testing.T) {
		ep1 := newEndpoint("ep-1", "gemini", "gemini-2.5-flash", nil, nil)
		gctx := newGctx(core.RequestTypeGeminiInteractions)
		gctx.PinEndpointRequired = true

		got := r.Route(gctx, []*core.Endpoint{ep1})
		assert.Empty(t, got)
	})
}
