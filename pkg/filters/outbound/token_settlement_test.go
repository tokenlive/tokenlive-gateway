package outbound

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/filters/inbound"
	"github.com/tokenlive/tokenlive-gateway/pkg/policy"
	"github.com/tokenlive/tokenlive-gateway/pkg/store"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type mockSettlementInteractionEntry struct {
	binding   core.InteractionBinding
	expiresAt time.Time
}

type mockSettlementStore struct {
	core.StateStore

	mu           sync.Mutex
	incrCalls    map[string]int64
	refundCalls  map[string]int64
	interactions map[string]mockSettlementInteractionEntry
}

func (m *mockSettlementStore) RateLimitIncr(ctx context.Context, key string, tokens int64, window time.Duration) (int64, error) {
	if m.incrCalls == nil {
		m.incrCalls = make(map[string]int64)
	}
	m.incrCalls[key] += tokens
	return 10000, nil
}

func (m *mockSettlementStore) RateLimitRefund(ctx context.Context, key string, tokens int64) error {
	if m.refundCalls == nil {
		m.refundCalls = make(map[string]int64)
	}
	m.refundCalls[key] += tokens
	return nil
}

func (m *mockSettlementStore) RateLimitAdjust(ctx context.Context, key string, tokens int64, rate int64, capacity int64, window time.Duration, now time.Time) (int64, error) {
	return m.StateStore.RateLimitAdjust(ctx, key, tokens, rate, capacity, window, now)
}

func (m *mockSettlementStore) GetEMA(ctx context.Context, key string) (float64, error) {
	return 0.0001, nil
}

func (m *mockSettlementStore) UpdateEMA(ctx context.Context, key string, actual int64, alpha float64) (float64, error) {
	return 0, nil
}

func (m *mockSettlementStore) SaveInteractionBinding(ctx context.Context, binding *core.InteractionBinding, ttl time.Duration) error {
	if binding == nil || binding.InteractionID == "" {
		return errors.New("interaction binding and interaction_id are required")
	}
	if ttl <= 0 {
		ttl = 7 * 24 * time.Hour
	}
	now := time.Now()
	stored := *binding
	if stored.CreatedAt.IsZero() {
		stored.CreatedAt = now.UTC()
	} else {
		stored.CreatedAt = stored.CreatedAt.UTC()
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.interactions == nil {
		m.interactions = make(map[string]mockSettlementInteractionEntry)
	}
	m.interactions[stored.InteractionID] = mockSettlementInteractionEntry{
		binding:   stored,
		expiresAt: now.Add(ttl),
	}
	return nil
}

func (m *mockSettlementStore) GetInteractionBinding(ctx context.Context, interactionID string) (*core.InteractionBinding, error) {
	if interactionID == "" {
		return nil, nil
	}
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.interactions[interactionID]
	if !ok {
		return nil, nil
	}
	if !entry.expiresAt.IsZero() && !now.Before(entry.expiresAt) {
		delete(m.interactions, interactionID)
		return nil, nil
	}
	copied := entry.binding
	return &copied, nil
}

func (m *mockSettlementStore) DeleteInteractionBinding(ctx context.Context, interactionID string) error {
	if interactionID == "" {
		return nil
	}
	m.mu.Lock()
	delete(m.interactions, interactionID)
	m.mu.Unlock()
	return nil
}

func (m *mockSettlementStore) ClaimInteractionUsageSettlement(ctx context.Context, interactionID string, ttl time.Duration) (bool, error) {
	if interactionID == "" {
		return false, errors.New("interaction_id is required")
	}
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.interactions[interactionID]
	if !ok {
		return false, nil
	}
	if !entry.expiresAt.IsZero() && !now.Before(entry.expiresAt) {
		delete(m.interactions, interactionID)
		return false, nil
	}
	if entry.binding.UsageSettled {
		return false, nil
	}
	entry.binding.UsageSettled = true
	if entry.expiresAt.IsZero() && ttl > 0 {
		entry.expiresAt = now.Add(ttl)
	}
	m.interactions[interactionID] = entry
	return true, nil
}

func TestTokenSettlementFilter_OnResponse(t *testing.T) {
	p := &policy.Policy{
		LimitPolicies: []*policy.LimitPolicy{
			{
				Name: "policy-token-ratio",
				Type: "token",
				Estimator: &policy.EstimatorConfig{
					Type:  "length_ratio",
					Ratio: 0.5,
				},
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 1000, TimeWindowInMs: 60000},
				},
			},
		},
	}

	t.Run("Actual less than estimated (Refund)", func(t *testing.T) {
		mock := &mockSettlementStore{}
		f := NewTokenSettlementFilter(mock, nil, nil)

		body := []byte("12345678901234567890") // length = 20. ratio = 0.5. estimated = 10.
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(body)))
		gctx := &core.GatewayContext{
			Ctx:          context.Background(),
			Request:      req,
			UserID:       "user-123",
			Model:        "gpt-4",
			RawBody:      body,
			Policy:       p,
			InputTokens:  3, // actual total = 3 + 4 = 7
			OutputTokens: 4,
		}

		// Actual = 7, Estimated = 10, diff = 7 - 10 = -3. We expect a Refund of 3 tokens.
		err := f.OnResponse(gctx)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		expectedKey := "user-123:gpt-4:policy-token-ratio:1m0s"
		refunded := mock.refundCalls[expectedKey]
		if refunded != 3 {
			t.Errorf("expected 3 refunded tokens, got %d", refunded)
		}
	})

	t.Run("Actual greater than estimated (Incr)", func(t *testing.T) {
		mock := &mockSettlementStore{}
		f := NewTokenSettlementFilter(mock, nil, nil)

		body := []byte("12345678901234567890") // length = 20. ratio = 0.5. estimated = 10.
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(body)))
		gctx := &core.GatewayContext{
			Ctx:          context.Background(),
			Request:      req,
			UserID:       "user-123",
			Model:        "gpt-4",
			RawBody:      body,
			Policy:       p,
			InputTokens:  10, // actual total = 10 + 5 = 15
			OutputTokens: 5,
		}

		// Actual = 15, Estimated = 10, diff = 15 - 10 = 5. We expect an Incr of 5 tokens.
		err := f.OnResponse(gctx)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		expectedKey := "user-123:gpt-4:policy-token-ratio:1m0s"
		incred := mock.incrCalls[expectedKey]
		if incred != 5 {
			t.Errorf("expected 5 incread tokens, got %d", incred)
		}
	})
}

func TestTokenSettlementFilter_CompletionEstimation(t *testing.T) {
	p := &policy.Policy{
		LimitPolicies: []*policy.LimitPolicy{
			{
				Name: "policy-token-ratio",
				Type: "token",
				Estimator: &policy.EstimatorConfig{
					Type:  "length_ratio",
					Ratio: 0.5,
				},
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 1000, TimeWindowInMs: 60000},
				},
			},
		},
	}

	t.Run("Stream Interrupted (No usage) - Fallback to Estimation", func(t *testing.T) {
		mock := &mockSettlementStore{}
		f := NewTokenSettlementFilter(mock, nil, nil)

		body := []byte("12345678901234567890") // length = 20. ratio = 0.5. estimated = 10.
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(body)))
		gctx := &core.GatewayContext{
			Ctx:              context.Background(),
			Request:          req,
			UserID:           "user-123",
			Model:            "gpt-4",
			RawBody:          body,
			Policy:           p,
			IsStream:         true,
			InputTokens:      10,
			OutputTokens:     0,  // 没有返回官方 completion tokens
			TransmittedChars: 10, // 但发送了 10 个字符
		}

		// 我们预期 gctx.OutputTokens 会被估算为：TransmittedChars * 0.5 (对应 LimitPolicies 里的 Estimator.Ratio)
		// 也就是说 CompletionTokens = 10 * 0.5 = 5.
		// 最终结算：Actual = PromptTokens(10) + CompletionTokens(5) = 15.
		// Estimated = 10. diff = 15 - 10 = 5. We expect an Incr of 5 tokens.
		err := f.OnResponse(gctx)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		if gctx.OutputTokens != 5 {
			t.Errorf("expected estimated completion tokens to be 5, got %d", gctx.OutputTokens)
		}
		if gctx.Tags["completion_token_estimated"] != "true" {
			t.Errorf("expected tag completion_token_estimated=true, got %s", gctx.Tags["completion_token_estimated"])
		}

		expectedKey := "user-123:gpt-4:policy-token-ratio:1m0s"
		incred := mock.incrCalls[expectedKey]
		if incred != 5 {
			t.Errorf("expected 5 incread tokens, got %d", incred)
		}
	})
}

func TestTokenSettlementFilter_OnResponse_WithCachedTokens(t *testing.T) {
	p := &policy.Policy{
		Billing: &policy.BillingPolicy{
			InputPrice:         2.0, // 元/百万 Tokens
			OutputPrice:        4.0,
			CachedPrice:        0.2, // 90% off
			CacheCreationPrice: 2.5,
		},
		LimitPolicies: []*policy.LimitPolicy{
			{
				Name: "policy-cost-limit",
				Type: "cost",
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 1000, TimeWindowInMs: 60000},
				},
			},
		},
	}

	mock := &mockSettlementStore{}
	f := NewTokenSettlementFilter(mock, nil, nil)

	// PromptTokens = 100, CompletionTokens = 50.
	// CachedTokens = 80, CacheCreationTokens = 10.
	// Non-cached prompt tokens = 100 - 80 - 10 = 10.
	// gctx.Cost = (10 * 2.0 + 80 * 0.2 + 10 * 2.5 + 50 * 4.0) / 1_000_000
	//           = (20 + 16 + 25 + 200) / 1_000_000
	//           = 261 / 1_000_000 = 0.000261
	gctx := &core.GatewayContext{
		Ctx:                 context.Background(),
		Request:             httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
		UserID:              "user-caching",
		Model:               "gpt-4",
		Policy:              p,
		InputTokens:         100,
		OutputTokens:        50,
		CachedTokens:        80,
		CacheCreationTokens: 10,
	}

	err := f.OnResponse(gctx)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	// expectedCost = 0.000261 元
	if !almostEqual(gctx.Cost, 0.000261) {
		t.Errorf("expected gctx.Cost to be 0.000261, got %f", gctx.Cost)
	}

	// 小 token 量下 actualCost(厘) = int64(261/1000) = 0, estimatedCost = 0, diff = 0
	// 因此不触发滑动窗口扣减（这是正确的行为，小量请求不产生厘级费用）
	expectedKey := "user-caching:gpt-4:policy-cost-limit:1m0s"
	incred := mock.incrCalls[expectedKey]
	if incred != 0 {
		t.Errorf("expected 0 incred cost (diff rounds to 0 for small token counts), got %d", incred)
	}
}

func TestTokenSettlementFilter_OnResponse_WithExcessiveCachedTokens(t *testing.T) {
	p := &policy.Policy{
		Billing: &policy.BillingPolicy{
			InputPrice:         2.0, // 元/百万 Tokens
			OutputPrice:        4.0,
			CachedPrice:        0.2,
			CacheCreationPrice: 2.5,
		},
		LimitPolicies: []*policy.LimitPolicy{
			{
				Name: "policy-cost-limit",
				Type: "cost",
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 1000, TimeWindowInMs: 60000},
				},
			},
		},
	}

	mock := &mockSettlementStore{}
	f := NewTokenSettlementFilter(mock, nil, nil)

	// 异常输入：CachedTokens (200) + CacheCreationTokens (50) > InputTokens (100)
	// 新实现不再回写 gctx 状态，而是做防御性 clamp 后计算费用：
	//   cached 钳到 100，cacheCreation 钳到 0，nonCachedPrompt = 100 - 100 - 0 = 0
	//   Cost = (0*2.0 + 100*0.2 + 0*2.5 + 50*4.0) / 1_000_000
	gctx := &core.GatewayContext{
		Ctx:                 context.Background(),
		Request:             httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
		UserID:              "user-caching-excessive",
		Model:               "gpt-4",
		Policy:              p,
		InputTokens:         100,
		OutputTokens:        50,
		CachedTokens:        200,
		CacheCreationTokens: 50,
	}

	err := f.OnResponse(gctx)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	// gctx 状态应保持原值不被污染（clamp 只作用于费用计算）
	if gctx.CachedTokens != 200 {
		t.Errorf("gctx.CachedTokens should be preserved at 200, got %d", gctx.CachedTokens)
	}
	if gctx.CacheCreationTokens != 50 {
		t.Errorf("gctx.CacheCreationTokens should be preserved at 50, got %d", gctx.CacheCreationTokens)
	}

	// Cost 应基于 clamp 后的值：cached=100, cacheCreation=0
	expectedCost := (0.0*2.0 + 100.0*0.2 + 0.0*2.5 + 50.0*4.0) / 1_000_000.0
	if !almostEqual(gctx.Cost, expectedCost) {
		t.Errorf("expected Cost %v, got %v", expectedCost, gctx.Cost)
	}
}

// TestTokenSettlementFilter_AnthropicCacheBilling_Regression 防止缺陷1回归。
// 修复前：Anthropic 的 InputTokens 仅存「未命中缓存」部分，但结算公式按 OpenAI 语义
// 做 nonCached = InputTokens - Cached - CacheCreation，导致负数或被错误截断。
// 修复后：提取阶段已将 InputTokens 归一化为「总输入」，故此处模拟归一化后的 gctx，
// 验证四段计费正确且不为负。
//
//	input_tokens(未命中)=500, cache_read=1000, cache_creation=200
//	提取后 InputTokens = 500 + 1000 + 200 = 1700 (总输入)
//	nonCached = 1700 - 1000 - 200 = 500
//	Cost = (500*2.0 + 1000*0.2 + 200*2.5 + 100*4.0) / 1_000_000
func TestTokenSettlementFilter_AnthropicCacheBilling_Regression(t *testing.T) {
	p := &policy.Policy{
		Billing: &policy.BillingPolicy{
			InputPrice:         2.0,
			OutputPrice:        4.0,
			CachedPrice:        0.2,
			CacheCreationPrice: 2.5,
		},
	}
	gctx := &core.GatewayContext{
		Ctx:                 context.Background(),
		Request:             httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
		Model:               "claude-3-5-sonnet",
		Policy:              p,
		InputTokens:         1700, // 总输入（提取阶段已归一化）
		OutputTokens:        100,
		CachedTokens:        1000,
		CacheCreationTokens: 200,
	}

	f := NewTokenSettlementFilter(&mockSettlementStore{}, nil, nil)
	if err := f.OnResponse(gctx); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if gctx.Cost < 0 {
		t.Fatalf("Cost must not be negative, got %v", gctx.Cost)
	}
	// nonCached=500, cached=1000, cacheCreation=200, output=100
	expectedCost := (500.0*2.0 + 1000.0*0.2 + 200.0*2.5 + 100.0*4.0) / 1_000_000.0
	if !almostEqual(gctx.Cost, expectedCost) {
		t.Errorf("expected Cost %v, got %v", expectedCost, gctx.Cost)
	}
}

// mockCreditsDeductor 记录最后一次扣减的 credits，用于断言 Credits 扣减行为
type mockCreditsDeductor struct {
	deducted int64
	calls    int
	ctxErr   error
}

func (m *mockCreditsDeductor) DeductCredits(ctx context.Context, apiKey string, credits int64) (int64, error) {
	m.deducted += credits
	m.calls++
	m.ctxErr = ctx.Err()
	return 10000000 - credits, nil
}

func TestTokenSettlementFilter_ClientDisconnectStillSettlesKnownUsage(t *testing.T) {
	deductor := &mockCreditsDeductor{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	gctx := &core.GatewayContext{
		Ctx:          ctx,
		UserID:       "user-canceled",
		APIKey:       "key-canceled",
		Model:        "gpt-5.6-sol",
		Err:          fmt.Errorf("%w: context canceled", core.ErrClientDisconnected),
		InputTokens:  1000,
		OutputTokens: 100,
		Policy: &policy.Policy{
			Billing: &policy.BillingPolicy{
				InputPrice:  2,
				OutputPrice: 4,
			},
		},
	}
	f := NewTokenSettlementFilter(&mockSettlementStore{}, deductor, nil)

	if err := f.OnResponse(gctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if deductor.calls != 1 {
		t.Fatalf("expected known usage to be deducted once, got %d", deductor.calls)
	}
	if deductor.ctxErr != nil {
		t.Fatalf("expected settlement context to survive client cancellation, got %v", deductor.ctxErr)
	}
	if gctx.Cost == 0 {
		t.Fatal("expected known usage cost to be retained")
	}
}

// TestTokenSettlementFilter_CreditsBilling_Regression 验证积分扣减行为
// 积分以微元为单位原子扣减（1 元 = 1,000,000 微元）
func TestTokenSettlementFilter_CreditsBilling_Regression(t *testing.T) {
	p := &policy.Policy{
		Billing: &policy.BillingPolicy{
			InputPrice:         2.0,
			OutputPrice:        4.0,
			CachedPrice:        0.2,
			CacheCreationPrice: 2.5,
		},
	}

	// 用户A：全部未命中缓存
	// 费用计算：(1000 * 2.0 + 100 * 4.0) / 1_000_000 = 0.0024 元
	// Credits 扣减 = 2400 微元
	qdA := &mockCreditsDeductor{}
	fA := NewTokenSettlementFilter(&mockSettlementStore{}, qdA, nil)
	gctxA := &core.GatewayContext{
		Ctx:          context.Background(),
		Request:      httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
		UserID:       "user-a",
		APIKey:       "key-a",
		Model:        "gpt-4",
		Policy:       p,
		InputTokens:  1000,
		OutputTokens: 100,
	}
	if err := fA.OnResponse(gctxA); err != nil {
		t.Fatalf("user A: expected no error, got %v", err)
	}

	// 用户B：输入全部命中缓存
	// 费用计算：(0 * 2.0 + 1000 * 0.2 + 100 * 4.0) / 1_000_000 = 0.0006 元
	// Credits 扣减 = 600 微元
	qdB := &mockCreditsDeductor{}
	fB := NewTokenSettlementFilter(&mockSettlementStore{}, qdB, nil)
	gctxB := &core.GatewayContext{
		Ctx:          context.Background(),
		Request:      httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
		UserID:       "user-b",
		APIKey:       "key-b",
		Model:        "gpt-4",
		Policy:       p,
		InputTokens:  1000,
		OutputTokens: 100,
		CachedTokens: 1000,
	}
	if err := fB.OnResponse(gctxB); err != nil {
		t.Fatalf("user B: expected no error, got %v", err)
	}

	// 用户B（重度缓存）扣减的积分应明显少于用户A
	if qdB.deducted >= qdA.deducted {
		t.Errorf("cache-heavy user should deduct fewer credits: A=%d, B=%d", qdA.deducted, qdB.deducted)
	}

	if qdA.deducted != 2400 {
		t.Errorf("user A expected 2400 micro-credits, got %d", qdA.deducted)
	}

	if qdB.deducted != 600 {
		t.Errorf("user B expected 600 micro-credits, got %d", qdB.deducted)
	}
}

// TestTokenSettlementFilter_StreamInterrupt_InputBackfill_Regression 防止缺陷3回归。
// 修复前：流式异常中断时 usage 缺失，仅估算 OutputTokens，InputTokens 留为 0，
// 导致 computeActualCost 漏算全部输入费用（网关收入损失）。
// 修复后：当 InputTokens==0 且 RawBody 可用时，用 EstimateInputTokens 补齐输入并打标。
func TestTokenSettlementFilter_StreamInterrupt_InputBackfill_Regression(t *testing.T) {
	p := &policy.Policy{
		Billing: &policy.BillingPolicy{
			InputPrice:  2.0,
			OutputPrice: 4.0,
		},
		LimitPolicies: []*policy.LimitPolicy{
			{
				Name:      "policy-token-ratio",
				Type:      "token",
				Estimator: &policy.EstimatorConfig{Type: "length_ratio", Ratio: 0.5},
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 1000, TimeWindowInMs: 60000},
				},
			},
		},
	}

	mock := &mockSettlementStore{}
	f := NewTokenSettlementFilter(mock, nil, nil)

	// 输入体长度 20，ratio 0.5 → 估算输入 10 token；不提供任何 usage
	body := []byte("12345678901234567890")
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(body)))
	gctx := &core.GatewayContext{
		Ctx:              context.Background(),
		Request:          req,
		UserID:           "user-stream",
		Model:            "gpt-4",
		RawBody:          body,
		Policy:           p,
		IsStream:         true,
		InputTokens:      0, // usage 缺失
		OutputTokens:     0,
		TransmittedChars: 10, // 已发送 10 字符
	}

	if err := f.OnResponse(gctx); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	// 输出应被估算为 10 * 0.5 = 5
	if gctx.OutputTokens != 5 {
		t.Errorf("expected estimated output tokens 5, got %d", gctx.OutputTokens)
	}
	// 输入应被补齐：EstimateInputTokens 用同策略 ratio=0.5 → 20 * 0.5 = 10
	if gctx.InputTokens != 10 {
		t.Errorf("expected backfilled input tokens 10, got %d", gctx.InputTokens)
	}
	if gctx.Tags["input_token_estimated"] != "true" {
		t.Errorf("expected tag input_token_estimated=true, got %v", gctx.Tags["input_token_estimated"])
	}

	// Cost 应包含输入与输出两部分，不再是「仅输出」
	expectedCost := (10.0*2.0 + 5.0*4.0) / 1_000_000.0
	if !almostEqual(gctx.Cost, expectedCost) {
		t.Errorf("expected Cost %v, got %v", expectedCost, gctx.Cost)
	}
}

// TestTokenSettlementFilter_CostEstimate_CacheAlignment_Regression 防止缺陷2回归。
// 修复前：成本限流预估只用 inputPrice/outputPrice，忽略已知缓存 token，
// 导致缓存命中场景预估系统性偏高、diff 长期为负、频繁退还。
// 修复后：预估复用已知的 cached/cacheCreation 值并按各自单价计费，与实际口径对齐。
func TestTokenSettlementFilter_CostEstimate_CacheAlignment_Regression(t *testing.T) {
	p := &policy.Policy{
		Billing: &policy.BillingPolicy{
			InputPrice:         2.0,
			OutputPrice:        4.0,
			CachedPrice:        0.2,
			CacheCreationPrice: 2.5,
		},
		LimitPolicies: []*policy.LimitPolicy{
			{
				Name:      "policy-cost",
				Type:      "cost",
				Estimator: &policy.EstimatorConfig{Type: "length_ratio", Ratio: 0.5},
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 1_000_000, TimeWindowInMs: 60000},
				},
			},
		},
	}

	mock := &mockSettlementStore{}
	f := NewTokenSettlementFilter(mock, nil, nil)

	// 构造：总输入 1000（其中 cached=1000 已知），输出 100。
	// InputTokens 在 OnResponse 进入时已由提取层归一化为总输入。
	// 为让「预估总输入」与「实际总输入」一致，使 RawBody 的估算值恰好等于 1000：
	//   EstimateInputTokens 用 ratio=0.5 → len(RawBody)*0.5，故 RawBody 长度需为 2000。
	body := make([]byte, 2000)
	for i := range body {
		body[i] = 'a'
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(body)))
	gctx := &core.GatewayContext{
		Ctx:          context.Background(),
		Request:      req,
		Tenant:       "tenant-x",
		Model:        "gpt-4",
		RawBody:      body,
		Policy:       p,
		InputTokens:  1000,
		OutputTokens: 100,
		CachedTokens: 1000,
	}

	if err := f.OnResponse(gctx); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	// 预估口径与实际口径对齐：缓存部分(1000) 按 cachedPrice(0.2) 计费而非 inputPrice(2.0)。
	//   actualCost(厘)  = (0*2.0 + 1000*0.2 + 0*2.5 + 100*4.0)/1000 = 600/1000 = 0.6 → int64=0
	//   estimatedCost(厘)= (0*2.0 + 1000*0.2 + 100*4.0)/1000        = 600/1000 = 0.6 → int64=0
	//   diff = 0，不应触发 Incr/Refund。
	// （输出 EMA 在 mockSettlementStore 中返回 0.0001≈0，故预估输出≈0；但因数值过小整除为 0。）
	for k, v := range mock.incrCalls {
		t.Errorf("expected no incr when estimate aligns with actual, key=%s incr=%d", k, v)
	}
	for k, v := range mock.refundCalls {
		t.Errorf("expected no refund when estimate aligns with actual, key=%s refund=%d", k, v)
	}
}

func almostEqual(a, b float64) bool {
	diff := a - b
	if diff < 0 {
		diff = -diff
	}
	return diff < 1e-9
}

func TestTokenSettlementFilter_OnResponse_PriceInheritanceAndOverride(t *testing.T) {
	mock := &mockSettlementStore{}
	f := NewTokenSettlementFilter(mock, nil, nil)

	t.Run("Inherit from model level billing policy", func(t *testing.T) {
		p := &policy.Policy{
			Billing: &policy.BillingPolicy{
				InputPrice:         5.0, // 元/百万 Tokens
				OutputPrice:        8.0,
				CachedPrice:        1.0,
				CacheCreationPrice: 6.0,
			},
		}
		gctx := &core.GatewayContext{
			Ctx:                 context.Background(),
			Request:             httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
			UserID:              "user-1",
			Model:               "gpt-4",
			Policy:              p,
			InputTokens:         100,
			OutputTokens:        50,
			CachedTokens:        20,
			CacheCreationTokens: 10,
		}
		// cost = (nonCachedPromptTokens * inputPrice + cachedTokens * cachedPrice + cacheCreationTokens * cacheCreationPrice + outputTokens * outputPrice) / 1_000_000.0
		// nonCachedPromptTokens = 100 - 20 - 10 = 70.
		// cost = (70 * 5.0 + 20 * 1.0 + 10 * 6.0 + 50 * 8.0) / 1_000_000.0
		//      = (350 + 20 + 60 + 400) / 1_000_000.0
		//      = 830 / 1_000_000.0 = 0.00083
		err := f.OnResponse(gctx)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if !almostEqual(gctx.Cost, 0.00083) {
			t.Errorf("expected cost to be 0.00083, got %f", gctx.Cost)
		}
	})

	t.Run("Override by Endpoint level configuration (Full)", func(t *testing.T) {
		p := &policy.Policy{
			Billing: &policy.BillingPolicy{
				InputPrice:         5.0, // 元/百万 Tokens
				OutputPrice:        8.0,
				CachedPrice:        1.0,
				CacheCreationPrice: 6.0,
			},
		}
		inputVal := 10.0
		outputVal := 20.0
		cachedVal := 3.0
		creationVal := 15.0

		endpoint := &core.Endpoint{
			InputPrice:         &inputVal,
			OutputPrice:        &outputVal,
			CachedPrice:        &cachedVal,
			CacheCreationPrice: &creationVal,
		}

		gctx := &core.GatewayContext{
			Ctx:                 context.Background(),
			Request:             httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
			UserID:              "user-2",
			Model:               "gpt-4",
			Policy:              p,
			SelectedEndpoint:    endpoint,
			InputTokens:         100,
			OutputTokens:        50,
			CachedTokens:        20,
			CacheCreationTokens: 10,
		}
		// cost = (70 * 10.0 + 20 * 3.0 + 10 * 15.0 + 50 * 20.0) / 1_000_000.0
		//      = (700 + 60 + 150 + 1000) / 1_000_000.0 = 1910 / 1_000_000.0 = 0.00191
		err := f.OnResponse(gctx)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if !almostEqual(gctx.Cost, 0.00191) {
			t.Errorf("expected cost to be 0.00191, got %f", gctx.Cost)
		}
	})

	t.Run("Override by Endpoint level configuration (Partial/Inheritance)", func(t *testing.T) {
		p := &policy.Policy{
			Billing: &policy.BillingPolicy{
				InputPrice:         5.0, // 元/百万 Tokens
				OutputPrice:        8.0,
				CachedPrice:        1.0,
				CacheCreationPrice: 6.0,
			},
		}
		inputVal := 10.0
		outputVal := 20.0

		endpoint := &core.Endpoint{
			InputPrice:         &inputVal,
			OutputPrice:        &outputVal,
			CachedPrice:        nil,
			CacheCreationPrice: nil,
		}

		gctx := &core.GatewayContext{
			Ctx:                 context.Background(),
			Request:             httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
			UserID:              "user-3",
			Model:               "gpt-4",
			Policy:              p,
			SelectedEndpoint:    endpoint,
			InputTokens:         100,
			OutputTokens:        50,
			CachedTokens:        20,
			CacheCreationTokens: 10,
		}
		err := f.OnResponse(gctx)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if !almostEqual(gctx.Cost, 0.00178) {
			t.Errorf("expected cost to be 0.00178, got %f", gctx.Cost)
		}
	})

	t.Run("Fallback to default 2.0 when policy and endpoint are nil", func(t *testing.T) {
		gctx := &core.GatewayContext{
			Ctx:                 context.Background(),
			Request:             httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
			UserID:              "user-4",
			Model:               "gpt-4",
			InputTokens:         100,
			OutputTokens:        50,
			CachedTokens:        20,
			CacheCreationTokens: 10,
		}
		err := f.OnResponse(gctx)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if !almostEqual(gctx.Cost, 0.0003) {
			t.Errorf("expected cost to be 0.0003, got %f", gctx.Cost)
		}
	})
}

type spyInteractionStore struct {
	core.StateStore

	mu          sync.Mutex
	incrCalls   int
	refundCalls int
	adjustCalls int
	takeCalls   int
	claimCalls  int
	getCalls    int
	emaUpdates  int
	claimErr    error
	getErr      error
	emaCh       chan string
}

func newSpyInteractionStore() *spyInteractionStore {
	return &spyInteractionStore{
		StateStore: store.NewMemoryStateStore(),
		emaCh:      make(chan string, 16),
	}
}

func (s *spyInteractionStore) RateLimitIncr(ctx context.Context, key string, tokens int64, window time.Duration) (int64, error) {
	s.mu.Lock()
	s.incrCalls++
	s.mu.Unlock()
	return s.StateStore.RateLimitIncr(ctx, key, tokens, window)
}

func (s *spyInteractionStore) RateLimitRefund(ctx context.Context, key string, tokens int64) error {
	s.mu.Lock()
	s.refundCalls++
	s.mu.Unlock()
	return s.StateStore.RateLimitRefund(ctx, key, tokens)
}

func (s *spyInteractionStore) RateLimitTake(ctx context.Context, key string, tokens int64, rate int64, capacity int64, window time.Duration, now time.Time) (bool, int64, error) {
	s.mu.Lock()
	s.takeCalls++
	s.mu.Unlock()
	return s.StateStore.RateLimitTake(ctx, key, tokens, rate, capacity, window, now)
}

func (s *spyInteractionStore) RateLimitAdjust(ctx context.Context, key string, tokens int64, rate int64, capacity int64, window time.Duration, now time.Time) (int64, error) {
	s.mu.Lock()
	s.adjustCalls++
	s.mu.Unlock()
	return s.StateStore.RateLimitAdjust(ctx, key, tokens, rate, capacity, window, now)
}

func (s *spyInteractionStore) UpdateEMA(ctx context.Context, key string, actual int64, alpha float64) (float64, error) {
	s.mu.Lock()
	s.emaUpdates++
	s.mu.Unlock()
	val, err := s.StateStore.UpdateEMA(ctx, key, actual, alpha)
	if s.emaCh != nil {
		select {
		case s.emaCh <- key:
		default:
		}
	}
	return val, err
}

func (s *spyInteractionStore) ClaimInteractionUsageSettlement(ctx context.Context, interactionID string, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	s.claimCalls++
	err := s.claimErr
	s.mu.Unlock()
	if err != nil {
		return false, err
	}
	return s.StateStore.ClaimInteractionUsageSettlement(ctx, interactionID, ttl)
}

func (s *spyInteractionStore) GetInteractionBinding(ctx context.Context, interactionID string) (*core.InteractionBinding, error) {
	s.mu.Lock()
	s.getCalls++
	err := s.getErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return s.StateStore.GetInteractionBinding(ctx, interactionID)
}

func (s *spyInteractionStore) counts() (incr, refund, adjust, claim, ema int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.incrCalls, s.refundCalls, s.adjustCalls, s.claimCalls, s.emaUpdates
}

type threadSafeCreditsDeductor struct {
	mu       sync.Mutex
	calls    int
	deducted int64
}

func (d *threadSafeCreditsDeductor) DeductCredits(_ context.Context, _ string, credits int64) (int64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls++
	d.deducted += credits
	return 10_000_000 - d.deducted, nil
}

func makeInteractionsSettlementPolicy(burstRatio *float64) *policy.Policy {
	return &policy.Policy{
		Billing: &policy.BillingPolicy{
			InputPrice:  2000.0,
			OutputPrice: 4000.0,
			CachedPrice: 200.0,
		},
		LimitPolicies: []*policy.LimitPolicy{
			{
				ID:   "lp-req",
				Name: "lp-req",
				Type: "request",
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 100, TimeWindowInMs: 60000},
				},
			},
			{
				ID:        "lp-tok",
				Name:      "lp-tok",
				Type:      "token",
				Estimator: &policy.EstimatorConfig{Type: "length_ratio", Ratio: 0.5},
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 10000, TimeWindowInMs: 60000},
				},
			},
			{
				ID:        "lp-cost",
				Name:      "lp-cost",
				Type:      "cost",
				Estimator: &policy.EstimatorConfig{Type: "length_ratio", Ratio: 0.5},
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 10000, TimeWindowInMs: 60000},
				},
			},
			{
				ID:        "lp-tok-burst",
				Name:      "lp-tok-burst",
				Type:      "token",
				Estimator: &policy.EstimatorConfig{Type: "length_ratio", Ratio: 0.5},
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 10000, TimeWindowInMs: 60000, BurstRatio: burstRatio},
				},
			},
			{
				ID:        "lp-cost-burst",
				Name:      "lp-cost-burst",
				Type:      "cost",
				Estimator: &policy.EstimatorConfig{Type: "length_ratio", Ratio: 0.5},
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 10000, TimeWindowInMs: 60000, BurstRatio: burstRatio},
				},
			},
		},
	}
}

func TestTokenSettlement_InteractionsDeleteZeroCost(t *testing.T) {
	ss := newSpyInteractionStore()
	defer ss.Close()
	credits := &threadSafeCreditsDeductor{}
	f := NewTokenSettlementFilter(ss, credits, zap.NewNop())

	burst := 1.5
	gctx := &core.GatewayContext{
		Ctx:                 context.Background(),
		RequestType:         core.RequestTypeGeminiInteractions,
		InteractionOp:       core.InteractionOpDelete,
		InteractionID:       "int_del_1",
		UserID:              "u-del",
		APIKey:              "ak-del-12345678",
		Model:               "gemini-2.5-flash",
		Policy:              makeInteractionsSettlementPolicy(&burst),
		InputTokens:         50,
		OutputTokens:        20,
		CachedTokens:        10,
		CacheCreationTokens: 5,
		Cost:                1.23,
	}

	if err := f.OnResponse(gctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if gctx.InputTokens != 0 || gctx.OutputTokens != 0 || gctx.CachedTokens != 0 || gctx.CacheCreationTokens != 0 || gctx.Cost != 0 {
		t.Fatalf("expected all tokens & cost zeroed on delete, got usage=%+v cost=%v", gctx.Usage(), gctx.Cost)
	}
	if credits.calls != 0 || credits.deducted != 0 {
		t.Fatalf("expected 0 DeductCredits calls, got calls=%d deducted=%d", credits.calls, credits.deducted)
	}
	incr, refund, adjust, claim, ema := ss.counts()
	if incr != 0 || refund != 0 || adjust != 0 || claim != 0 || ema != 0 {
		t.Fatalf("expected zero limit/claim/ema calls on delete, got incr=%d refund=%d adjust=%d claim=%d ema=%d", incr, refund, adjust, claim, ema)
	}
}

func TestTokenSettlement_InteractionsBackgroundInProgressRefundsPrecharge(t *testing.T) {
	runSubcase := func(t *testing.T, name string, trackReservations bool, tags map[string]string, usageObserved bool, cachedTokens int) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			ss := newSpyInteractionStore()
			defer ss.Close()
			credits := &threadSafeCreditsDeductor{}
			burst := 1.0
			p := makeInteractionsSettlementPolicy(&burst)

			body := []byte(strings.Repeat("a", 198)) // 198 * 0.5 = 99 estimated input tokens
			gctx := &core.GatewayContext{
				Ctx:                    context.Background(),
				RequestType:            core.RequestTypeGeminiInteractions,
				InteractionOp:          core.InteractionOpCreate,
				InteractionID:          "int_bg_1",
				InteractionBackground:  true,
				TrackLimitReservations: trackReservations,
				UserID:                 "u-bg",
				APIKey:                 "ak-bg-12345678",
				Model:                  "gemini-2.5-flash",
				RawBody:                body,
				Policy:                 p,
				Tags:                   tags,
			}

			// Simulate inbound RateLimitFilter pre-charge (sets InputTokens=99).
			if err := inbound.NewRateLimitFilter(ss).OnRequest(gctx); err != nil {
				t.Fatalf("inbound RateLimitFilter failed: %v", err)
			}
			if gctx.InputTokens != 99 {
				t.Fatalf("expected inbound pre-estimated InputTokens=99, got %d", gctx.InputTokens)
			}
			gctx.UsageObserved = usageObserved
			gctx.CachedTokens = cachedTokens

			if err := ss.SaveInteractionBinding(context.Background(), &core.InteractionBinding{
				InteractionID: "int_bg_1",
				Model:         "gemini-2.5-flash",
				UserID:        "u-bg",
				Background:    true,
				UsageSettled:  false,
			}, time.Minute); err != nil {
				t.Fatalf("SaveInteractionBinding failed: %v", err)
			}

			f := NewTokenSettlementFilter(ss, credits, zap.NewNop())
			if err := f.OnResponse(gctx); err != nil {
				t.Fatalf("OnResponse failed: %v", err)
			}

			if gctx.InputTokens != 0 || gctx.OutputTokens != 0 || gctx.CachedTokens != 0 || gctx.CacheCreationTokens != 0 || gctx.Cost != 0 {
				t.Fatalf("expected zeroed tokens/cost, got usage=%+v cost=%v", gctx.Usage(), gctx.Cost)
			}
			if credits.calls != 0 {
				t.Fatalf("expected 0 DeductCredits calls, got %d", credits.calls)
			}
			_, _, _, claim, ema := ss.counts()
			if claim != 0 {
				t.Fatalf("expected ClaimInteractionUsageSettlement not called for non-terminal background create, got %d", claim)
			}
			if ema != 0 {
				t.Fatalf("expected 0 EMA updates, got %d", ema)
			}
			binding, err := ss.GetInteractionBinding(context.Background(), "int_bg_1")
			if err != nil || binding == nil || binding.UsageSettled {
				t.Fatalf("expected UsageSettled to stay false, got binding=%+v err=%v", binding, err)
			}

			// Verify non-burst token & cost pre-charges were fully refunded to 0.
			tokConsumed, _ := ss.RateLimitIncr(context.Background(), "u-bg:gemini-2.5-flash:lp-tok:1m0s", 0, time.Minute)
			costConsumed, _ := ss.RateLimitIncr(context.Background(), "u-bg:gemini-2.5-flash:lp-cost:1m0s", 0, time.Minute)
			if tokConsumed != 0 || costConsumed != 0 {
				t.Fatalf("expected non-burst token & cost buckets refunded to 0, got tok=%d cost=%d", tokConsumed, costConsumed)
			}

			// Verify burst token & cost buckets were restored to full capacity (10000).
			_, tokRemaining, _ := ss.RateLimitTake(context.Background(), "u-bg:gemini-2.5-flash:lp-tok-burst:1m0s", 0, 10000, 10000, time.Minute, time.Now())
			_, costRemaining, _ := ss.RateLimitTake(context.Background(), "u-bg:gemini-2.5-flash:lp-cost-burst:1m0s", 0, 10000, 10000, time.Minute, time.Now())
			if tokRemaining != 10000 || costRemaining != 10000 {
				t.Fatalf("expected burst token & cost buckets refunded to 10000, got tok=%d cost=%d", tokRemaining, costRemaining)
			}

			if trackReservations {
				for i, r := range gctx.LimitReservations {
					if !r.Settled {
						t.Fatalf("expected reservation %d to be marked settled after refund", i)
					}
				}
			}
		})
	}

	for _, reserved := range []bool{false, true} {
		mode := "legacy"
		if reserved {
			mode = "reservations"
		}
		runSubcase(t, "SubcaseA_UsageObservedFalse/"+mode, reserved, nil, false, 0)
		runSubcase(t, "SubcaseB_ControllerRuling_InProgressZeroPlaceholder/"+mode, reserved, map[string]string{"interaction_status": "in_progress"}, true, 0)
		runSubcase(t, "SubcaseC_InProgressCachedTokensZeroOutput/"+mode, reserved, map[string]string{"interaction_status": "in_progress"}, true, 40)
		runSubcase(t, "SubcaseD_InProgressCaseInsensitiveCachedTokensZeroOutput/"+mode, reserved, map[string]string{"interaction_status": "IN_PROGRESS"}, true, 40)
	}
}

func TestTokenSettlement_InteractionsClaimOnceAndSubsequentGetZeroed(t *testing.T) {
	for _, reserved := range []bool{false, true} {
		mode := "legacy"
		if reserved {
			mode = "reservations"
		}
		t.Run(mode, func(t *testing.T) {
			ss := newSpyInteractionStore()
			defer ss.Close()
			credits := &threadSafeCreditsDeductor{}
			burst := 1.0
			p := makeInteractionsSettlementPolicy(&burst)

			if err := ss.SaveInteractionBinding(context.Background(), &core.InteractionBinding{
				InteractionID: "int_get_1",
				Model:         "gemini-2.5-flash",
				UserID:        "u-get",
				Background:    true,
				UsageSettled:  false,
			}, time.Minute); err != nil {
				t.Fatalf("SaveInteractionBinding failed: %v", err)
			}

			f := NewTokenSettlementFilter(ss, credits, zap.NewNop())

			// Pre-terminal poll (in_progress) must not claim settlement.
			pollGctx := &core.GatewayContext{
				Ctx:                    context.Background(),
				RequestType:            core.RequestTypeGeminiInteractions,
				InteractionOp:          core.InteractionOpGet,
				InteractionID:          "int_get_1",
				TrackLimitReservations: reserved,
				UserID:                 "u-get",
				APIKey:                 "ak-get-12345678",
				Model:                  "gemini-2.5-flash",
				Policy:                 p,
				Tags:                   map[string]string{"interaction_status": "in_progress"},
			}
			if err := f.OnResponse(pollGctx); err != nil {
				t.Fatalf("poll GET failed: %v", err)
			}
			if credits.calls != 0 {
				t.Fatalf("expected 0 credits on in_progress GET, got %d", credits.calls)
			}
			if b, _ := ss.GetInteractionBinding(context.Background(), "int_get_1"); b == nil || b.UsageSettled {
				t.Fatalf("expected UsageSettled still false after in_progress GET, got %+v", b)
			}

			// First terminal GET (Input=100, Output=50, Cached=20):
			// Cost = (80*2000 + 20*200 + 50*4000) / 1_000_000 = 364000 / 1_000_000 = 0.364 CNY (364000 micro-yuan, 364 li)
			firstGctx := &core.GatewayContext{
				Ctx:                    context.Background(),
				RequestType:            core.RequestTypeGeminiInteractions,
				InteractionOp:          core.InteractionOpGet,
				InteractionID:          "int_get_1",
				TrackLimitReservations: reserved,
				UserID:                 "u-get",
				APIKey:                 "ak-get-12345678",
				Model:                  "gemini-2.5-flash",
				Policy:                 p,
				UsageObserved:          true,
				InputTokens:            100,
				OutputTokens:           50,
				CachedTokens:           20,
				Tags:                   map[string]string{"interaction_status": "completed"},
			}
			if err := f.OnResponse(firstGctx); err != nil {
				t.Fatalf("first terminal GET failed: %v", err)
			}

			wantCost := (80.0*2000.0 + 20.0*200.0 + 50.0*4000.0) / 1_000_000.0
			if !almostEqual(firstGctx.Cost, wantCost) {
				t.Fatalf("first GET cost = %v, want %v", firstGctx.Cost, wantCost)
			}
			if credits.calls != 1 || credits.deducted != 364000 {
				t.Fatalf("expected 1 credit deduction of 364000, got calls=%d deducted=%d", credits.calls, credits.deducted)
			}
			if firstGctx.Tags["interaction_usage_already_settled"] != "" {
				t.Fatalf("first GET should not be tagged already settled")
			}

			// Verify exact post-charge limits (estimated=0 => actual=150 tokens, actualCost=364 li).
			tokConsumed, _ := ss.RateLimitIncr(context.Background(), "u-get:gemini-2.5-flash:lp-tok:1m0s", 0, time.Minute)
			costConsumed, _ := ss.RateLimitIncr(context.Background(), "u-get:gemini-2.5-flash:lp-cost:1m0s", 0, time.Minute)
			if tokConsumed != 150 || costConsumed != 364 {
				t.Fatalf("expected non-burst post-charge tok=150 cost=364, got tok=%d cost=%d", tokConsumed, costConsumed)
			}
			_, tokRemaining, _ := ss.RateLimitTake(context.Background(), "u-get:gemini-2.5-flash:lp-tok-burst:1m0s", 0, 10000, 10000, time.Minute, time.Now())
			_, costRemaining, _ := ss.RateLimitTake(context.Background(), "u-get:gemini-2.5-flash:lp-cost-burst:1m0s", 0, 10000, 10000, time.Minute, time.Now())
			if tokRemaining != 9850 || costRemaining != 9636 {
				t.Fatalf("expected burst post-charge remaining tok=9850 cost=9636, got tok=%d cost=%d", tokRemaining, costRemaining)
			}

			// Wait deterministically for the 2 async EMA updates from first terminal GET.
			for range 2 {
				select {
				case <-ss.emaCh:
				case <-time.After(time.Second):
					t.Fatal("timed out waiting for EMA updates from first GET")
				}
			}

			incrBefore, refundBefore, adjustBefore, claimBefore, emaBefore := ss.counts()
			if refundBefore != 0 {
				t.Fatalf("expected 0 refunds on first GET direct post-charge, got %d", refundBefore)
			}
			if emaBefore != 2 {
				t.Fatalf("expected 2 EMA updates from first GET, got %d", emaBefore)
			}

			// Second GET (Claim == false, InteractionUsageSettled == false AND == true).
			for _, flag := range []bool{false, true} {
				secondGctx := &core.GatewayContext{
					Ctx:                     context.Background(),
					RequestType:             core.RequestTypeGeminiInteractions,
					InteractionOp:           core.InteractionOpGet,
					InteractionID:           "int_get_1",
					InteractionUsageSettled: flag,
					TrackLimitReservations:  reserved,
					UserID:                  "u-get",
					APIKey:                  "ak-get-12345678",
					Model:                   "gemini-2.5-flash",
					Policy:                  p,
					UsageObserved:           true,
					InputTokens:             100,
					OutputTokens:            50,
					CachedTokens:            20,
					CacheCreationTokens:     10,
					Tags:                    map[string]string{"interaction_status": "completed"},
				}
				if err := f.OnResponse(secondGctx); err != nil {
					t.Fatalf("second GET (flag=%v) failed: %v", flag, err)
				}
				if secondGctx.InputTokens != 0 || secondGctx.OutputTokens != 0 || secondGctx.CachedTokens != 0 || secondGctx.CacheCreationTokens != 0 || secondGctx.Cost != 0 {
					t.Fatalf("second GET (flag=%v) must zero all tokens/cost, got usage=%+v cost=%v", flag, secondGctx.Usage(), secondGctx.Cost)
				}
				if secondGctx.Tags["interaction_usage_already_settled"] != "true" {
					t.Fatalf("second GET (flag=%v) missing interaction_usage_already_settled tag: %v", flag, secondGctx.Tags)
				}
				if credits.calls != 1 || credits.deducted != 364000 {
					t.Fatalf("second GET (flag=%v) must not deduct credits again", flag)
				}

				// Downstream MetricsFilter and AccessLogFilter must record 0 tokens and 0 cost.
				mf, reg := newTestMetricsFilter(t)
				if err := mf.OnResponse(secondGctx); err != nil {
					t.Fatalf("MetricsFilter failed: %v", err)
				}
				mfs, _ := reg.Gather()
				for _, fam := range mfs {
					if fam.GetName() == "gateway_tokens_total" || fam.GetName() == "gateway_cost_total" {
						t.Fatalf("expected no %s recorded on duplicate settled GET", fam.GetName())
					}
				}
				alf := NewAccessLogFilter(zap.NewNop(), nil, nil, nil, nil)
				item := alf.buildAccessLogItem(secondGctx)
				if item.InputTokens != 0 || item.OutputTokens != 0 || item.CachedTokens != 0 || item.CacheCreationTokens != 0 || item.Cost != 0 {
					t.Fatalf("expected zero-token/zero-cost AccessLogItem on duplicate GET, got %+v", item)
				}
			}

			incrAfter, refundAfter, adjustAfter, claimAfter, emaAfter := ss.counts()
			if incrAfter != incrBefore || refundAfter != refundBefore || adjustAfter != adjustBefore || emaAfter != emaBefore {
				t.Fatalf("expected no limit or EMA updates on duplicate GETs: before=(%d,%d,%d,%d) after=(%d,%d,%d,%d)",
					incrBefore, refundBefore, adjustBefore, emaBefore, incrAfter, refundAfter, adjustAfter, emaAfter)
			}
			// flag=true skips ClaimInteractionUsageSettlement; flag=false invokes Claim once and gets claimed=false.
			if claimAfter != claimBefore+1 {
				t.Fatalf("expected exactly +1 claim check for flag=false, before=%d after=%d", claimBefore, claimAfter)
			}
			// Also confirm no async EMA update arrives shortly after duplicate GETs.
			select {
			case key := <-ss.emaCh:
				t.Fatalf("unexpected EMA update %q after duplicate GETs", key)
			case <-time.After(20 * time.Millisecond):
			}
		})
	}

	t.Run("cancel_claims_once_and_subsequent_get_zeroed", func(t *testing.T) {
		ss := newSpyInteractionStore()
		defer ss.Close()
		credits := &threadSafeCreditsDeductor{}
		burst := 1.0
		p := makeInteractionsSettlementPolicy(&burst)
		if err := ss.SaveInteractionBinding(context.Background(), &core.InteractionBinding{
			InteractionID: "int_cancel_1",
			Model:         "gemini-2.5-flash",
			UserID:        "u-cancel",
			Background:    true,
			UsageSettled:  false,
		}, time.Minute); err != nil {
			t.Fatalf("SaveInteractionBinding failed: %v", err)
		}

		f := NewTokenSettlementFilter(ss, credits, zap.NewNop())
		cancelGctx := &core.GatewayContext{
			Ctx:           context.Background(),
			RequestType:   core.RequestTypeGeminiInteractions,
			InteractionOp: core.InteractionOpCancel,
			InteractionID: "int_cancel_1",
			UserID:        "u-cancel",
			APIKey:        "ak-cancel-123456",
			Model:         "gemini-2.5-flash",
			Policy:        p,
			UsageObserved: true,
			InputTokens:   80,
			OutputTokens:  20,
			Tags:          map[string]string{"interaction_status": "cancelled"},
		}
		if err := f.OnResponse(cancelGctx); err != nil {
			t.Fatalf("cancel OnResponse failed: %v", err)
		}
		// Cost = (80*2000 + 20*4000) / 1_000_000 = 0.24 (240000 micro-yuan, 240 li)
		if credits.calls != 1 || credits.deducted != 240000 {
			t.Fatalf("expected 1 credit deduction of 240000 on cancel, got calls=%d deducted=%d", credits.calls, credits.deducted)
		}
		tokConsumed, _ := ss.RateLimitIncr(context.Background(), "u-cancel:gemini-2.5-flash:lp-tok:1m0s", 0, time.Minute)
		costConsumed, _ := ss.RateLimitIncr(context.Background(), "u-cancel:gemini-2.5-flash:lp-cost:1m0s", 0, time.Minute)
		if tokConsumed != 100 || costConsumed != 240 {
			t.Fatalf("expected cancel direct post-charge tok=100 cost=240, got tok=%d cost=%d", tokConsumed, costConsumed)
		}

		getGctx := &core.GatewayContext{
			Ctx:           context.Background(),
			RequestType:   core.RequestTypeGeminiInteractions,
			InteractionOp: core.InteractionOpGet,
			InteractionID: "int_cancel_1",
			UserID:        "u-cancel",
			APIKey:        "ak-cancel-123456",
			Model:         "gemini-2.5-flash",
			Policy:        p,
			UsageObserved: true,
			InputTokens:   80,
			OutputTokens:  20,
			Tags:          map[string]string{"interaction_status": "cancelled"},
		}
		if err := f.OnResponse(getGctx); err != nil {
			t.Fatalf("subsequent GET failed: %v", err)
		}
		if getGctx.Cost != 0 || getGctx.InputTokens != 0 || getGctx.OutputTokens != 0 {
			t.Fatalf("expected subsequent GET zeroed after cancel settlement, got usage=%+v cost=%v", getGctx.Usage(), getGctx.Cost)
		}
		if getGctx.Tags["interaction_usage_already_settled"] != "true" {
			t.Fatalf("expected interaction_usage_already_settled tag after cancel")
		}
		if credits.calls != 1 {
			t.Fatalf("expected no second credit deduction, got %d", credits.calls)
		}
	})

	t.Run("get_claims_once_and_subsequent_cancel_zeroed", func(t *testing.T) {
		ss := newSpyInteractionStore()
		defer ss.Close()
		credits := &threadSafeCreditsDeductor{}
		p := makeInteractionsSettlementPolicy(nil)
		if err := ss.SaveInteractionBinding(context.Background(), &core.InteractionBinding{
			InteractionID: "int_get_then_cancel_1",
			Model:         "gemini-2.5-flash",
			UserID:        "u-get-cancel",
			Background:    true,
			UsageSettled:  false,
		}, time.Minute); err != nil {
			t.Fatalf("SaveInteractionBinding failed: %v", err)
		}

		f := NewTokenSettlementFilter(ss, credits, zap.NewNop())
		getGctx := &core.GatewayContext{
			Ctx:           context.Background(),
			RequestType:   core.RequestTypeGeminiInteractions,
			InteractionOp: core.InteractionOpGet,
			InteractionID: "int_get_then_cancel_1",
			UserID:        "u-get-cancel",
			APIKey:        "ak-gc-12345678",
			Model:         "gemini-2.5-flash",
			Policy:        p,
			UsageObserved: true,
			InputTokens:   100,
			OutputTokens:  50,
			Tags:          map[string]string{"interaction_status": "completed"},
		}
		if err := f.OnResponse(getGctx); err != nil {
			t.Fatalf("GET OnResponse failed: %v", err)
		}
		if credits.calls != 1 || credits.deducted != 400000 {
			t.Fatalf("expected 1 credit deduction of 400000 on GET, got calls=%d deducted=%d", credits.calls, credits.deducted)
		}
		for range 2 {
			select {
			case <-ss.emaCh:
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for EMA updates from GET")
			}
		}
		incrBefore, refundBefore, adjustBefore, _, emaBefore := ss.counts()

		cancelGctx := &core.GatewayContext{
			Ctx:                 context.Background(),
			RequestType:         core.RequestTypeGeminiInteractions,
			InteractionOp:       core.InteractionOpCancel,
			InteractionID:       "int_get_then_cancel_1",
			UserID:              "u-get-cancel",
			APIKey:              "ak-gc-12345678",
			Model:               "gemini-2.5-flash",
			Policy:              p,
			UsageObserved:       true,
			InputTokens:         100,
			OutputTokens:        50,
			CachedTokens:        20,
			CacheCreationTokens: 10,
			Tags:                map[string]string{"interaction_status": "cancelled"},
		}
		if err := f.OnResponse(cancelGctx); err != nil {
			t.Fatalf("subsequent cancel OnResponse failed: %v", err)
		}
		if cancelGctx.InputTokens != 0 || cancelGctx.OutputTokens != 0 || cancelGctx.CachedTokens != 0 || cancelGctx.CacheCreationTokens != 0 || cancelGctx.Cost != 0 {
			t.Fatalf("expected subsequent cancel zeroed, got usage=%+v cost=%v", cancelGctx.Usage(), cancelGctx.Cost)
		}
		if cancelGctx.Tags["interaction_usage_already_settled"] != "true" {
			t.Fatalf("expected interaction_usage_already_settled tag on subsequent cancel, got %v", cancelGctx.Tags)
		}
		if credits.calls != 1 {
			t.Fatalf("expected no second credit deduction on cancel, got %d", credits.calls)
		}
		incrAfter, refundAfter, adjustAfter, _, emaAfter := ss.counts()
		if incrAfter != incrBefore || refundAfter != refundBefore || adjustAfter != adjustBefore || emaAfter != emaBefore {
			t.Fatalf("expected no limit or EMA updates on subsequent cancel")
		}
	})

	t.Run("sync_create_claims_once_and_subsequent_get_zeroed", func(t *testing.T) {
		ss := newSpyInteractionStore()
		defer ss.Close()
		credits := &threadSafeCreditsDeductor{}
		p := makeInteractionsSettlementPolicy(nil)
		if err := ss.SaveInteractionBinding(context.Background(), &core.InteractionBinding{
			InteractionID: "int_sync_1",
			Model:         "gemini-2.5-flash",
			UserID:        "u-sync",
			Background:    false,
			UsageSettled:  false,
		}, time.Minute); err != nil {
			t.Fatalf("SaveInteractionBinding failed: %v", err)
		}

		body := []byte(strings.Repeat("a", 200)) // estimated input = 100
		createGctx := &core.GatewayContext{
			Ctx:           context.Background(),
			RequestType:   core.RequestTypeGeminiInteractions,
			InteractionOp: core.InteractionOpCreate,
			InteractionID: "int_sync_1",
			UserID:        "u-sync",
			APIKey:        "ak-sync-12345678",
			Model:         "gemini-2.5-flash",
			RawBody:       body,
			Policy:        p,
		}
		if err := inbound.NewRateLimitFilter(ss).OnRequest(createGctx); err != nil {
			t.Fatalf("inbound RateLimitFilter failed: %v", err)
		}
		createGctx.UsageObserved = true
		createGctx.InputTokens = 100
		createGctx.OutputTokens = 50
		createGctx.Tags = map[string]string{"interaction_status": "completed"}

		f := NewTokenSettlementFilter(ss, credits, zap.NewNop())
		if err := f.OnResponse(createGctx); err != nil {
			t.Fatalf("create OnResponse failed: %v", err)
		}
		if credits.calls != 1 || credits.deducted != 400000 {
			t.Fatalf("expected 1 credit deduction of 400000 on create, got calls=%d deducted=%d", credits.calls, credits.deducted)
		}

		// Subsequent GET of the same completed interaction must be zeroed.
		getGctx := &core.GatewayContext{
			Ctx:                     context.Background(),
			RequestType:             core.RequestTypeGeminiInteractions,
			InteractionOp:           core.InteractionOpGet,
			InteractionID:           "int_sync_1",
			InteractionUsageSettled: true,
			UserID:                  "u-sync",
			APIKey:                  "ak-sync-12345678",
			Model:                   "gemini-2.5-flash",
			Policy:                  p,
			UsageObserved:           true,
			InputTokens:             100,
			OutputTokens:            50,
			Tags:                    map[string]string{"interaction_status": "completed"},
		}
		if err := f.OnResponse(getGctx); err != nil {
			t.Fatalf("subsequent GET failed: %v", err)
		}
		if getGctx.Cost != 0 || getGctx.InputTokens != 0 || getGctx.OutputTokens != 0 {
			t.Fatalf("expected GET after sync create zeroed, got usage=%+v cost=%v", getGctx.Usage(), getGctx.Cost)
		}
		if credits.calls != 1 {
			t.Fatalf("expected credits deducted only once, got %d", credits.calls)
		}
	})

	t.Run("concurrent_gets_settle_strictly_once", func(t *testing.T) {
		ss := newSpyInteractionStore()
		defer ss.Close()
		credits := &threadSafeCreditsDeductor{}
		p := makeInteractionsSettlementPolicy(nil)
		if err := ss.SaveInteractionBinding(context.Background(), &core.InteractionBinding{
			InteractionID: "int_race_1",
			Model:         "gemini-2.5-flash",
			UserID:        "u-race",
			Background:    true,
			UsageSettled:  false,
		}, time.Minute); err != nil {
			t.Fatalf("SaveInteractionBinding failed: %v", err)
		}
		f := NewTokenSettlementFilter(ss, credits, zap.NewNop())

		const workers = 16
		var wg sync.WaitGroup
		start := make(chan struct{})
		var settledCount atomic.Int32
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				gctx := &core.GatewayContext{
					Ctx:           context.Background(),
					RequestType:   core.RequestTypeGeminiInteractions,
					InteractionOp: core.InteractionOpGet,
					InteractionID: "int_race_1",
					UserID:        "u-race",
					APIKey:        "ak-race-12345678",
					Model:         "gemini-2.5-flash",
					Policy:        p,
					UsageObserved: true,
					InputTokens:   100,
					OutputTokens:  50,
					Tags:          map[string]string{"interaction_status": "completed"},
				}
				if err := f.OnResponse(gctx); err != nil {
					t.Errorf("concurrent OnResponse error: %v", err)
					return
				}
				if gctx.Cost > 0 {
					settledCount.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()

		if settledCount.Load() != 1 {
			t.Fatalf("expected exactly 1 goroutine to settle non-zero cost, got %d", settledCount.Load())
		}
		if credits.calls != 1 {
			t.Fatalf("expected exactly 1 credit deduction, got %d", credits.calls)
		}
	})
}

func TestTokenSettlement_InteractionsStatelessStoreFalseSettlesOnce(t *testing.T) {
	ss := newSpyInteractionStore()
	defer ss.Close()
	credits := &threadSafeCreditsDeductor{}
	p := makeInteractionsSettlementPolicy(nil)
	storeFalse := false
	body := []byte(strings.Repeat("a", 200)) // estimated input = 100

	gctx := &core.GatewayContext{
		Ctx:              context.Background(),
		RequestType:      core.RequestTypeGeminiInteractions,
		InteractionOp:    core.InteractionOpCreate,
		InteractionID:    "int_stateless_1",
		InteractionStore: &storeFalse,
		UserID:           "u-stateless",
		APIKey:           "ak-stateless-1234",
		Model:            "gemini-2.5-flash",
		RawBody:          body,
		Policy:           p,
	}
	if err := inbound.NewRateLimitFilter(ss).OnRequest(gctx); err != nil {
		t.Fatalf("inbound RateLimitFilter failed: %v", err)
	}
	gctx.UsageObserved = true
	gctx.InputTokens = 100
	gctx.OutputTokens = 50
	gctx.Tags = map[string]string{"interaction_status": "completed"}

	f := NewTokenSettlementFilter(ss, credits, zap.NewNop())
	if err := f.OnResponse(gctx); err != nil {
		t.Fatalf("OnResponse failed: %v", err)
	}

	_, _, _, claim, _ := ss.counts()
	if claim != 0 {
		t.Fatalf("expected ClaimInteractionUsageSettlement NOT called when store=false, got %d", claim)
	}
	if credits.calls != 1 || credits.deducted != 400000 {
		t.Fatalf("expected 1 credit deduction of 400000, got calls=%d deducted=%d", credits.calls, credits.deducted)
	}
	tokConsumed, _ := ss.RateLimitIncr(context.Background(), "u-stateless:gemini-2.5-flash:lp-tok:1m0s", 0, time.Minute)
	if tokConsumed != 150 {
		t.Fatalf("expected token bucket reconciled to 150, got %d", tokConsumed)
	}
}

func TestTokenSettlement_InteractionsClaimErrorHandling(t *testing.T) {
	t.Run("non_background_create_fails_open_and_logs_error", func(t *testing.T) {
		ss := newSpyInteractionStore()
		defer ss.Close()
		ss.claimErr = errors.New("redis unavailable")
		credits := &threadSafeCreditsDeductor{}
		sink, logs := observer.New(zap.ErrorLevel)
		p := makeInteractionsSettlementPolicy(nil)

		gctx := &core.GatewayContext{
			Ctx:           context.Background(),
			RequestType:   core.RequestTypeGeminiInteractions,
			InteractionOp: core.InteractionOpCreate,
			InteractionID: "int_err_create",
			UserID:        "u-err",
			APIKey:        "ak-err-12345678",
			Model:         "gemini-2.5-flash",
			RawBody:       []byte(strings.Repeat("a", 200)),
			Policy:        p,
			UsageObserved: true,
			InputTokens:   100,
			OutputTokens:  50,
			Tags:          map[string]string{"interaction_status": "completed"},
		}
		// Pre-charge estimated 300 tokens (100 input + 200 default EMA output).
		_, _ = ss.RateLimitIncr(context.Background(), "u-err:gemini-2.5-flash:lp-tok:1m0s", 300, time.Minute)

		f := NewTokenSettlementFilter(ss, credits, zap.New(sink))
		if err := f.OnResponse(gctx); err != nil {
			t.Fatalf("expected create to fail-open without error, got %v", err)
		}
		if credits.calls != 1 || credits.deducted != 400000 {
			t.Fatalf("expected create fail-open to deduct credits=400000, got calls=%d deducted=%d", credits.calls, credits.deducted)
		}
		if logs.Len() == 0 {
			t.Fatal("expected error log when ClaimInteractionUsageSettlement failed")
		}
	})

	for _, op := range []core.InteractionOp{core.InteractionOpGet, core.InteractionOpCancel} {
		t.Run(string(op)+"_returns_error_without_deducting_credits", func(t *testing.T) {
			ss := newSpyInteractionStore()
			defer ss.Close()
			if err := ss.SaveInteractionBinding(context.Background(), &core.InteractionBinding{
				InteractionID: "int_err_ctrl",
				Model:         "gemini-2.5-flash",
				UserID:        "u-err",
				Background:    true,
				UsageSettled:  false,
			}, time.Minute); err != nil {
				t.Fatalf("SaveInteractionBinding failed: %v", err)
			}
			ss.claimErr = errors.New("redis unavailable")
			credits := &threadSafeCreditsDeductor{}
			sink, logs := observer.New(zap.ErrorLevel)
			p := makeInteractionsSettlementPolicy(nil)

			gctx := &core.GatewayContext{
				Ctx:                 context.Background(),
				RequestType:         core.RequestTypeGeminiInteractions,
				InteractionOp:       op,
				InteractionID:       "int_err_ctrl",
				UserID:              "u-err",
				APIKey:              "ak-err-12345678",
				Model:               "gemini-2.5-flash",
				Policy:              p,
				UsageObserved:       true,
				InputTokens:         100,
				OutputTokens:        50,
				CachedTokens:        20,
				CacheCreationTokens: 10,
				Tags:                map[string]string{"interaction_status": "completed"},
			}

			f := NewTokenSettlementFilter(ss, credits, zap.New(sink))
			err := f.OnResponse(gctx)
			if err == nil {
				t.Fatalf("expected error for %s when ClaimInteractionUsageSettlement fails", op)
			}
			if gctx.InputTokens != 0 || gctx.OutputTokens != 0 || gctx.CachedTokens != 0 || gctx.CacheCreationTokens != 0 || gctx.Cost != 0 {
				t.Fatalf("expected zeroed tokens/cost on %s claim error, got usage=%+v cost=%v", op, gctx.Usage(), gctx.Cost)
			}
			if credits.calls != 0 || credits.deducted != 0 {
				t.Fatalf("expected 0 credits deducted on %s claim error, got calls=%d", op, credits.calls)
			}
			incr, refund, adjust, _, ema := ss.counts()
			if incr != 0 || refund != 0 || adjust != 0 || ema != 0 {
				t.Fatalf("expected no limit or EMA updates on %s claim error", op)
			}
			if logs.Len() == 0 {
				t.Fatal("expected error log when ClaimInteractionUsageSettlement failed")
			}

			// Downstream MetricsFilter, StatusCollectorFilter, and AccessLogFilter must record zero tokens/cost.
			mf, reg := newTestMetricsFilter(t)
			if merr := mf.OnResponse(gctx); merr != nil {
				t.Fatalf("MetricsFilter failed: %v", merr)
			}
			mfs, _ := reg.Gather()
			for _, fam := range mfs {
				if fam.GetName() == "gateway_tokens_total" || fam.GetName() == "gateway_cost_total" {
					t.Fatalf("expected no %s recorded on %s claim error", fam.GetName(), op)
				}
			}
			scf := &StatusCollectorFilter{
				logger:   zap.NewNop(),
				metricCh: make(chan RequestMetric, 4),
			}
			if serr := scf.OnResponse(gctx); serr != nil {
				t.Fatalf("StatusCollectorFilter failed: %v", serr)
			}
			rm := <-scf.metricCh
			if rm.InputTokens != 0 || rm.OutputTokens != 0 || rm.CachedTokens != 0 || rm.CacheCreationTokens != 0 || rm.Cost != 0 {
				t.Fatalf("expected zero-token/zero-cost StatusCollector metric on %s claim error, got %+v", op, rm)
			}
			alf := NewAccessLogFilter(zap.NewNop(), nil, nil, nil, nil)
			item := alf.buildAccessLogItem(gctx)
			if item.InputTokens != 0 || item.OutputTokens != 0 || item.CachedTokens != 0 || item.CacheCreationTokens != 0 || item.Cost != 0 {
				t.Fatalf("expected zero-token/zero-cost AccessLogItem on %s claim error, got %+v", op, item)
			}

			// UsageSettled must remain unclaimed so a subsequent GET retry settles once cleanly.
			b, getErr := ss.GetInteractionBinding(context.Background(), "int_err_ctrl")
			if getErr != nil || b == nil || b.UsageSettled {
				t.Fatalf("expected binding to remain unsettled after claim error, got binding=%+v err=%v", b, getErr)
			}

			ss.mu.Lock()
			ss.claimErr = nil
			ss.mu.Unlock()

			retryGctx := &core.GatewayContext{
				Ctx:           context.Background(),
				RequestType:   core.RequestTypeGeminiInteractions,
				InteractionOp: core.InteractionOpGet,
				InteractionID: "int_err_ctrl",
				UserID:        "u-err",
				APIKey:        "ak-err-12345678",
				Model:         "gemini-2.5-flash",
				Policy:        p,
				UsageObserved: true,
				InputTokens:   100,
				OutputTokens:  50,
				CachedTokens:  20,
				Tags:          map[string]string{"interaction_status": "completed"},
			}
			if rerr := f.OnResponse(retryGctx); rerr != nil {
				t.Fatalf("expected subsequent GET retry to succeed, got %v", rerr)
			}
			if credits.calls != 1 || credits.deducted != 364000 {
				t.Fatalf("expected subsequent GET retry to deduct 364000 once, got calls=%d deducted=%d", credits.calls, credits.deducted)
			}
			wantCost := (80.0*2000.0 + 20.0*200.0 + 50.0*4000.0) / 1_000_000.0
			if !almostEqual(retryGctx.Cost, wantCost) {
				t.Fatalf("expected retry cost %v, got %v", wantCost, retryGctx.Cost)
			}
			tokConsumed, _ := ss.RateLimitIncr(context.Background(), "u-err:gemini-2.5-flash:lp-tok:1m0s", 0, time.Minute)
			costConsumed, _ := ss.RateLimitIncr(context.Background(), "u-err:gemini-2.5-flash:lp-cost:1m0s", 0, time.Minute)
			if tokConsumed != 150 || costConsumed != 364 {
				t.Fatalf("expected retry post-charge limits tok=150 cost=364, got tok=%d cost=%d", tokConsumed, costConsumed)
			}
		})
	}
}

func TestTokenSettlement_InteractionsFailedCreateDoesNotClaimAndRefundsPrecharge(t *testing.T) {
	for _, reserved := range []bool{false, true} {
		mode := "legacy"
		if reserved {
			mode = "reservations"
		}
		t.Run(mode, func(t *testing.T) {
			ss := newSpyInteractionStore()
			defer ss.Close()
			credits := &threadSafeCreditsDeductor{}
			burst := 1.0
			p := makeInteractionsSettlementPolicy(&burst)

			if err := ss.SaveInteractionBinding(context.Background(), &core.InteractionBinding{
				InteractionID: "int_fail_1",
				Model:         "gemini-2.5-flash",
				UserID:        "u-fail",
				UsageSettled:  false,
			}, time.Minute); err != nil {
				t.Fatalf("SaveInteractionBinding failed: %v", err)
			}

			body := []byte(strings.Repeat("a", 198)) // 99 estimated input tokens
			gctx := &core.GatewayContext{
				Ctx:                    context.Background(),
				RequestType:            core.RequestTypeGeminiInteractions,
				InteractionOp:          core.InteractionOpCreate,
				InteractionID:          "int_fail_1",
				TrackLimitReservations: reserved,
				UserID:                 "u-fail",
				APIKey:                 "ak-fail-12345678",
				Model:                  "gemini-2.5-flash",
				RawBody:                body,
				Policy:                 p,
			}
			if err := inbound.NewRateLimitFilter(ss).OnRequest(gctx); err != nil {
				t.Fatalf("inbound RateLimitFilter failed: %v", err)
			}
			gctx.Err = errors.New("upstream 500")

			f := NewTokenSettlementFilter(ss, credits, zap.NewNop())
			if err := f.OnResponse(gctx); err != nil {
				t.Fatalf("OnResponse failed: %v", err)
			}

			if credits.calls != 0 {
				t.Fatalf("expected 0 credits deducted on failed create, got %d", credits.calls)
			}
			_, _, _, claim, ema := ss.counts()
			if claim != 0 || ema != 0 {
				t.Fatalf("expected 0 claim/ema calls on failed create, got claim=%d ema=%d", claim, ema)
			}
			b, _ := ss.GetInteractionBinding(context.Background(), "int_fail_1")
			if b == nil || b.UsageSettled {
				t.Fatalf("expected UsageSettled to stay false on failed create, got %+v", b)
			}
			tokConsumed, _ := ss.RateLimitIncr(context.Background(), "u-fail:gemini-2.5-flash:lp-tok:1m0s", 0, time.Minute)
			costConsumed, _ := ss.RateLimitIncr(context.Background(), "u-fail:gemini-2.5-flash:lp-cost:1m0s", 0, time.Minute)
			if tokConsumed != 0 || costConsumed != 0 {
				t.Fatalf("expected non-burst buckets refunded to 0, got tok=%d cost=%d", tokConsumed, costConsumed)
			}
			_, tokRemaining, _ := ss.RateLimitTake(context.Background(), "u-fail:gemini-2.5-flash:lp-tok-burst:1m0s", 0, 10000, 10000, time.Minute, time.Now())
			_, costRemaining, _ := ss.RateLimitTake(context.Background(), "u-fail:gemini-2.5-flash:lp-cost-burst:1m0s", 0, 10000, 10000, time.Minute, time.Now())
			if tokRemaining != 10000 || costRemaining != 10000 {
				t.Fatalf("expected burst buckets refunded to 10000, got tok=%d cost=%d", tokRemaining, costRemaining)
			}
		})
	}
}

func TestTokenSettlement_InteractionsCreateMissingOrAlreadySettled(t *testing.T) {
	for _, reserved := range []bool{false, true} {
		mode := "legacy"
		if reserved {
			mode = "reservations"
		}

		t.Run("missing_binding_fails_open_and_settles_once/"+mode, func(t *testing.T) {
			ss := newSpyInteractionStore()
			defer ss.Close()
			credits := &threadSafeCreditsDeductor{}
			sink, logs := observer.New(zap.ErrorLevel)
			burst := 1.0
			p := makeInteractionsSettlementPolicy(&burst)

			body := []byte(strings.Repeat("a", 200)) // 200 * 0.5 = 100 estimated input tokens
			gctx := &core.GatewayContext{
				Ctx:                    context.Background(),
				RequestType:            core.RequestTypeGeminiInteractions,
				InteractionOp:          core.InteractionOpCreate,
				InteractionID:          "int_missing_create",
				TrackLimitReservations: reserved,
				UserID:                 "u-missing",
				APIKey:                 "ak-missing-1234",
				Model:                  "gemini-2.5-flash",
				RawBody:                body,
				Policy:                 p,
			}
			if err := inbound.NewRateLimitFilter(ss).OnRequest(gctx); err != nil {
				t.Fatalf("inbound RateLimitFilter failed: %v", err)
			}
			gctx.UsageObserved = true
			gctx.InputTokens = 100
			gctx.OutputTokens = 50
			gctx.Tags = map[string]string{"interaction_status": "completed"}

			f := NewTokenSettlementFilter(ss, credits, zap.New(sink))
			if err := f.OnResponse(gctx); err != nil {
				t.Fatalf("expected missing-binding create to fail open without error, got %v", err)
			}

			if gctx.InputTokens != 100 || gctx.OutputTokens != 50 || !almostEqual(gctx.Cost, 0.4) {
				t.Fatalf("expected tokens & cost preserved on missing-binding create, got usage=%+v cost=%v", gctx.Usage(), gctx.Cost)
			}
			if gctx.Tags["interaction_usage_already_settled"] != "" {
				t.Fatalf("did not expect interaction_usage_already_settled tag on fail-open create")
			}
			if credits.calls != 1 || credits.deducted != 400000 {
				t.Fatalf("expected 1 credit deduction of 400000, got calls=%d deducted=%d", credits.calls, credits.deducted)
			}
			if logs.Len() == 0 {
				t.Fatal("expected error log when binding missing during create settlement")
			}

			tokConsumed, _ := ss.RateLimitIncr(context.Background(), "u-missing:gemini-2.5-flash:lp-tok:1m0s", 0, time.Minute)
			costConsumed, _ := ss.RateLimitIncr(context.Background(), "u-missing:gemini-2.5-flash:lp-cost:1m0s", 0, time.Minute)
			if tokConsumed != 150 || costConsumed != 400 {
				t.Fatalf("expected limits settled normally to tok=150 cost=400, got tok=%d cost=%d", tokConsumed, costConsumed)
			}
			_, tokRemaining, _ := ss.RateLimitTake(context.Background(), "u-missing:gemini-2.5-flash:lp-tok-burst:1m0s", 0, 10000, 10000, time.Minute, time.Now())
			_, costRemaining, _ := ss.RateLimitTake(context.Background(), "u-missing:gemini-2.5-flash:lp-cost-burst:1m0s", 0, 10000, 10000, time.Minute, time.Now())
			if tokRemaining != 9850 || costRemaining != 9600 {
				t.Fatalf("expected burst buckets settled normally to tok=9850 cost=9600, got tok=%d cost=%d", tokRemaining, costRemaining)
			}
			if reserved {
				for i, r := range gctx.LimitReservations {
					if !r.Settled {
						t.Fatalf("expected reservation %d to be settled", i)
					}
				}
			}
		})

		t.Run("concurrent_get_already_settled_zeroes_and_refunds_precharge/"+mode, func(t *testing.T) {
			ss := newSpyInteractionStore()
			defer ss.Close()
			credits := &threadSafeCreditsDeductor{}
			burst := 1.0
			p := makeInteractionsSettlementPolicy(&burst)

			if err := ss.SaveInteractionBinding(context.Background(), &core.InteractionBinding{
				InteractionID: "int_create_concurrent",
				Model:         "gemini-2.5-flash",
				UserID:        "u-conc",
				Background:    true,
				UsageSettled:  false,
			}, time.Minute); err != nil {
				t.Fatalf("SaveInteractionBinding failed: %v", err)
			}

			body := []byte(strings.Repeat("a", 198)) // 99 estimated input tokens
			gctx := &core.GatewayContext{
				Ctx:                    context.Background(),
				RequestType:            core.RequestTypeGeminiInteractions,
				InteractionOp:          core.InteractionOpCreate,
				InteractionID:          "int_create_concurrent",
				TrackLimitReservations: reserved,
				UserID:                 "u-conc",
				APIKey:                 "ak-conc-12345678",
				Model:                  "gemini-2.5-flash",
				RawBody:                body,
				Policy:                 p,
			}
			if err := inbound.NewRateLimitFilter(ss).OnRequest(gctx); err != nil {
				t.Fatalf("inbound RateLimitFilter failed: %v", err)
			}

			// Simulate a concurrent GET claiming UsageSettled=true before create finishes OnResponse.
			claimed, err := ss.ClaimInteractionUsageSettlement(context.Background(), "int_create_concurrent", time.Minute)
			if err != nil || !claimed {
				t.Fatalf("expected concurrent claim to succeed, got claimed=%v err=%v", claimed, err)
			}

			gctx.UsageObserved = true
			gctx.InputTokens = 99
			gctx.OutputTokens = 50
			gctx.Tags = map[string]string{"interaction_status": "completed"}

			f := NewTokenSettlementFilter(ss, credits, zap.NewNop())
			if err := f.OnResponse(gctx); err != nil {
				t.Fatalf("OnResponse failed: %v", err)
			}

			if gctx.InputTokens != 0 || gctx.OutputTokens != 0 || gctx.CachedTokens != 0 || gctx.CacheCreationTokens != 0 || gctx.Cost != 0 {
				t.Fatalf("expected zeroed tokens/cost on already-settled create, got usage=%+v cost=%v", gctx.Usage(), gctx.Cost)
			}
			if gctx.Tags["interaction_usage_already_settled"] != "true" {
				t.Fatalf("expected interaction_usage_already_settled=true, got %v", gctx.Tags)
			}
			if credits.calls != 0 || credits.deducted != 0 {
				t.Fatalf("expected 0 credits deducted on already-settled create, got calls=%d", credits.calls)
			}
			_, _, _, _, ema := ss.counts()
			if ema != 0 {
				t.Fatalf("expected 0 EMA updates, got %d", ema)
			}

			tokConsumed, _ := ss.RateLimitIncr(context.Background(), "u-conc:gemini-2.5-flash:lp-tok:1m0s", 0, time.Minute)
			costConsumed, _ := ss.RateLimitIncr(context.Background(), "u-conc:gemini-2.5-flash:lp-cost:1m0s", 0, time.Minute)
			if tokConsumed != 0 || costConsumed != 0 {
				t.Fatalf("expected create pre-charge refunded to 0, got tok=%d cost=%d", tokConsumed, costConsumed)
			}
			_, tokRemaining, _ := ss.RateLimitTake(context.Background(), "u-conc:gemini-2.5-flash:lp-tok-burst:1m0s", 0, 10000, 10000, time.Minute, time.Now())
			_, costRemaining, _ := ss.RateLimitTake(context.Background(), "u-conc:gemini-2.5-flash:lp-cost-burst:1m0s", 0, 10000, 10000, time.Minute, time.Now())
			if tokRemaining != 10000 || costRemaining != 10000 {
				t.Fatalf("expected create burst pre-charge refunded to 10000, got tok=%d cost=%d", tokRemaining, costRemaining)
			}
			if reserved {
				for i, r := range gctx.LimitReservations {
					if !r.Settled {
						t.Fatalf("expected reservation %d to be settled after refund", i)
					}
				}
			}
		})

		t.Run("interaction_usage_settled_flag_zeroes_and_refunds_precharge/"+mode, func(t *testing.T) {
			ss := newSpyInteractionStore()
			defer ss.Close()
			credits := &threadSafeCreditsDeductor{}
			burst := 1.0
			p := makeInteractionsSettlementPolicy(&burst)

			body := []byte(strings.Repeat("a", 198)) // 99 estimated input tokens
			gctx := &core.GatewayContext{
				Ctx:                     context.Background(),
				RequestType:             core.RequestTypeGeminiInteractions,
				InteractionOp:           core.InteractionOpCreate,
				InteractionID:           "int_create_flag",
				InteractionUsageSettled: true,
				TrackLimitReservations:  reserved,
				UserID:                  "u-flag",
				APIKey:                  "ak-flag-12345678",
				Model:                   "gemini-2.5-flash",
				RawBody:                 body,
				Policy:                  p,
			}
			if err := inbound.NewRateLimitFilter(ss).OnRequest(gctx); err != nil {
				t.Fatalf("inbound RateLimitFilter failed: %v", err)
			}
			gctx.UsageObserved = true
			gctx.InputTokens = 99
			gctx.OutputTokens = 50
			gctx.Tags = map[string]string{"interaction_status": "completed"}

			f := NewTokenSettlementFilter(ss, credits, zap.NewNop())
			if err := f.OnResponse(gctx); err != nil {
				t.Fatalf("OnResponse failed: %v", err)
			}

			if gctx.InputTokens != 0 || gctx.OutputTokens != 0 || gctx.Cost != 0 {
				t.Fatalf("expected zeroed tokens/cost, got usage=%+v cost=%v", gctx.Usage(), gctx.Cost)
			}
			if gctx.Tags["interaction_usage_already_settled"] != "true" {
				t.Fatalf("expected interaction_usage_already_settled=true, got %v", gctx.Tags)
			}
			if credits.calls != 0 {
				t.Fatalf("expected 0 credits deducted, got %d", credits.calls)
			}
			_, _, _, claim, _ := ss.counts()
			if claim != 0 {
				t.Fatalf("expected ClaimInteractionUsageSettlement skipped when flag=true, got %d", claim)
			}
			tokConsumed, _ := ss.RateLimitIncr(context.Background(), "u-flag:gemini-2.5-flash:lp-tok:1m0s", 0, time.Minute)
			costConsumed, _ := ss.RateLimitIncr(context.Background(), "u-flag:gemini-2.5-flash:lp-cost:1m0s", 0, time.Minute)
			if tokConsumed != 0 || costConsumed != 0 {
				t.Fatalf("expected create pre-charge refunded to 0, got tok=%d cost=%d", tokConsumed, costConsumed)
			}
			_, tokRemaining, _ := ss.RateLimitTake(context.Background(), "u-flag:gemini-2.5-flash:lp-tok-burst:1m0s", 0, 10000, 10000, time.Minute, time.Now())
			_, costRemaining, _ := ss.RateLimitTake(context.Background(), "u-flag:gemini-2.5-flash:lp-cost-burst:1m0s", 0, 10000, 10000, time.Minute, time.Now())
			if tokRemaining != 10000 || costRemaining != 10000 {
				t.Fatalf("expected create burst pre-charge refunded to 10000, got tok=%d cost=%d", tokRemaining, costRemaining)
			}
		})
	}

	t.Run("get_binding_error_fails_open_and_settles_once", func(t *testing.T) {
		ss := newSpyInteractionStore()
		defer ss.Close()
		ss.getErr = errors.New("redis get failed")
		credits := &threadSafeCreditsDeductor{}
		sink, logs := observer.New(zap.ErrorLevel)
		p := makeInteractionsSettlementPolicy(nil)

		gctx := &core.GatewayContext{
			Ctx:           context.Background(),
			RequestType:   core.RequestTypeGeminiInteractions,
			InteractionOp: core.InteractionOpCreate,
			InteractionID: "int_get_err_create",
			UserID:        "u-get-err",
			APIKey:        "ak-ge-12345678",
			Model:         "gemini-2.5-flash",
			RawBody:       []byte(strings.Repeat("a", 200)),
			Policy:        p,
			UsageObserved: true,
			InputTokens:   100,
			OutputTokens:  50,
			Tags:          map[string]string{"interaction_status": "completed"},
		}
		_, _ = ss.RateLimitIncr(context.Background(), "u-get-err:gemini-2.5-flash:lp-tok:1m0s", 300, time.Minute)

		f := NewTokenSettlementFilter(ss, credits, zap.New(sink))
		if err := f.OnResponse(gctx); err != nil {
			t.Fatalf("expected create to fail open on GetInteractionBinding error, got %v", err)
		}
		if credits.calls != 1 || credits.deducted != 400000 {
			t.Fatalf("expected 1 credit deduction of 400000, got calls=%d deducted=%d", credits.calls, credits.deducted)
		}
		if gctx.InputTokens != 100 || gctx.OutputTokens != 50 || !almostEqual(gctx.Cost, 0.4) {
			t.Fatalf("expected tokens & cost preserved, got usage=%+v cost=%v", gctx.Usage(), gctx.Cost)
		}
		if logs.Len() == 0 {
			t.Fatal("expected error log when GetInteractionBinding failed during create settlement")
		}
	})
}

func TestTokenSettlement_InteractionsFailedControlZeroesWithoutClaimOrLimits(t *testing.T) {
	for _, op := range []core.InteractionOp{core.InteractionOpGet, core.InteractionOpCancel} {
		for _, reserved := range []bool{false, true} {
			mode := "legacy"
			if reserved {
				mode = "reservations"
			}
			t.Run(string(op)+"/"+mode, func(t *testing.T) {
				ss := newSpyInteractionStore()
				defer ss.Close()
				credits := &threadSafeCreditsDeductor{}
				burst := 1.0
				p := makeInteractionsSettlementPolicy(&burst)

				if err := ss.SaveInteractionBinding(context.Background(), &core.InteractionBinding{
					InteractionID: "int_fail_ctrl_1",
					Model:         "gemini-2.5-flash",
					UserID:        "u-fail-ctrl",
					Background:    true,
					UsageSettled:  false,
				}, time.Minute); err != nil {
					t.Fatalf("SaveInteractionBinding failed: %v", err)
				}

				gctx := &core.GatewayContext{
					Ctx:                    context.Background(),
					RequestType:            core.RequestTypeGeminiInteractions,
					InteractionOp:          op,
					InteractionID:          "int_fail_ctrl_1",
					TrackLimitReservations: reserved,
					UserID:                 "u-fail-ctrl",
					APIKey:                 "ak-fc-12345678",
					Model:                  "gemini-2.5-flash",
					Policy:                 p,
					Err:                    errors.New("upstream 500"),
					UsageObserved:          true,
					InputTokens:            100,
					OutputTokens:           50,
					CachedTokens:           20,
					CacheCreationTokens:    10,
					Cost:                   0.55,
					Tags:                   map[string]string{"interaction_status": "failed"},
				}

				f := NewTokenSettlementFilter(ss, credits, zap.NewNop())
				if err := f.OnResponse(gctx); err != nil {
					t.Fatalf("OnResponse failed: %v", err)
				}
				if gctx.InputTokens != 0 || gctx.OutputTokens != 0 || gctx.CachedTokens != 0 || gctx.CacheCreationTokens != 0 || gctx.Cost != 0 {
					t.Fatalf("expected all tokens & cost zeroed on failed %s, got usage=%+v cost=%v", op, gctx.Usage(), gctx.Cost)
				}
				if credits.calls != 0 || credits.deducted != 0 {
					t.Fatalf("expected 0 credits deducted on failed %s, got calls=%d", op, credits.calls)
				}
				incr, refund, adjust, claim, ema := ss.counts()
				if incr != 0 || refund != 0 || adjust != 0 || claim != 0 || ema != 0 {
					t.Fatalf("expected zero limit/claim/ema calls on failed %s, got incr=%d refund=%d adjust=%d claim=%d ema=%d", op, incr, refund, adjust, claim, ema)
				}
				b, err := ss.GetInteractionBinding(context.Background(), "int_fail_ctrl_1")
				if err != nil || b == nil || b.UsageSettled {
					t.Fatalf("expected UsageSettled to remain false, got binding=%+v err=%v", b, err)
				}
			})
		}
	}
}
