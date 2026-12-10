package inbound

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/limiter"
	"github.com/tokenlive/tokenlive-gateway/pkg/matcher"
	"github.com/tokenlive/tokenlive-gateway/pkg/policy"
)

// mockRateLimitStore 实现 core.StateStore 接口，记录 RateLimitIncr 的 window 参数
type mockRateLimitStore struct {
	core.StateStore // 嵌入接口以满足编译检查

	recordedWindow time.Duration
}

func (m *mockRateLimitStore) RateLimitIncr(ctx context.Context, key string, tokens int64, window time.Duration) (int64, error) {
	m.recordedWindow = window
	return 0, nil
}

func (m *mockRateLimitStore) RateLimitRefund(ctx context.Context, key string, tokens int64) error {
	return nil
}

func (m *mockRateLimitStore) RateLimitAdjust(ctx context.Context, key string, tokens int64, rate int64, capacity int64, window time.Duration, now time.Time) (int64, error) {
	return m.StateStore.RateLimitAdjust(ctx, key, tokens, rate, capacity, window, now)
}

func (m *mockRateLimitStore) GetEMA(ctx context.Context, key string) (float64, error) {
	return 0.0001, nil
}

func (m *mockRateLimitStore) UpdateEMA(ctx context.Context, key string, actual int64, alpha float64) (float64, error) {
	return 0, nil
}

func (m *mockRateLimitStore) SaveInteractionBinding(ctx context.Context, binding *core.InteractionBinding, ttl time.Duration) error {
	if m.StateStore != nil {
		return m.StateStore.SaveInteractionBinding(ctx, binding, ttl)
	}
	return nil
}

func (m *mockRateLimitStore) GetInteractionBinding(ctx context.Context, interactionID string) (*core.InteractionBinding, error) {
	if m.StateStore != nil {
		return m.StateStore.GetInteractionBinding(ctx, interactionID)
	}
	return nil, nil
}

func (m *mockRateLimitStore) DeleteInteractionBinding(ctx context.Context, interactionID string) error {
	if m.StateStore != nil {
		return m.StateStore.DeleteInteractionBinding(ctx, interactionID)
	}
	return nil
}

func (m *mockRateLimitStore) ClaimInteractionUsageSettlement(ctx context.Context, interactionID string, ttl time.Duration) (bool, error) {
	if m.StateStore != nil {
		return m.StateStore.ClaimInteractionUsageSettlement(ctx, interactionID, ttl)
	}
	return false, nil
}

func TestRateLimitFilter_UsesPolicyWindow(t *testing.T) {
	p := &policy.Policy{
		LimitPolicies: []*policy.LimitPolicy{
			{
				Name: "qps-limit",
				Type: "request",
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 100, TimeWindowInMs: 300000}, // 5m = 300,000ms
				},
			},
		},
	}
	mock := &mockRateLimitStore{}
	f := NewRateLimitFilter(mock)

	body := []byte(`{"model":"gpt-4","messages":[]}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(body)))
	gctx := &core.GatewayContext{
		Ctx:     context.Background(),
		Request: req,
		Model:   "gpt-4",
		RawBody: body,
		Policy:  p,
	}

	err := f.OnRequest(gctx)
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	if mock.recordedWindow != 5*time.Minute {
		t.Errorf("expected window 5m, got %v", mock.recordedWindow)
	}
}

func TestRateLimitFilter_DefaultWindow(t *testing.T) {
	p := &policy.Policy{
		LimitPolicies: []*policy.LimitPolicy{
			{
				Name: "qps-limit",
				Type: "request",
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 100, TimeWindowInMs: 0}, // 使用默认值
				},
			},
		},
	}
	mock := &mockRateLimitStore{}
	f := NewRateLimitFilter(mock)

	body := []byte(`{"model":"gpt-4","messages":[]}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(body)))
	gctx := &core.GatewayContext{
		Ctx:     context.Background(),
		Request: req,
		Model:   "gpt-4",
		RawBody: body,
		Policy:  p,
	}

	err := f.OnRequest(gctx)
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	if mock.recordedWindow != time.Minute {
		t.Errorf("expected default window 1m, got %v", mock.recordedWindow)
	}
}

func TestRateLimitFilter_ConditionsAutonomyMatch(t *testing.T) {
	mockStore := &mockRateLimitStore{}
	f := NewRateLimitFilter(mockStore)

	t.Run("Match: conditions are satisfied", func(t *testing.T) {
		p := &policy.Policy{
			LimitPolicies: []*policy.LimitPolicy{
				{
					Name: "conditional-limit",
					Type: "request",
					Conditions: []*matcher.TagCondition{
						{Type: "system", OpType: "EQUAL", Key: "user", Values: []string{"u1"}},
					},
					SlidingWindows: []*policy.SlidingWindow{
						{Threshold: 100, TimeWindowInMs: 60000},
					},
				},
			},
		}
		gctx := &core.GatewayContext{
			Ctx:     context.Background(),
			UserID:  "u1",
			Model:   "gpt-4",
			Policy:  p,
			RawBody: []byte(`{"model":"gpt-4"}`),
		}

		mockStore.recordedWindow = 0
		err := f.OnRequest(gctx)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if mockStore.recordedWindow != time.Minute {
			t.Errorf("expected limit policy to match and execute RateLimitIncr, but got recordedWindow = %v", mockStore.recordedWindow)
		}
	})

	t.Run("Not Match: conditions are not satisfied", func(t *testing.T) {
		p := &policy.Policy{
			LimitPolicies: []*policy.LimitPolicy{
				{
					Name: "conditional-limit",
					Type: "request",
					Conditions: []*matcher.TagCondition{
						{Type: "system", OpType: "EQUAL", Key: "user", Values: []string{"u2"}}, // 不匹配 u1
					},
					SlidingWindows: []*policy.SlidingWindow{
						{Threshold: 100, TimeWindowInMs: 60000},
					},
				},
			},
		}
		gctx := &core.GatewayContext{
			Ctx:     context.Background(),
			UserID:  "u1",
			Model:   "gpt-4",
			Policy:  p,
			RawBody: []byte(`{"model":"gpt-4"}`),
		}

		mockStore.recordedWindow = 0
		err := f.OnRequest(gctx)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if mockStore.recordedWindow != 0 {
			t.Errorf("expected limit policy to be skipped, but RateLimitIncr was executed (recordedWindow = %v)", mockStore.recordedWindow)
		}
	})

	t.Run("Wildcard Match: conditions are empty", func(t *testing.T) {
		p := &policy.Policy{
			LimitPolicies: []*policy.LimitPolicy{
				{
					Name:       "wildcard-limit",
					Type:       "request",
					Conditions: nil, // 空条件
					SlidingWindows: []*policy.SlidingWindow{
						{Threshold: 100, TimeWindowInMs: 60000},
					},
				},
			},
		}
		gctx := &core.GatewayContext{
			Ctx:     context.Background(),
			UserID:  "u1",
			Model:   "gpt-4",
			Policy:  p,
			RawBody: []byte(`{"model":"gpt-4"}`),
		}

		mockStore.recordedWindow = 0
		err := f.OnRequest(gctx)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if mockStore.recordedWindow != time.Minute {
			t.Errorf("expected empty conditions to match by default, but recordedWindow = %v", mockStore.recordedWindow)
		}
	})

	t.Run("Wildcard Match: conditions contain empty object", func(t *testing.T) {
		p := &policy.Policy{
			LimitPolicies: []*policy.LimitPolicy{
				{
					Name: "wildcard-limit-empty-obj",
					Type: "request",
					Conditions: []*matcher.TagCondition{
						{Type: "", Key: "", Values: []string{}}, // 实质为空的条件
					},
					SlidingWindows: []*policy.SlidingWindow{
						{Threshold: 100, TimeWindowInMs: 60000},
					},
				},
			},
		}
		gctx := &core.GatewayContext{
			Ctx:     context.Background(),
			UserID:  "u1",
			Model:   "gpt-4",
			Policy:  p,
			RawBody: []byte(`{"model":"gpt-4"}`),
		}

		mockStore.recordedWindow = 0
		err := f.OnRequest(gctx)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if mockStore.recordedWindow != time.Minute {
			t.Errorf("expected conditions containing empty object to be ignored and match by default, but recordedWindow = %v", mockStore.recordedWindow)
		}
	})
}

func TestRateLimitFilter_CostLimiter(t *testing.T) {
	p := &policy.Policy{
		Billing: &policy.BillingPolicy{
			InputPrice:  0.004,
			OutputPrice: 0.008,
		},
		LimitPolicies: []*policy.LimitPolicy{
			{
				Name: "cost-daily-limit",
				Type: "cost",
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 50, TimeWindowInMs: 86400000}, // 50 厘
				},
			},
		},
	}

	mockStore := &mockRateLimitStore{}
	f := NewRateLimitFilter(mockStore)

	gctx := &core.GatewayContext{
		Ctx:     context.Background(),
		UserID:  "u1",
		Model:   "gpt-4",
		Policy:  p,
		RawBody: []byte("1234567890"), // 10 bytes -> estimate = 2 tokens -> 2 * 0.004 * 1000 = 8 厘
	}

	err := f.OnRequest(gctx)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if mockStore.recordedWindow != 24*time.Hour {
		t.Errorf("expected 24h window, got %v", mockStore.recordedWindow)
	}

	if gctx.InputTokens != 2 {
		t.Errorf("expected InputTokens 2, got %d", gctx.InputTokens)
	}
}

func TestRateLimitFilter_ImageGenerationSkipsTokenAndCostPolicies(t *testing.T) {
	p := &policy.Policy{
		Billing: &policy.BillingPolicy{
			InputPrice:  3,
			OutputPrice: 10,
		},
		LimitPolicies: []*policy.LimitPolicy{
			{
				Name: "image-requests",
				Type: "request",
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 100, TimeWindowInMs: 60000},
				},
			},
			{
				Name: "token-limit",
				Type: "token",
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 100000, TimeWindowInMs: 60000},
				},
			},
			{
				Name: "cost-limit",
				Type: "cost",
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 100000, TimeWindowInMs: 60000},
				},
			},
		},
	}

	mockStore := &mockCascadeStore{}
	f := NewRateLimitFilter(mockStore)
	gctx := &core.GatewayContext{
		Ctx:         context.Background(),
		RequestType: core.RequestTypeImageGeneration,
		UserID:      "u1",
		Model:       "grok-imagine-image-2.0",
		Policy:      p,
		RawBody:     []byte(`{"model":"grok-imagine-image-2.0","prompt":"cat"}`),
	}

	if err := f.OnRequest(gctx); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if len(mockStore.incrCalls) != 1 {
		t.Fatalf("expected only request limit to execute, got %#v", mockStore.incrCalls)
	}
	if gctx.InputTokens != 0 {
		t.Fatalf("image generation must not synthesize token usage, got %d", gctx.InputTokens)
	}
}

type mockCascadeStore struct {
	core.StateStore

	incrCalls   map[string]int64
	refundCalls map[string]int64
}

func (m *mockCascadeStore) RateLimitIncr(ctx context.Context, key string, tokens int64, window time.Duration) (int64, error) {
	if m.incrCalls == nil {
		m.incrCalls = make(map[string]int64)
	}
	m.incrCalls[key] += tokens

	if strings.Contains(key, "1h") {
		return 1001, nil // Threshold: 1000 => 超限
	}
	return 1, nil // Threshold: 10 => 不超限
}

func (m *mockCascadeStore) RateLimitRefund(ctx context.Context, key string, tokens int64) error {
	if m.refundCalls == nil {
		m.refundCalls = make(map[string]int64)
	}
	m.refundCalls[key] += tokens
	return nil
}

func (m *mockCascadeStore) RateLimitAdjust(ctx context.Context, key string, tokens int64, rate int64, capacity int64, window time.Duration, now time.Time) (int64, error) {
	return m.StateStore.RateLimitAdjust(ctx, key, tokens, rate, capacity, window, now)
}

func (m *mockCascadeStore) GetEMA(context.Context, string) (float64, error) {
	return 200, nil
}

func (m *mockCascadeStore) UpdateEMA(context.Context, string, int64, float64) (float64, error) {
	return 0, nil
}

func (m *mockCascadeStore) SaveInteractionBinding(ctx context.Context, binding *core.InteractionBinding, ttl time.Duration) error {
	if m.StateStore != nil {
		return m.StateStore.SaveInteractionBinding(ctx, binding, ttl)
	}
	return nil
}

func (m *mockCascadeStore) GetInteractionBinding(ctx context.Context, interactionID string) (*core.InteractionBinding, error) {
	if m.StateStore != nil {
		return m.StateStore.GetInteractionBinding(ctx, interactionID)
	}
	return nil, nil
}

func (m *mockCascadeStore) DeleteInteractionBinding(ctx context.Context, interactionID string) error {
	if m.StateStore != nil {
		return m.StateStore.DeleteInteractionBinding(ctx, interactionID)
	}
	return nil
}

func (m *mockCascadeStore) ClaimInteractionUsageSettlement(ctx context.Context, interactionID string, ttl time.Duration) (bool, error) {
	if m.StateStore != nil {
		return m.StateStore.ClaimInteractionUsageSettlement(ctx, interactionID, ttl)
	}
	return false, nil
}

func TestRateLimitFilter_CascadeRollback(t *testing.T) {
	p := &policy.Policy{
		LimitPolicies: []*policy.LimitPolicy{
			{
				Name: "multi-window-limit",
				Type: "request",
				SlidingWindows: []*policy.SlidingWindow{
					{Threshold: 10, TimeWindowInMs: 60000},     // 1m
					{Threshold: 1000, TimeWindowInMs: 3600000}, // 1h
				},
			},
		},
	}

	mockStore := &mockCascadeStore{}
	f := NewRateLimitFilter(mockStore)

	gctx := &core.GatewayContext{
		Ctx:     context.Background(),
		UserID:  "u-cascade",
		Model:   "gpt-4",
		Policy:  p,
		RawBody: []byte(`{"model":"gpt-4"}`),
	}

	err := f.OnRequest(gctx)
	if err == nil {
		t.Fatal("expected rate limit exceeded error due to 1h window")
	}

	// 验证 1m 窗口虽然自增成功，但由于 1h 超限，最终应该都被 Refund
	if mockStore.refundCalls["u-cascade:gpt-4:multi-window-limit:1m0s"] != 1 {
		t.Errorf("expected 1m window to be refunded once, got %d", mockStore.refundCalls["u-cascade:gpt-4:multi-window-limit:1m0s"])
	}
	if mockStore.refundCalls["u-cascade:gpt-4:multi-window-limit:1h0m0s"] != 1 {
		t.Errorf("expected 1h window to be refunded once, got %d", mockStore.refundCalls["u-cascade:gpt-4:multi-window-limit:1h0m0s"])
	}
}

type mockExecutor struct {
	executeFunc func() error
	callCount   int
}

func (m *mockExecutor) Execute(ctx context.Context, gctx *core.GatewayContext, lp *policy.LimitPolicy) error {
	m.callCount++
	return m.executeFunc()
}

func (m *mockExecutor) Refund(ctx context.Context, gctx *core.GatewayContext, lp *policy.LimitPolicy) error {
	return nil
}

func TestRateLimitFilter_QueueAndRetry_Success(t *testing.T) {
	mockExec := &mockExecutor{}
	core.DefaultLimitExecutorFactory.Register("test_queue_success", mockExec)

	p := &policy.Policy{
		LimitPolicies: []*policy.LimitPolicy{
			{
				Name:      "test-queue-policy",
				Type:      "test_queue_success",
				MaxWaitMs: 100,
			},
		},
	}

	// 第一次返回 429 错误，第二次返回 nil
	mockExec.executeFunc = func() error {
		if mockExec.callCount == 1 {
			return &limiter.HTTPError{Code: http.StatusTooManyRequests, Message: "rate limit exceeded"}
		}
		return nil
	}

	f := NewRateLimitFilter(nil)
	gctx := &core.GatewayContext{
		Ctx:    context.Background(),
		Policy: p,
	}

	start := time.Now()
	err := f.OnRequest(gctx)
	duration := time.Since(start)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if mockExec.callCount != 2 {
		t.Errorf("expected executor to be called 2 times, got %d", mockExec.callCount)
	}
	if duration < 20*time.Millisecond {
		t.Errorf("expected queueing duration to be at least 20ms, got %v", duration)
	}
}

func TestRateLimitFilter_QueueAndRetry_Timeout(t *testing.T) {
	mockExec := &mockExecutor{}
	core.DefaultLimitExecutorFactory.Register("test_queue_timeout", mockExec)

	p := &policy.Policy{
		LimitPolicies: []*policy.LimitPolicy{
			{
				Name:      "test-queue-policy",
				Type:      "test_queue_timeout",
				MaxWaitMs: 50,
			},
		},
	}

	// 总是返回 429 错误
	mockExec.executeFunc = func() error {
		return &limiter.HTTPError{Code: http.StatusTooManyRequests, Message: "rate limit exceeded"}
	}

	f := NewRateLimitFilter(nil)
	gctx := &core.GatewayContext{
		Ctx:    context.Background(),
		Policy: p,
	}

	start := time.Now()
	err := f.OnRequest(gctx)
	duration := time.Since(start)

	if err == nil {
		t.Fatal("expected error, got nil")
	}
	httpErr, ok := err.(*limiter.HTTPError)
	if !ok || httpErr.Code != http.StatusTooManyRequests {
		t.Errorf("expected 429 error, got %v", err)
	}
	if duration < 40*time.Millisecond || duration > 100*time.Millisecond {
		t.Logf("wait duration is %v", duration)
	}
}

func TestRateLimitFilter_QueueAndRetry_ContextCancel(t *testing.T) {
	mockExec := &mockExecutor{}
	core.DefaultLimitExecutorFactory.Register("test_queue_cancel", mockExec)

	p := &policy.Policy{
		LimitPolicies: []*policy.LimitPolicy{
			{
				Name:      "test-queue-policy",
				Type:      "test_queue_cancel",
				MaxWaitMs: 200,
			},
		},
	}

	// 总是返回 429 错误
	mockExec.executeFunc = func() error {
		return &limiter.HTTPError{Code: http.StatusTooManyRequests, Message: "rate limit exceeded"}
	}

	ctx, cancel := context.WithCancel(context.Background())
	f := NewRateLimitFilter(nil)
	gctx := &core.GatewayContext{
		Ctx:    ctx,
		Policy: p,
	}

	// 10ms 后取消 context
	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()

	err := f.OnRequest(gctx)
	if err == nil {
		t.Fatal("expected context cancel error, got nil")
	}
	if err != context.Canceled {
		t.Errorf("expected context.Canceled error, got %v", err)
	}
}

type recordingRateLimitStore struct {
	core.StateStore
	incrCalls []string
	takeCalls []string
}

func (m *recordingRateLimitStore) RateLimitIncr(ctx context.Context, key string, tokens int64, window time.Duration) (int64, error) {
	m.incrCalls = append(m.incrCalls, key)
	return 1, nil
}

func (m *recordingRateLimitStore) RateLimitRefund(ctx context.Context, key string, tokens int64) error {
	return nil
}

func (m *recordingRateLimitStore) RateLimitTake(ctx context.Context, key string, tokens int64, rate int64, capacity int64, window time.Duration, now time.Time) (bool, int64, error) {
	m.takeCalls = append(m.takeCalls, key)
	return true, capacity - tokens, nil
}

func (m *recordingRateLimitStore) RateLimitAdjust(ctx context.Context, key string, tokens int64, rate int64, capacity int64, window time.Duration, now time.Time) (int64, error) {
	return 0, nil
}

func (m *recordingRateLimitStore) GetEMA(ctx context.Context, key string) (float64, error) {
	return 0, nil
}

func (m *recordingRateLimitStore) UpdateEMA(ctx context.Context, key string, actual int64, alpha float64) (float64, error) {
	return 0, nil
}

func (m *recordingRateLimitStore) SaveInteractionBinding(ctx context.Context, binding *core.InteractionBinding, ttl time.Duration) error {
	return nil
}

func (m *recordingRateLimitStore) GetInteractionBinding(ctx context.Context, interactionID string) (*core.InteractionBinding, error) {
	return nil, nil
}

func (m *recordingRateLimitStore) DeleteInteractionBinding(ctx context.Context, interactionID string) error {
	return nil
}

func (m *recordingRateLimitStore) ClaimInteractionUsageSettlement(ctx context.Context, interactionID string, ttl time.Duration) (bool, error) {
	return false, nil
}

func TestRateLimitFilter_InteractionsControlOpsSkipTokenAndCostKeepRequest(t *testing.T) {
	makePolicy := func(reqThreshold int64) *policy.Policy {
		return &policy.Policy{
			Billing: &policy.BillingPolicy{
				InputPrice:  3,
				OutputPrice: 10,
			},
			LimitPolicies: []*policy.LimitPolicy{
				{
					ID:   "lp-req",
					Name: "interactions-request-limit",
					Type: "request",
					SlidingWindows: []*policy.SlidingWindow{
						{Threshold: reqThreshold, TimeWindowInMs: 60000},
					},
				},
				{
					ID:   "lp-tok",
					Name: "interactions-token-limit",
					Type: "token",
					SlidingWindows: []*policy.SlidingWindow{
						{Threshold: 100000, TimeWindowInMs: 60000},
					},
				},
				{
					ID:   "lp-cost",
					Name: "interactions-cost-limit",
					Type: "cost",
					SlidingWindows: []*policy.SlidingWindow{
						{Threshold: 100000, TimeWindowInMs: 60000},
					},
				},
			},
		}
	}

	for _, op := range []core.InteractionOp{
		core.InteractionOpGet,
		core.InteractionOpCancel,
		core.InteractionOpDelete,
	} {
		t.Run("allows within request limit and skips token/cost for "+string(op), func(t *testing.T) {
			recStore := &recordingRateLimitStore{}
			f := NewRateLimitFilter(recStore)
			gctx := &core.GatewayContext{
				Ctx:           context.Background(),
				RequestType:   core.RequestTypeGeminiInteractions,
				InteractionOp: op,
				InteractionID: "int_1",
				UserID:        "u1",
				Model:         "gemini-2.5-flash",
				Policy:        makePolicy(10),
			}

			if err := f.OnRequest(gctx); err != nil {
				t.Fatalf("expected no error for %s, got: %v", op, err)
			}
			if len(recStore.incrCalls) != 1 {
				t.Fatalf("expected exactly 1 request rate-limit incr call for %s, got %#v", op, recStore.incrCalls)
			}
			if !strings.Contains(recStore.incrCalls[0], "lp-req") {
				t.Fatalf("expected request limit key (lp-req), got %q", recStore.incrCalls[0])
			}
			if len(recStore.takeCalls) != 0 {
				t.Fatalf("expected 0 token-bucket calls, got %#v", recStore.takeCalls)
			}
			if gctx.InputTokens != 0 {
				t.Fatalf("control op %s must not pre-estimate InputTokens, got %d", op, gctx.InputTokens)
			}
		})

		t.Run("still enforces request limit when exceeded for "+string(op), func(t *testing.T) {
			recStore := &recordingRateLimitStore{}
			f := NewRateLimitFilter(recStore)
			gctx := &core.GatewayContext{
				Ctx:           context.Background(),
				RequestType:   core.RequestTypeGeminiInteractions,
				InteractionOp: op,
				InteractionID: "int_1",
				UserID:        "u1",
				Model:         "gemini-2.5-flash",
				Policy:        makePolicy(0), // RateLimitIncr returns 1 > 0 => 429
			}

			err := f.OnRequest(gctx)
			if err == nil {
				t.Fatalf("expected 429 error when request limit exceeded for %s", op)
			}
			httpErr, ok := err.(*limiter.HTTPError)
			if !ok || httpErr.Code != http.StatusTooManyRequests {
				t.Fatalf("expected 429 *limiter.HTTPError, got %T (%v)", err, err)
			}
		})
	}

	t.Run("create still executes token and cost policies", func(t *testing.T) {
		recStore := &recordingRateLimitStore{}
		f := NewRateLimitFilter(recStore)
		gctx := &core.GatewayContext{
			Ctx:           context.Background(),
			RequestType:   core.RequestTypeGeminiInteractions,
			InteractionOp: core.InteractionOpCreate,
			UserID:        "u1",
			Model:         "gemini-2.5-flash",
			RawBody:       []byte(`{"model":"gemini-2.5-flash","input":"hello world"}`),
			Policy:        makePolicy(10),
		}

		if err := f.OnRequest(gctx); err != nil {
			t.Fatalf("expected no error for create, got: %v", err)
		}
		if len(recStore.incrCalls) != 3 {
			t.Fatalf("expected request+token+cost (3) incr calls for create, got %#v", recStore.incrCalls)
		}
		if gctx.InputTokens == 0 {
			t.Fatal("expected create to pre-estimate InputTokens for token/cost limits")
		}
	})

	t.Run("burst mode keeps request take and skips token/cost take", func(t *testing.T) {
		burst := 2.0
		p := &policy.Policy{
			Billing: &policy.BillingPolicy{InputPrice: 3, OutputPrice: 10},
			LimitPolicies: []*policy.LimitPolicy{
				{
					ID:   "lp-req-burst",
					Type: "request",
					SlidingWindows: []*policy.SlidingWindow{
						{Threshold: 10, TimeWindowInMs: 60000, BurstRatio: &burst},
					},
				},
				{
					ID:   "lp-tok-burst",
					Type: "token",
					SlidingWindows: []*policy.SlidingWindow{
						{Threshold: 1000, TimeWindowInMs: 60000, BurstRatio: &burst},
					},
				},
				{
					ID:   "lp-cost-burst",
					Type: "cost",
					SlidingWindows: []*policy.SlidingWindow{
						{Threshold: 1000, TimeWindowInMs: 60000, BurstRatio: &burst},
					},
				},
			},
		}
		recStore := &recordingRateLimitStore{}
		f := NewRateLimitFilter(recStore)
		gctx := &core.GatewayContext{
			Ctx:           context.Background(),
			RequestType:   core.RequestTypeGeminiInteractions,
			InteractionOp: core.InteractionOpGet,
			InteractionID: "int_1",
			UserID:        "u1",
			Model:         "gemini-2.5-flash",
			Policy:        p,
		}
		if err := f.OnRequest(gctx); err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if len(recStore.takeCalls) != 1 || !strings.Contains(recStore.takeCalls[0], "lp-req-burst") {
			t.Fatalf("expected only request RateLimitTake call, got %#v", recStore.takeCalls)
		}
		if len(recStore.incrCalls) != 0 || gctx.InputTokens != 0 {
			t.Fatalf("expected no incrCalls and InputTokens=0, got incr=%#v input=%d", recStore.incrCalls, gctx.InputTokens)
		}
	})
}
