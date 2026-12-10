package limiter

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/policy"
)

type mockCostStore struct {
	core.StateStore

	incrKey    string
	incrTokens int64
	incrWindow time.Duration
	incrVal    int64
	incrErr    error

	refundKey    string
	refundTokens int64
}

func (m *mockCostStore) RateLimitIncr(ctx context.Context, key string, tokens int64, window time.Duration) (int64, error) {
	m.incrKey = key
	m.incrTokens = tokens
	m.incrWindow = window
	return m.incrVal, m.incrErr
}

func (m *mockCostStore) RateLimitRefund(ctx context.Context, key string, tokens int64) error {
	m.refundKey = key
	m.refundTokens = tokens
	return nil
}

func (m *mockCostStore) RateLimitAdjust(ctx context.Context, key string, tokens int64, rate int64, capacity int64, window time.Duration, now time.Time) (int64, error) {
	return m.StateStore.RateLimitAdjust(ctx, key, tokens, rate, capacity, window, now)
}

func (m *mockCostStore) GetEMA(ctx context.Context, key string) (float64, error) {
	return 0, nil
}

func (m *mockCostStore) UpdateEMA(ctx context.Context, key string, actual int64, alpha float64) (float64, error) {
	return 0, nil
}

func (m *mockCostStore) SaveInteractionBinding(ctx context.Context, binding *core.InteractionBinding, ttl time.Duration) error {
	if m.StateStore != nil {
		return m.StateStore.SaveInteractionBinding(ctx, binding, ttl)
	}
	return nil
}

func (m *mockCostStore) GetInteractionBinding(ctx context.Context, interactionID string) (*core.InteractionBinding, error) {
	if m.StateStore != nil {
		return m.StateStore.GetInteractionBinding(ctx, interactionID)
	}
	return nil, nil
}

func (m *mockCostStore) DeleteInteractionBinding(ctx context.Context, interactionID string) error {
	if m.StateStore != nil {
		return m.StateStore.DeleteInteractionBinding(ctx, interactionID)
	}
	return nil
}

func (m *mockCostStore) ClaimInteractionUsageSettlement(ctx context.Context, interactionID string, ttl time.Duration) (bool, error) {
	if m.StateStore != nil {
		return m.StateStore.ClaimInteractionUsageSettlement(ctx, interactionID, ttl)
	}
	return false, nil
}

func TestCostLimitExecutor_Execute(t *testing.T) {
	lp := &policy.LimitPolicy{
		Name: "cost-limit-policy",
		Type: "cost",
		SlidingWindows: []*policy.SlidingWindow{
			{Threshold: 100, TimeWindowInMs: 60000}, // Threshold: 100厘
		},
	}

	p := &policy.Policy{
		Billing: &policy.BillingPolicy{
			InputPrice:  5.0,  // 5 元/百万 Tokens
			OutputPrice: 10.0, // 10 元/百万 Tokens
		},
	}

	gctx := &core.GatewayContext{
		UserID:  "user-123",
		Model:   "gpt-4",
		RawBody: []byte("12345678901234567890"), // 20 bytes -> default estimate = 5 tokens
		Policy:  p,
	}

	// estimatedInputTokens = 20/4 = 5, estimatedOutputTokens = 200 (EMA default)
	// estimateCost = (5*5.0 + 200*10.0) / 1000.0 = (25+2000)/1000 = 2.025 厘 -> int64 = 2
	expectedCost := int64(2)

	t.Run("Within limit", func(t *testing.T) {
		mock := &mockCostStore{
			incrVal: 50, // 新逻辑下，incrVal 直接是已消耗值 current = 50 <= 100。OK
		}

		executor := NewCostLimitExecutor(mock)
		err := executor.Execute(context.Background(), gctx, lp)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		if mock.incrKey != "user-123:gpt-4:cost-limit-policy:1m0s" {
			t.Errorf("unexpected incr key: %s", mock.incrKey)
		}
		if mock.incrTokens != expectedCost {
			t.Errorf("expected incr %d tokens (cost), got %d", expectedCost, mock.incrTokens)
		}
	})

	t.Run("Exceeded limit", func(t *testing.T) {
		mock := &mockCostStore{
			incrVal: 150, // 新逻辑下，incrVal 直接是已消耗值 current = 150 > 100。Over limit!
		}

		executor := NewCostLimitExecutor(mock)
		err := executor.Execute(context.Background(), gctx, lp)
		if err == nil {
			t.Fatal("expected error, got nil")
		}

		httpErr, ok := err.(*HTTPError)
		if !ok || httpErr.Code != http.StatusTooManyRequests {
			t.Errorf("expected TooManyRequests HTTPError, got %+v", err)
		}

		// Verify Refund was triggered
		if mock.refundTokens != expectedCost {
			t.Errorf("expected refund %d tokens, got %d", expectedCost, mock.refundTokens)
		}
	})
}
