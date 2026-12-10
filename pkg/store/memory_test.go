package store

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMemoryStateStore_ImplementsInterface(t *testing.T) {
	var _ core.StateStore = (*MemoryStateStore)(nil)
	var _ core.StateStore = NewMemoryStateStore()
}

// ==================== 限流 ====================

func TestRateLimitIncr_Basic(t *testing.T) {
	s := NewMemoryStateStore()
	ctx := context.Background()

	current, err := s.RateLimitIncr(ctx, "user:1", 100, time.Minute)
	require.NoError(t, err)
	assert.Equal(t, int64(100), current)

	current, err = s.RateLimitIncr(ctx, "user:1", 200, time.Minute)
	require.NoError(t, err)
	assert.Equal(t, int64(300), current)
}

func TestRateLimitIncr_LargeValues(t *testing.T) {
	s := NewMemoryStateStore()
	ctx := context.Background()

	current, err := s.RateLimitIncr(ctx, "user:1", 100000, time.Minute)
	require.NoError(t, err)
	assert.Equal(t, int64(100000), current)

	current, err = s.RateLimitIncr(ctx, "user:1", 1, time.Minute)
	require.NoError(t, err)
	assert.Equal(t, int64(100001), current)
}

func TestRateLimitIncr_WindowReset(t *testing.T) {
	s := NewMemoryStateStore()
	ctx := context.Background()

	// 使用极短窗口
	current, err := s.RateLimitIncr(ctx, "user:1", 5000, 50*time.Millisecond)
	require.NoError(t, err)
	assert.Equal(t, int64(5000), current)

	// 等待窗口重置
	time.Sleep(60 * time.Millisecond)

	current, err = s.RateLimitIncr(ctx, "user:1", 100, 50*time.Millisecond)
	require.NoError(t, err)
	assert.Equal(t, int64(100), current)
}

func TestRateLimitRefund(t *testing.T) {
	s := NewMemoryStateStore()
	ctx := context.Background()

	_, err := s.RateLimitIncr(ctx, "user:1", 500, time.Minute)
	require.NoError(t, err)

	err = s.RateLimitRefund(ctx, "user:1", 200)
	require.NoError(t, err)

	// 再次增加，应该能反映出退还后的已扣量
	current, err := s.RateLimitIncr(ctx, "user:1", 0, time.Minute)
	require.NoError(t, err)
	assert.Equal(t, int64(300), current) // 500 - 200 = 300
}

func TestRateLimitRefund_NegativeClamp(t *testing.T) {
	s := NewMemoryStateStore()
	ctx := context.Background()

	// 没有消耗就退还，count 应保持为 0
	err := s.RateLimitRefund(ctx, "user:1", 100)
	require.NoError(t, err)

	current, err := s.RateLimitIncr(ctx, "user:1", 0, time.Minute)
	require.NoError(t, err)
	assert.Equal(t, int64(0), current)
}

func TestRateLimitIncr_DifferentKeys(t *testing.T) {
	s := NewMemoryStateStore()
	ctx := context.Background()

	_, err := s.RateLimitIncr(ctx, "user:1", 500, time.Minute)
	require.NoError(t, err)

	_, err = s.RateLimitIncr(ctx, "user:2", 300, time.Minute)
	require.NoError(t, err)

	// 各自独立
	r1, _ := s.RateLimitIncr(ctx, "user:1", 0, time.Minute)
	r2, _ := s.RateLimitIncr(ctx, "user:2", 0, time.Minute)
	assert.Equal(t, int64(500), r1)
	assert.Equal(t, int64(300), r2)
}

// ==================== 延迟统计 ====================

func TestLatency_RecordAndGetAvg(t *testing.T) {
	s := NewMemoryStateStore()
	ctx := context.Background()

	s.RecordLatency(ctx, "ep:1", 100*time.Millisecond)
	s.RecordLatency(ctx, "ep:1", 200*time.Millisecond)
	s.RecordLatency(ctx, "ep:1", 300*time.Millisecond)

	avg, err := s.GetAvgLatency(ctx, "ep:1", time.Hour)
	require.NoError(t, err)
	assert.Equal(t, 200*time.Millisecond, avg) // (100+200+300)/3
}

func TestLatency_WindowFiltering(t *testing.T) {
	s := NewMemoryStateStore()
	ctx := context.Background()

	// 直接注入旧样本
	r := s.getOrCreateLatencyRing(s.latencies, "ep:1")
	r.add(1*time.Second, time.Now().Add(-2*time.Hour))
	r.add(100*time.Millisecond, time.Now())

	// 1 小时窗口内只有 100ms
	avg, err := s.GetAvgLatency(ctx, "ep:1", time.Hour)
	require.NoError(t, err)
	assert.Equal(t, 100*time.Millisecond, avg)
}

func TestLatency_Empty(t *testing.T) {
	s := NewMemoryStateStore()
	ctx := context.Background()

	avg, err := s.GetAvgLatency(ctx, "ep:nonexistent", time.Hour)
	require.NoError(t, err)
	assert.Equal(t, time.Duration(0), avg)
}

func TestLatency_RingBufferOverflow(t *testing.T) {
	s := NewMemoryStateStore()
	ctx := context.Background()

	// 写入超过容量的样本
	for i := 0; i < latencyRingCapacity+100; i++ {
		s.RecordLatency(ctx, "ep:1", time.Duration(i)*time.Millisecond)
	}

	// 环形缓冲区应只保留最新的 latencyRingCapacity 个样本
	r := s.latencies["ep:1"]
	r.mu.Lock()
	assert.Equal(t, latencyRingCapacity, r.count)
	r.mu.Unlock()

	// 平均值应该在合理范围内
	avg, err := s.GetAvgLatency(ctx, "ep:1", time.Hour)
	require.NoError(t, err)
	// 最新的 1000 个样本：100ms ~ 1099ms，平均 ~600ms
	assert.Greater(t, avg, time.Duration(0))
}

func TestLatency_DifferentEndpoints(t *testing.T) {
	s := NewMemoryStateStore()
	ctx := context.Background()

	s.RecordLatency(ctx, "ep:1", 100*time.Millisecond)
	s.RecordLatency(ctx, "ep:2", 500*time.Millisecond)

	avg1, _ := s.GetAvgLatency(ctx, "ep:1", time.Hour)
	avg2, _ := s.GetAvgLatency(ctx, "ep:2", time.Hour)
	assert.Equal(t, 100*time.Millisecond, avg1)
	assert.Equal(t, 500*time.Millisecond, avg2)
}

// ==================== Close ====================

func TestClose(t *testing.T) {
	s := NewMemoryStateStore()
	err := s.Close()
	assert.NoError(t, err)
}

// ==================== 并发压力测试 ====================

func TestRateLimitIncr_Concurrent(t *testing.T) {
	s := NewMemoryStateStore()
	ctx := context.Background()

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.RateLimitIncr(ctx, "user:1", 1, time.Minute)
		}()
	}
	wg.Wait()

	current, err := s.RateLimitIncr(ctx, "user:1", 0, time.Minute)
	require.NoError(t, err)
	assert.Equal(t, int64(100), current)
}

// ==================== EMA (指数移动平均) ====================

func TestEMA_Basic(t *testing.T) {
	s := NewMemoryStateStore()
	ctx := context.Background()

	key := "test:ema"

	// 1. 获取不存在的 EMA，应为 0
	val, err := s.GetEMA(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, float64(0), val)

	// 2. 第一次更新，由于无旧值，EMA 应直接等于本次 actual 值
	val, err = s.UpdateEMA(ctx, key, 100, 0.1)
	require.NoError(t, err)
	assert.Equal(t, float64(100), val)

	// 3. 第二次更新：actual = 200, alpha = 0.1
	// 期望：200 * 0.1 + 100 * 0.9 = 110
	val, err = s.UpdateEMA(ctx, key, 200, 0.1)
	require.NoError(t, err)
	assert.Equal(t, float64(110), val)

	// 4. 获取当前最新的 EMA
	val, err = s.GetEMA(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, float64(110), val)
}

func TestEMA_Concurrent(t *testing.T) {
	s := NewMemoryStateStore()
	ctx := context.Background()

	var wg sync.WaitGroup
	key := "concurrent:ema"

	// 注入初始值
	_, _ = s.UpdateEMA(ctx, key, 100, 0.1)

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(val int) {
			defer wg.Done()
			_, _ = s.UpdateEMA(ctx, key, int64(val), 0.1)
			_, _ = s.GetEMA(ctx, key)
		}(i)
	}
	wg.Wait()

	finalVal, err := s.GetEMA(ctx, key)
	require.NoError(t, err)
	assert.Greater(t, finalVal, float64(0))
}

// ==================== TTFT 独立序列 ====================

func TestTTFT_Basic(t *testing.T) {
	s := NewMemoryStateStore()
	ctx := context.Background()

	epID := "ep:ttft"
	s.RecordTTFT(ctx, epID, 100*time.Millisecond)
	s.RecordTTFT(ctx, epID, 200*time.Millisecond)
	s.RecordTTFT(ctx, epID, 300*time.Millisecond)

	// TTFT 平均 200ms
	avg, err := s.GetAvgTTFT(ctx, epID, time.Hour)
	require.NoError(t, err)
	assert.Equal(t, 200*time.Millisecond, avg)

	// TTFT 序列与 total 序列独立:互不污染
	s.RecordLatency(ctx, epID, 1*time.Second) // total 写入大值
	avgTTFT, _ := s.GetAvgTTFT(ctx, epID, time.Hour)
	avgTotal, _ := s.GetAvgLatency(ctx, epID, time.Hour)
	assert.Equal(t, 200*time.Millisecond, avgTTFT) // TTFT 未变
	assert.Equal(t, 1*time.Second, avgTotal)       // total 独立
}

func TestTTFT_Empty(t *testing.T) {
	s := NewMemoryStateStore()
	ctx := context.Background()

	avg, err := s.GetAvgTTFT(ctx, "ep:nonexistent", time.Hour)
	require.NoError(t, err)
	assert.Equal(t, time.Duration(0), avg)
}

// ==================== Gemini Interactions 绑定 ====================

func TestMemory_InteractionBindingLifecycleAndConcurrentClaim(t *testing.T) {
	s := NewMemoryStateStore()
	defer s.Close()
	ctx := context.Background()

	createdAt := time.Date(2026, 12, 10, 8, 30, 0, 123456789, time.UTC)
	b := &core.InteractionBinding{
		InteractionID:   "int_1",
		EndpointID:      "ep_1",
		ProviderCode:    "gemini",
		UpstreamKeyHash: "khash_upstream_sha256",
		Model:           "gemini-2.5-flash",
		Tenant:          "t1",
		UserID:          "u1",
		APIKeyHash:      "khash_client_sha256",
		Background:      true,
		UsageSettled:    false,
		CreatedAt:       createdAt,
	}
	require.NoError(t, s.SaveInteractionBinding(ctx, b, time.Minute))

	// 修改入参不应影响存储内容
	b.EndpointID = "ep_mutated_after_save"
	b.UsageSettled = true

	got, err := s.GetInteractionBinding(ctx, "int_1")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "int_1", got.InteractionID)
	assert.Equal(t, "ep_1", got.EndpointID)
	assert.Equal(t, "gemini", got.ProviderCode)
	assert.Equal(t, "khash_upstream_sha256", got.UpstreamKeyHash)
	assert.Equal(t, "gemini-2.5-flash", got.Model)
	assert.Equal(t, "t1", got.Tenant)
	assert.Equal(t, "u1", got.UserID)
	assert.Equal(t, "khash_client_sha256", got.APIKeyHash)
	assert.True(t, got.Background)
	assert.False(t, got.UsageSettled)
	assert.True(t, createdAt.Equal(got.CreatedAt))

	// 返回值必须为防御性拷贝，修改返回结构体不影响存储状态
	got.EndpointID = "ep_mutated_from_get"
	got.UsageSettled = true
	gotAgain, err := s.GetInteractionBinding(ctx, "int_1")
	require.NoError(t, err)
	require.NotNil(t, gotAgain)
	assert.Equal(t, "ep_1", gotAgain.EndpointID)
	assert.False(t, gotAgain.UsageSettled)

	// 并发 16 协程抢占，必须且仅 1 个返回 true
	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			claimed, cerr := s.ClaimInteractionUsageSettlement(ctx, "int_1", time.Minute)
			require.NoError(t, cerr)
			if claimed {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()
	require.Equal(t, int32(1), wins.Load())

	afterClaim, err := s.GetInteractionBinding(ctx, "int_1")
	require.NoError(t, err)
	require.NotNil(t, afterClaim)
	assert.True(t, afterClaim.UsageSettled)

	// 不存在的 ID：Claim 返回 false, nil；Get 返回 nil, nil
	missingClaim, err := s.ClaimInteractionUsageSettlement(ctx, "int_missing", time.Minute)
	require.NoError(t, err)
	assert.False(t, missingClaim)
	missingGet, err := s.GetInteractionBinding(ctx, "int_missing")
	require.NoError(t, err)
	assert.Nil(t, missingGet)

	// 删除后 Get 返回 nil, nil
	require.NoError(t, s.DeleteInteractionBinding(ctx, "int_1"))
	deletedGet, err := s.GetInteractionBinding(ctx, "int_1")
	require.NoError(t, err)
	assert.Nil(t, deletedGet)
}

func TestMemory_InteractionBindingTTLExpiry(t *testing.T) {
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	s := NewMemoryStateStore()
	s.nowFunc = func() time.Time { return now }
	defer s.Close()
	ctx := context.Background()

	require.NoError(t, s.SaveInteractionBinding(ctx, &core.InteractionBinding{
		InteractionID: "int_ttl",
		EndpointID:    "ep_1",
		ProviderCode:  "gemini",
		Model:         "gemini-2.5-flash",
	}, time.Minute))

	got, err := s.GetInteractionBinding(ctx, "int_ttl")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.True(t, now.Equal(got.CreatedAt))

	// 推进时间越过 TTL
	now = now.Add(time.Minute + time.Second)

	gotExpired, err := s.GetInteractionBinding(ctx, "int_ttl")
	require.NoError(t, err)
	assert.Nil(t, gotExpired)

	claimedExpired, err := s.ClaimInteractionUsageSettlement(ctx, "int_ttl", time.Minute)
	require.NoError(t, err)
	assert.False(t, claimedExpired)

	s.mu.RLock()
	_, exists := s.interactions["int_ttl"]
	s.mu.RUnlock()
	assert.False(t, exists, "expired interaction binding should be evicted")

	// 默认 TTL（<=0）应为 7 天，Claim 时不应延长已有 TTL
	require.NoError(t, s.SaveInteractionBinding(ctx, &core.InteractionBinding{
		InteractionID: "int_default_ttl",
		EndpointID:    "ep_1",
	}, 0))
	s.mu.RLock()
	defaultEntry := s.interactions["int_default_ttl"]
	s.mu.RUnlock()
	assert.Equal(t, now.Add(7*24*time.Hour), defaultEntry.expiresAt)

	claimed, err := s.ClaimInteractionUsageSettlement(ctx, "int_default_ttl", 30*24*time.Hour)
	require.NoError(t, err)
	assert.True(t, claimed)
	s.mu.RLock()
	afterClaimEntry := s.interactions["int_default_ttl"]
	s.mu.RUnlock()
	assert.Equal(t, now.Add(7*24*time.Hour), afterClaimEntry.expiresAt)

	// 写入新条目时顺带清理过期条目
	require.NoError(t, s.SaveInteractionBinding(ctx, &core.InteractionBinding{
		InteractionID: "int_short",
		EndpointID:    "ep_1",
	}, 10*time.Second))
	now = now.Add(11 * time.Second)
	require.NoError(t, s.SaveInteractionBinding(ctx, &core.InteractionBinding{
		InteractionID: "int_fresh",
		EndpointID:    "ep_1",
	}, time.Minute))
	s.mu.RLock()
	_, shortExists := s.interactions["int_short"]
	s.mu.RUnlock()
	assert.False(t, shortExists, "expired interaction should be purged on subsequent write")
}

func TestMemory_InteractionBindingEdgeCases(t *testing.T) {
	ctx := context.Background()

	// 零值 &MemoryStateStore{}（未通过 NewMemoryStateStore 构造）应安全可用
	s := &MemoryStateStore{}
	require.Error(t, s.SaveInteractionBinding(ctx, nil, time.Minute))
	require.Error(t, s.SaveInteractionBinding(ctx, &core.InteractionBinding{}, time.Minute))

	claimed, err := s.ClaimInteractionUsageSettlement(ctx, "", time.Minute)
	require.Error(t, err)
	assert.False(t, claimed)

	gotEmpty, err := s.GetInteractionBinding(ctx, "")
	require.NoError(t, err)
	assert.Nil(t, gotEmpty)
	require.NoError(t, s.DeleteInteractionBinding(ctx, ""))

	require.NoError(t, s.SaveInteractionBinding(ctx, &core.InteractionBinding{
		InteractionID: "int_zero_val",
		EndpointID:    "ep_1",
	}, time.Minute))
	claimed, err = s.ClaimInteractionUsageSettlement(ctx, "int_zero_val", time.Minute)
	require.NoError(t, err)
	assert.True(t, claimed)
}
