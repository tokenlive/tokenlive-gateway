package store

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"strconv"
	"strings"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"

	"github.com/redis/go-redis/v9"
)

//go:embed lua/rate_limit_incr.lua
var rateLimitIncrScript string

//go:embed lua/rate_limit_refund.lua
var rateLimitRefundScript string

//go:embed lua/rate_limit_take.lua
var rateLimitTakeScript string

//go:embed lua/record_latency.lua
var recordLatencyScript string

//go:embed lua/update_ema.lua
var updateEMAScript string

//go:embed lua/claim_interaction_usage.lua
var claimInteractionUsageScript string

const (
	redisLatencyMaxSamples       = 1000
	redisLatencyKeyTTL           = 7 * 24 * time.Hour // drop latency keys idle for 7 days
	defaultInteractionBindingTTL = 7 * 24 * time.Hour
)

// RedisStateStoreConfig configures RedisStateStore.
type RedisStateStoreConfig struct {
	// KeyPrefix is the Redis key namespace (default "aigw").
	KeyPrefix string

	// LatencyMaxSamples is the max latency samples retained (default 1000).
	LatencyMaxSamples int
}

// RedisStateStore is a Redis-backed StateStore for multi-instance production.
// Uses redis.Cmdable (works with redis.Client and redis.ClusterClient).
type RedisStateStore struct {
	client redis.Cmdable
	closer io.Closer
	prefix string

	latencyMax int

	// nowFunc returns current time; overridable in tests (default time.Now).
	nowFunc func() time.Time

	rateLimitIncrScript         *redis.Script
	rateLimitRefundScript       *redis.Script
	rateLimitTakeScript         *redis.Script
	recordLatencyScript         *redis.Script
	updateEMAScript             *redis.Script
	claimInteractionUsageScript *redis.Script
}

// NewRedisStateStore creates a RedisStateStore.
// client may be *redis.Client or *redis.ClusterClient.
func NewRedisStateStore(client redis.Cmdable, cfg *RedisStateStoreConfig) *RedisStateStore {
	if cfg == nil {
		cfg = &RedisStateStoreConfig{}
	}

	prefix := strings.TrimRight(cfg.KeyPrefix, ":")
	if prefix == "" {
		prefix = "aigw"
	}
	latencyMax := cfg.LatencyMaxSamples
	if latencyMax == 0 {
		latencyMax = redisLatencyMaxSamples
	}

	// *redis.Client and *redis.ClusterClient both implement io.Closer.
	var closer io.Closer
	if c, ok := client.(io.Closer); ok {
		closer = c
	}

	return &RedisStateStore{
		client: client,
		closer: closer,
		prefix: prefix,

		latencyMax: latencyMax,
		nowFunc:    time.Now,

		rateLimitIncrScript:         redis.NewScript(rateLimitIncrScript),
		rateLimitRefundScript:       redis.NewScript(rateLimitRefundScript),
		rateLimitTakeScript:         redis.NewScript(rateLimitTakeScript),
		recordLatencyScript:         redis.NewScript(recordLatencyScript),
		updateEMAScript:             redis.NewScript(updateEMAScript),
		claimInteractionUsageScript: redis.NewScript(claimInteractionUsageScript),
	}
}

// key builds a prefixed Redis key: {prefix}:{part1}:{part2}:...
func (s *RedisStateStore) key(parts ...string) string {
	key := s.prefix
	for _, p := range parts {
		key += ":" + p
	}
	return key
}

// --- rate limit ---

// RateLimitIncr adds tokens to the key counter and returns usage in the window.
func (s *RedisStateStore) RateLimitIncr(ctx context.Context, key string, tokens int64, window time.Duration) (int64, error) {
	redisKey := s.key("rl", key)
	windowMs := window.Milliseconds()

	result, err := s.rateLimitIncrScript.Eval(ctx, s.client,
		[]string{redisKey},
		tokens, windowMs,
	).Int64()
	if err != nil {
		return 0, fmt.Errorf("redis rate limit incr: %w", err)
	}
	return result, nil
}

// RateLimitRefund refunds tokens to the key counter.
func (s *RedisStateStore) RateLimitRefund(ctx context.Context, key string, tokens int64) error {
	redisKey := s.key("rl", key)

	_, err := s.rateLimitRefundScript.Eval(ctx, s.client,
		[]string{redisKey},
		tokens,
	).Int64()
	if err != nil {
		return fmt.Errorf("redis rate limit refund: %w", err)
	}
	return nil
}

// RateLimitTake tries to consume tokens from a token bucket (smooth burst limit).
func (s *RedisStateStore) RateLimitTake(ctx context.Context, key string, tokens int64, rate int64, capacity int64, window time.Duration, now time.Time) (bool, int64, error) {
	redisKey := s.key("tb", key)
	windowMs := window.Milliseconds()
	nowMs := now.UnixMilli()

	res, err := s.rateLimitTakeScript.Eval(ctx, s.client,
		[]string{redisKey},
		tokens, float64(rate), float64(capacity), float64(windowMs), float64(nowMs),
	).Int64Slice()
	if err != nil {
		return false, 0, fmt.Errorf("redis rate limit take: %w", err)
	}

	if len(res) < 2 {
		return false, 0, fmt.Errorf("redis rate limit take invalid response: %v", res)
	}

	allowed := res[0] == 1
	remaining := res[1]
	return allowed, remaining, nil
}

// RateLimitAdjust 在准入使用的同一个令牌桶中记录已发生用量，并允许负余额。
func (s *RedisStateStore) RateLimitAdjust(ctx context.Context, key string, tokens int64, rate int64, capacity int64, window time.Duration, now time.Time) (int64, error) {
	res, err := s.rateLimitTakeScript.Eval(ctx, s.client,
		[]string{s.key("tb", key)},
		tokens, float64(rate), float64(capacity), float64(window.Milliseconds()), float64(now.UnixMilli()), 1,
	).Int64Slice()
	if err != nil {
		return 0, fmt.Errorf("redis rate limit adjust: %w", err)
	}
	if len(res) < 2 || res[0] != 1 {
		return 0, fmt.Errorf("redis rate limit adjust invalid response: %v", res)
	}
	return res[1], nil
}

// --- latency ---

// RecordLatency records a latency sample in a Redis sorted set.
// Score is timestamp (ms); member is "<latency_ns>:<rand>".
// Atomically adds the sample, sets TTL, and trims old samples.
func (s *RedisStateStore) RecordLatency(ctx context.Context, endpointID string, latency time.Duration) error {
	return s.recordLatencyTo(ctx, s.key("latency", endpointID), latency)
}

// GetAvgLatency returns average latency for endpointID within window, or 0 if none.
func (s *RedisStateStore) GetAvgLatency(ctx context.Context, endpointID string, window time.Duration) (time.Duration, error) {
	return s.getAvgLatencyFrom(ctx, s.key("latency", endpointID), window)
}

// RecordTTFT records a time-to-first-token sample on a key separate from total latency.
func (s *RedisStateStore) RecordTTFT(ctx context.Context, endpointID string, ttft time.Duration) error {
	return s.recordLatencyTo(ctx, s.key("latency_ttft", endpointID), ttft)
}

// GetAvgTTFT returns average TTFT for endpointID within window, or 0 if none.
func (s *RedisStateStore) GetAvgTTFT(ctx context.Context, endpointID string, window time.Duration) (time.Duration, error) {
	return s.getAvgLatencyFrom(ctx, s.key("latency_ttft", endpointID), window)
}

// recordLatencyTo records a sample at redisKey.
// Member format "<latency_ns>:<rand>", score is ms timestamp; Lua does ZADD+PEXPIRE+ZREMRANGEBYRANK.
func (s *RedisStateStore) recordLatencyTo(ctx context.Context, redisKey string, latency time.Duration) error {
	now := float64(s.nowFunc().UnixMilli())
	member := fmt.Sprintf("%d:%d", latency.Nanoseconds(), rand.Int63())
	ttlMs := redisLatencyKeyTTL.Milliseconds()

	_, err := s.recordLatencyScript.Eval(ctx, s.client,
		[]string{redisKey},
		now, member, s.latencyMax, ttlMs,
	).Result()
	if err != nil {
		return fmt.Errorf("redis record latency: %w", err)
	}
	return nil
}

// getAvgLatencyFrom returns average latency from redisKey within window.
func (s *RedisStateStore) getAvgLatencyFrom(ctx context.Context, redisKey string, window time.Duration) (time.Duration, error) {
	now := s.nowFunc()
	since := float64(now.Add(-window).UnixMilli())
	to := float64(now.UnixMilli())

	samples, err := s.client.ZRangeByScore(ctx, redisKey, &redis.ZRangeBy{
		Min: strconv.FormatFloat(since, 'f', 0, 64),
		Max: strconv.FormatFloat(to, 'f', 0, 64),
	}).Result()
	if err != nil {
		return 0, fmt.Errorf("redis get avg latency: %w", err)
	}

	if len(samples) == 0 {
		return 0, nil
	}

	// member format "<latency_ns>:<rand>"
	var total int64
	var valid int
	for _, member := range samples {
		idx := strings.IndexByte(member, ':')
		if idx < 0 {
			continue
		}
		ns, err := strconv.ParseInt(member[:idx], 10, 64)
		if err != nil {
			continue
		}
		total += ns
		valid++
	}

	if valid == 0 {
		return 0, nil
	}
	avg := total / int64(valid)
	return time.Duration(avg), nil
}

// UpdateEMA updates the EMA estimate in Redis and returns the new value.
func (s *RedisStateStore) UpdateEMA(ctx context.Context, key string, actual int64, alpha float64) (float64, error) {
	redisKey := s.key("ema", key)
	// 7-day TTL so idle keys are reclaimed
	ttlSec := int64(7 * 24 * 3600)
	valStr, err := s.updateEMAScript.Run(ctx, s.client, []string{redisKey}, actual, alpha, ttlSec).Text()
	if err != nil {
		return 0, err
	}
	val, err := strconv.ParseFloat(valStr, 64)
	if err != nil {
		return 0, err
	}
	return val, nil
}

// GetEMA returns the EMA estimate from Redis, or 0 if missing.
func (s *RedisStateStore) GetEMA(ctx context.Context, key string) (float64, error) {
	redisKey := s.key("ema", key)
	valStr, err := s.client.Get(ctx, redisKey).Result()
	if err == redis.Nil {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	val, err := strconv.ParseFloat(valStr, 64)
	if err != nil {
		return 0, err
	}
	return val, nil
}

// --- Gemini Interactions ---

// SaveInteractionBinding persists a Gemini interaction binding as a Redis Hash with TTL.
func (s *RedisStateStore) SaveInteractionBinding(ctx context.Context, binding *core.InteractionBinding, ttl time.Duration) error {
	if binding == nil || binding.InteractionID == "" {
		return errors.New("interaction binding and interaction_id are required")
	}
	if ttl <= 0 {
		ttl = defaultInteractionBindingTTL
	}
	createdAt := binding.CreatedAt
	if createdAt.IsZero() {
		createdAt = s.now().UTC()
	} else {
		createdAt = createdAt.UTC()
	}

	redisKey := s.key("interaction", binding.InteractionID)
	fields := map[string]any{
		"interaction_id":    binding.InteractionID,
		"endpoint_id":       binding.EndpointID,
		"provider_code":     binding.ProviderCode,
		"upstream_key_hash": binding.UpstreamKeyHash,
		"model":             binding.Model,
		"tenant":            binding.Tenant,
		"user_id":           binding.UserID,
		"api_key_hash":      binding.APIKeyHash,
		"background":        formatRedisBool(binding.Background),
		"usage_settled":     formatRedisBool(binding.UsageSettled),
		"created_at":        createdAt.Format(time.RFC3339Nano),
	}

	pipe := s.client.TxPipeline()
	pipe.HSet(ctx, redisKey, fields)
	pipe.PExpire(ctx, redisKey, ttl)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("redis save interaction binding: %w", err)
	}
	return nil
}

// GetInteractionBinding retrieves a Gemini interaction binding, returning (nil, nil) when missing or expired.
func (s *RedisStateStore) GetInteractionBinding(ctx context.Context, interactionID string) (*core.InteractionBinding, error) {
	if interactionID == "" {
		return nil, nil
	}
	redisKey := s.key("interaction", interactionID)
	vals, err := s.client.HGetAll(ctx, redisKey).Result()
	if err != nil {
		return nil, fmt.Errorf("redis get interaction binding: %w", err)
	}
	if len(vals) == 0 {
		return nil, nil
	}

	var createdAt time.Time
	if raw := vals["created_at"]; raw != "" {
		parsed, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			return nil, fmt.Errorf("redis parse interaction binding created_at: %w", err)
		}
		createdAt = parsed
	}

	return &core.InteractionBinding{
		InteractionID:   vals["interaction_id"],
		EndpointID:      vals["endpoint_id"],
		ProviderCode:    vals["provider_code"],
		UpstreamKeyHash: vals["upstream_key_hash"],
		Model:           vals["model"],
		Tenant:          vals["tenant"],
		UserID:          vals["user_id"],
		APIKeyHash:      vals["api_key_hash"],
		Background:      vals["background"] == "1",
		UsageSettled:    vals["usage_settled"] == "1",
		CreatedAt:       createdAt,
	}, nil
}

// DeleteInteractionBinding removes a Gemini interaction binding, ignoring missing keys.
func (s *RedisStateStore) DeleteInteractionBinding(ctx context.Context, interactionID string) error {
	if interactionID == "" {
		return nil
	}
	if err := s.client.Del(ctx, s.key("interaction", interactionID)).Err(); err != nil {
		return fmt.Errorf("redis delete interaction binding: %w", err)
	}
	return nil
}

// ClaimInteractionUsageSettlement atomically marks a binding's usage as settled on the first claim.
func (s *RedisStateStore) ClaimInteractionUsageSettlement(ctx context.Context, interactionID string, ttl time.Duration) (bool, error) {
	if interactionID == "" {
		return false, errors.New("interaction_id is required")
	}
	ttlMs := ttl.Milliseconds()
	if ttlMs < 0 {
		ttlMs = 0
	}
	res, err := s.claimInteractionUsageScript.Eval(ctx, s.client,
		[]string{s.key("interaction", interactionID)},
		ttlMs,
	).Int64()
	if err != nil {
		return false, fmt.Errorf("redis claim interaction usage settlement: %w", err)
	}
	return res == 1, nil
}

func formatRedisBool(v bool) string {
	if v {
		return "1"
	}
	return "0"
}

func (s *RedisStateStore) now() time.Time {
	if s.nowFunc != nil {
		return s.nowFunc()
	}
	return time.Now()
}

// Close closes the Redis connection if the client is closable.
func (s *RedisStateStore) Close() error {
	if s.closer != nil {
		return s.closer.Close()
	}
	return nil
}
