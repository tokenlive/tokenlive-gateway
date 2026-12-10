package service

import (
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/config"
	"github.com/tokenlive/tokenlive-gateway/pkg/log"
	"github.com/tokenlive/tokenlive-gateway/pkg/store"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

const testAPIKeyPepper = "api-key-test-pepper"

func testRedisAPIKeyHashKey(apiKey string) string {
	return store.RedisKeyApiKeyHash(config.HashAPIKey(apiKey, testAPIKeyPepper))
}

func getProjectRoot() string {
	_, b, _, _ := runtime.Caller(0)
	return filepath.Dir(filepath.Dir(filepath.Dir(b)))
}

func setupTestRedis(t *testing.T) (*redis.Client, *log.Logger) {
	v := config.NewConfig(filepath.Join(getProjectRoot(), "config", "local.yml"))

	rdb := redis.NewClient(&redis.Options{
		Addr:     v.GetString("data.redis.addr"),
		Password: v.GetString("data.redis.password"),
		DB:       v.GetInt("data.redis.db"),
	})

	logger := log.NewLog(v)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := rdb.Ping(ctx).Result(); err != nil {
		t.Skipf("skipping test as Redis is not reachable: %v", err)
	}

	return rdb, logger
}

func TestApiKeyService_ValidateAndCache(t *testing.T) {
	rdb, logger := setupTestRedis(t)
	defer rdb.Close()

	svc := NewApiKeyService(config.NewRedisGatewayProviderWithAPIKeyPepper(rdb, testAPIKeyPepper), logger)
	ctx := context.Background()

	testKey := "sk-test-mock-enterprise-apikey-888"
	redisKey := testRedisAPIKeyHashKey(testKey)

	// 1. 写入测试 Key 到 Redis
	_, err := rdb.HSet(ctx, redisKey, map[string]interface{}{
		"user_id":    "tenant_user_009",
		"status":     1,
		"credits":    5000,
		"rate_limit": `{"qps":10}`,
		"expires_at": 0,
	}).Result()
	if err != nil {
		t.Fatalf("failed to set test key in redis: %v", err)
	}
	defer rdb.Del(ctx, redisKey)

	// 2. 第一次查询：命中 Redis
	t.Run("first lookup (Redis query)", func(t *testing.T) {
		info, err := svc.ValidateKey(ctx, testKey)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if info.UserID != "tenant_user_009" || info.Status != 1 || info.Credits != 5000 {
			t.Errorf("unexpected fields: %+v", info)
		}
	})

	// 3. 第二次查询：应该命中 Local 二级缓存
	t.Run("second lookup (Local Cache hit)", func(t *testing.T) {
		// 先在 Redis 里修改 status（如果是直连，会查出新 status；如果是 local cache 命中，会依旧返回老值）
		rdb.HSet(ctx, redisKey, "status", 2)

		info, err := svc.ValidateKey(ctx, testKey)
		if err != nil {
			t.Fatalf("expected local cache hit, got error: %v", err)
		}
		// status 应该依然为 1，因为本地缓存还未失效
		if info.Status != 1 {
			t.Errorf("expected local cache hit (status=1), but got status=%d", info.Status)
		}

		// 恢复原状
		rdb.HSet(ctx, redisKey, "status", 1)
	})

	// 4. 测试 VerifyKey
	t.Run("VerifyKey wrapper method", func(t *testing.T) {
		userID, tenant, workspaceID, userTenant, keyID, keyHash, err := svc.VerifyKey(ctx, testKey)
		if err != nil {
			t.Fatalf("VerifyKey failed: %v", err)
		}
		if userID != "tenant_user_009" {
			t.Errorf("expected User ID 'tenant_user_009', got '%s'", userID)
		}
		if tenant != "" {
			t.Errorf("expected empty Tenant, got '%s'", tenant)
		}
		if workspaceID != "" {
			t.Errorf("expected empty WorkspaceID, got '%s'", workspaceID)
		}
		if userTenant != "" {
			t.Errorf("expected empty UserTenant, got '%s'", userTenant)
		}
		if keyID != "" {
			t.Errorf("expected empty KeyID, got '%s'", keyID)
		}
		if want := config.HashAPIKey(testKey, testAPIKeyPepper); keyHash != want {
			t.Errorf("expected KeyHash '%s', got '%s'", want, keyHash)
		}
	})

	// 4.1 测试 API Key 同时包含 user_id, tenant 且包含 workspace_id
	t.Run("API Key format with user, tenant and workspace_id", func(t *testing.T) {
		apiKey := "sk-api-key-mock-key-111"
		apiKeyRedisKey := testRedisAPIKeyHashKey(apiKey)
		_, err := rdb.HSet(ctx, apiKeyRedisKey, map[string]interface{}{
			"user_id":      "usr-portal-user",
			"tenant":       "company-a",
			"workspace_id": "ws-portal-space",
			"status":       1,
			"credits":      -1,
			"expires_at":   0,
		}).Result()
		if err != nil {
			t.Fatalf("failed to set api key in redis: %v", err)
		}
		defer rdb.Del(ctx, apiKeyRedisKey)

		info, err := svc.ValidateKey(ctx, apiKey)
		if err != nil {
			t.Fatalf("ValidateKey failed for api key: %v", err)
		}
		if info.UserID != "usr-portal-user" || info.Tenant != "company-a" || info.WorkspaceID != "ws-portal-space" {
			t.Errorf("unexpected field mapping: %+v", info)
		}
	})

	// 5. 测试 Key 被禁用
	t.Run("Key Disabled check", func(t *testing.T) {
		disabledKey := "sk-disabled-test-key-777"
		dRedisKey := testRedisAPIKeyHashKey(disabledKey)
		rdb.HSet(ctx, dRedisKey, map[string]interface{}{
			"user_id": "disabled_usr",
			"status":  2, // 禁用
		})
		defer rdb.Del(ctx, dRedisKey)

		// 第一次查，应该立刻感知到禁用
		svc.cache.Remove(disabledKey)
		_, err := svc.ValidateKey(ctx, disabledKey)
		if err == nil {
			t.Error("expected error for disabled key, got nil")
		} else {
			logger.Logger.Info("disabled key error successfully caught", zap.Error(err))
		}
	})

	// 6. 测试 Key 过期
	t.Run("Key Expired check", func(t *testing.T) {
		expiredKey := "sk-expired-test-key-666"
		eRedisKey := testRedisAPIKeyHashKey(expiredKey)
		rdb.HSet(ctx, eRedisKey, map[string]interface{}{
			"user_id":    "expired_usr",
			"status":     1,
			"expires_at": time.Now().Unix() - 100, // 已过期
		})
		defer rdb.Del(ctx, eRedisKey)

		svc.cache.Remove(expiredKey)
		_, err := svc.ValidateKey(ctx, expiredKey)
		if err == nil {
			t.Error("expected error for expired key, got nil")
		} else {
			logger.Logger.Info("expired key error successfully caught", zap.Error(err))
		}
	})

	// 7. 负向缓存测试
	t.Run("Negative Caching prevent cache penetration", func(t *testing.T) {
		nonExistKey := "sk-random-non-existent-key-99999"

		// 第一次查不存在的 Key，Redis 查不到返回错误
		_, err1 := svc.ValidateKey(ctx, nonExistKey)
		if err1 == nil {
			t.Fatal("expected error for non existent key, got nil")
		}

		// 故意清空或关闭测试连接来证明根本没有再次打到 Redis，而是立刻命中了本地负向缓存
		// 在这里，我们可以把 rdb 换成一个错误链接（比如关闭链接）
		rdb.Close()
		_, err2 := svc.ValidateKey(ctx, nonExistKey)
		if err2 == nil {
			t.Fatal("expected cached error from negative cache, got nil")
		}
		if err2.Error() != "invalid API key" {
			t.Errorf("expected negative cached 'invalid API key' error, got %v", err2)
		}
	})
}

func TestApiKeyService_PurgeCache(t *testing.T) {
	logger := &log.Logger{Logger: zap.NewNop()}
	svc := NewApiKeyService(nil, logger)

	origCache := svc.cache
	if origCache == nil {
		t.Fatal("expected non-nil cache")
	}

	// Add an entry to cache
	svc.cache.AddValid("sk-test", &ApiKeyInfo{UserID: "user-1"})
	if _, _, ok := svc.cache.Get("sk-test"); !ok {
		t.Fatal("expected cached entry")
	}

	// Purge
	svc.PurgeCache()

	// Verify entry was cleared
	if _, _, ok := svc.cache.Get("sk-test"); ok {
		t.Fatal("expected entry to be purged")
	}

	// Verify cache instance was reused (no new allocation / goroutine leak)
	if svc.cache != origCache {
		t.Fatal("expected same cache pointer to be retained to prevent ticker leaks")
	}
}

type shortKeyStubProvider struct {
	getErr    error
	getItem   *config.HTTPApiKeyItem
	deductErr error
}

func (p *shortKeyStubProvider) GetConfig(context.Context, string) (*config.GatewayConfig, error) {
	return nil, nil
}

func (p *shortKeyStubProvider) GetPolicies(context.Context, string, string, string) ([]config.HTTPPolicyItem, error) {
	return nil, nil
}

func (p *shortKeyStubProvider) GetApiKey(context.Context, string) (*config.HTTPApiKeyItem, error) {
	if p.getErr != nil {
		return nil, p.getErr
	}
	return p.getItem, nil
}

func (p *shortKeyStubProvider) GetUserModels(context.Context, string) ([]string, error) {
	return nil, nil
}

func (p *shortKeyStubProvider) GetTenantModels(context.Context, string) ([]string, error) {
	return nil, nil
}

func (p *shortKeyStubProvider) DeductCredits(context.Context, string, int64) (int64, error) {
	return 0, p.deductErr
}

func TestApiKeyService_ShortKeyLoggingNoPanic(t *testing.T) {
	cases := []struct {
		name       string
		key        string
		wantLogKey string
	}{
		{name: "empty", key: "", wantLogKey: "***"},
		{name: "three_chars", key: "bad", wantLogKey: "***"},
		{name: "exact_eight_chars", key: "12345678", wantLogKey: "***"},
		{name: "nine_chars", key: "123456789", wantLogKey: "12345678..."},
	}

	t.Run("ValidateKey_error_with_short_keys", func(t *testing.T) {
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				coreObs, logs := observer.New(zap.ErrorLevel)
				svc := NewApiKeyService(&shortKeyStubProvider{
					getErr: errors.New("key not found"),
				}, &log.Logger{Logger: zap.New(coreObs)})

				info, err := svc.ValidateKey(context.Background(), tc.key)
				if err == nil || info != nil {
					t.Fatalf("expected ValidateKey error, got info=%v err=%v", info, err)
				}
				entries := logs.All()
				if len(entries) != 1 {
					t.Fatalf("expected 1 error log entry, got %d", len(entries))
				}
				if got := entries[0].ContextMap()["key"]; got != tc.wantLogKey {
					t.Fatalf("logged key = %v, want %q", got, tc.wantLogKey)
				}
			})
		}
	})

	t.Run("DeductCredits_error_with_short_keys", func(t *testing.T) {
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				coreObs, logs := observer.New(zap.ErrorLevel)
				svc := NewApiKeyService(&shortKeyStubProvider{
					getItem: &config.HTTPApiKeyItem{
						UserID:  "usr_short",
						Status:  1,
						Credits: 100,
					},
					deductErr: errors.New("redis unavailable"),
				}, &log.Logger{Logger: zap.New(coreObs)})

				_, err := svc.DeductCredits(context.Background(), tc.key, 10)
				if err == nil {
					t.Fatal("expected DeductCredits error, got nil")
				}
				entries := logs.All()
				if len(entries) != 1 {
					t.Fatalf("expected 1 error log entry, got %d", len(entries))
				}
				if got := entries[0].ContextMap()["api_key"]; got != tc.wantLogKey {
					t.Fatalf("logged api_key = %v, want %q", got, tc.wantLogKey)
				}
			})
		}
	})
}
