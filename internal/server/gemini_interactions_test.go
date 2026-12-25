package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/tokenlive/tokenlive-gateway/internal/bootstrap"
	"github.com/tokenlive/tokenlive-gateway/internal/handler"
	"github.com/tokenlive/tokenlive-gateway/internal/router"
	"github.com/tokenlive/tokenlive-gateway/internal/service"
	"github.com/tokenlive/tokenlive-gateway/pkg/config"
	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/log"
	"github.com/tokenlive/tokenlive-gateway/pkg/policy"
	httpserver "github.com/tokenlive/tokenlive-gateway/pkg/server/http"
	"github.com/tokenlive/tokenlive-gateway/pkg/store"
)

const interactionsTestPepper = "gemini-interactions-e2e-pepper"

type recordedUpstreamReq struct {
	Method  string
	Path    string
	Query   url.Values
	Headers http.Header
	Body    []byte
}

type mockGeminiUpstream struct {
	server  *httptest.Server
	mu      sync.Mutex
	handler func(w http.ResponseWriter, r *http.Request, body []byte)
	reqs    []recordedUpstreamReq
}

func newMockGeminiUpstream(t *testing.T, expectedAPIKey string) *mockGeminiUpstream {
	t.Helper()
	m := &mockGeminiUpstream{}
	m.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		assert.Equal(t, expectedAPIKey, r.Header.Get("x-goog-api-key"))

		m.mu.Lock()
		m.reqs = append(m.reqs, recordedUpstreamReq{
			Method:  r.Method,
			Path:    r.URL.Path,
			Query:   r.URL.Query(),
			Headers: r.Header.Clone(),
			Body:    append([]byte(nil), body...),
		})
		h := m.handler
		m.mu.Unlock()

		if h == nil {
			http.NotFound(w, r)
			return
		}
		h(w, r, body)
	}))
	t.Cleanup(m.server.Close)
	return m
}

func (m *mockGeminiUpstream) setHandler(fn func(w http.ResponseWriter, r *http.Request, body []byte)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.handler = fn
}

func (m *mockGeminiUpstream) requests() []recordedUpstreamReq {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]recordedUpstreamReq, len(m.reqs))
	copy(out, m.reqs)
	return out
}

func (m *mockGeminiUpstream) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.reqs)
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type interactionsHarness struct {
	t           *testing.T
	redisServer *miniredis.Miniredis
	redisClient *redis.Client
	engine      *core.Engine
	policySvc   *service.PolicyService
	server      *httpserver.Server
	upstreamA   *mockGeminiUpstream
	upstreamB   *mockGeminiUpstream
	logs        *observer.ObservedLogs
	accessLog   *syncBuffer
}

func newInteractionsHarness(t *testing.T, stateStoreMode string) *interactionsHarness {
	t.Helper()
	t.Setenv("ADMIN_SERVER_URL", "")
	t.Setenv("GATEWAY_SYNC_TOKEN", "")

	oldMode, oldWriter := gin.Mode(), gin.DefaultWriter
	accessLog := &syncBuffer{}
	gin.SetMode(gin.TestMode)
	gin.DefaultWriter = accessLog
	t.Cleanup(func() {
		gin.SetMode(oldMode)
		gin.DefaultWriter = oldWriter
	})

	redisServer := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	upstreamA := newMockGeminiUpstream(t, "key-a")
	upstreamB := newMockGeminiUpstream(t, "key-b")

	observedCore, logs := observer.New(zap.InfoLevel)
	logger := &log.Logger{Logger: zap.New(observedCore)}

	cfg := viper.New()
	cfg.Set("gateway.config_source", "redis")
	cfg.Set("gateway.state_store", stateStoreMode)
	cfg.Set("llm.enable_auth", true)
	cfg.Set("llm.api_key_pepper", interactionsTestPepper)
	cfg.Set("models", map[string]any{})

	provider := config.NewRedisGatewayProviderWithAPIKeyPepper(client, interactionsTestPepper)
	keys := service.NewApiKeyService(provider, logger)
	models := service.NewModelService(client, logger, cfg)
	manager, err := bootstrap.NewGatewayConfigManager(cfg, logger, client)
	require.NoError(t, err)
	engine, policySvc, cleanup, err := bootstrap.NewGatewayEngine(cfg, logger, models, keys, manager, client, nil, provider, nil)
	require.NoError(t, err)
	t.Cleanup(cleanup)

	srv := NewHTTPServer(router.RouterDeps{
		Logger:        logger,
		Config:        cfg,
		ApiKeyService: keys,
		LLMHandler:    handler.NewLLMHandler(engine, models, manager, service.NewAliasService(client, logger, manager)),
	})

	return &interactionsHarness{
		t:           t,
		redisServer: redisServer,
		redisClient: client,
		engine:      engine,
		policySvc:   policySvc,
		server:      srv,
		upstreamA:   upstreamA,
		upstreamB:   upstreamB,
		logs:        logs,
		accessLog:   accessLog,
	}
}

func (h *interactionsHarness) seedAPIKey(apiKey, userID, tenant string, credits int64) {
	h.t.Helper()
	h.redisServer.HSet(store.RedisKeyApiKeyHash(config.HashAPIKey(apiKey, interactionsTestPepper)),
		"user_id", userID,
		"tenant", tenant,
		"status", "1",
		"credits", strconv.FormatInt(credits, 10),
		"expires_at", "0",
	)
}

func (h *interactionsHarness) seedTenantModel(tenant, model string, endpointIDs ...string) {
	h.t.Helper()
	_, err := h.redisServer.SAdd("aigw:tenant:"+tenant+":models", model)
	require.NoError(h.t, err)
	if len(endpointIDs) > 0 {
		_, err = h.redisServer.SAdd(store.RedisKeyTenantEndpoints(tenant, model), endpointIDs...)
		require.NoError(h.t, err)
	}
}

func (h *interactionsHarness) seedEndpoints(model string, eps ...config.ResolvedEndpoint) {
	h.t.Helper()
	raw, err := json.Marshal(eps)
	require.NoError(h.t, err)
	require.NoError(h.t, h.redisServer.Set(store.RedisKeyConfigEndpoints(model), string(raw)))
}

func (h *interactionsHarness) seedAlias(alias, model string) {
	h.t.Helper()
	require.NoError(h.t, h.redisServer.Set(store.RedisKeyAlias(alias), model))
	_, err := h.redisServer.SAdd(store.RedisKeyModelAliases(model), alias)
	require.NoError(h.t, err)
}

func (h *interactionsHarness) seedModelPolicy(model string, pol *policy.Policy, billing *policy.BillingPolicy) {
	h.t.Helper()
	key := "aigw:policies:model:" + model
	if pol != nil {
		raw, err := json.Marshal(pol)
		require.NoError(h.t, err)
		h.redisServer.HSet(key, "*", string(raw))
	}
	if billing != nil {
		raw, err := json.Marshal(billing)
		require.NoError(h.t, err)
		h.redisServer.HSet(key, "*:billing", string(raw))
	}
}

func (h *interactionsHarness) getCredits(apiKey string) int64 {
	h.t.Helper()
	raw := h.redisServer.HGet(store.RedisKeyApiKeyHash(config.HashAPIKey(apiKey, interactionsTestPepper)), "credits")
	val, err := strconv.ParseInt(raw, 10, 64)
	require.NoError(h.t, err)
	return val
}

func (h *interactionsHarness) do(method, path, apiKeyHeader, body string) *httptest.ResponseRecorder {
	h.t.Helper()
	var bodyReader io.Reader
	if body != "" {
		bodyReader = strings.NewReader(body)
	}
	r := httptest.NewRequest(method, path, bodyReader)
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	if apiKeyHeader != "" {
		r.Header.Set("x-goog-api-key", apiKeyHeader)
	}
	w := httptest.NewRecorder()
	h.server.ServeHTTP(w, r)
	return w
}

func (h *interactionsHarness) assertNoKeyInLogs(keys ...string) {
	h.t.Helper()
	for _, key := range keys {
		require.NotContains(h.t, h.accessLog.String(), key)
		for _, entry := range h.logs.All() {
			fields, err := json.Marshal(entry.ContextMap())
			require.NoError(h.t, err)
			require.NotContains(h.t, string(fields), key)
			require.NotContains(h.t, entry.Message, key)
		}
	}
}

func assertInteractionsErrorJSON(t *testing.T, w *httptest.ResponseRecorder, wantCode int, wantStatus string) {
	t.Helper()
	require.Equal(t, wantCode, w.Code, w.Body.String())
	var resp struct {
		Error struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
			Status  string `json:"status"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp), w.Body.String())
	require.Equal(t, wantCode, resp.Error.Code)
	require.Equal(t, wantStatus, resp.Error.Status)
	require.NotEmpty(t, resp.Error.Message)
}

func (h *interactionsHarness) completedAccessLogsSince(since int) ([]observer.LoggedEntry, int) {
	all := h.logs.FilterMessage("request completed").All()
	if since > len(all) {
		since = len(all)
	}
	return all[since:], len(all)
}

func assertAccessLogUsage(t *testing.T, entry observer.LoggedEntry, wantIn, wantOut, wantCached int64, wantCost float64) {
	t.Helper()
	fields := entry.ContextMap()
	require.Equal(t, wantIn, fields["input_tokens"], "input_tokens")
	require.Equal(t, wantOut, fields["output_tokens"], "output_tokens")
	require.Equal(t, wantCached, fields["cached_tokens"], "cached_tokens")
	require.InDelta(t, wantCost, fields["cost"], 1e-9, "cost")
}

func TestGeminiInteractions(t *testing.T) {
	t.Run("full_lifecycle_auth_and_backward_compatibility", func(t *testing.T) {
		h := newInteractionsHarness(t, "memory")

		const (
			model   = "gemini-legacy-compat"
			tenant  = "tenant-compat"
			apiKey  = "tl_live_interactions_compat_key"
			realMod = "legacy-neon-real"
		)
		h.seedAPIKey(apiKey, "user-compat", tenant, 10000)
		h.seedTenantModel(tenant, model, "ep-legacy-a")
		h.seedModelPolicy(model, nil, &policy.BillingPolicy{
			InputPrice:  1.0,
			OutputPrice: 2.0,
			CachedPrice: 0.5,
		})
		// Backward compatibility: endpoint declares ONLY gemini_generate_content (no gemini_interactions).
		h.seedEndpoints(model, config.ResolvedEndpoint{
			ID:               "ep-legacy-a",
			URL:              h.upstreamA.server.URL + "/v1beta",
			RealModel:        realMod,
			ProviderName:     "google-a",
			ProviderCode:     "google",
			ProviderProtocol: "gemini",
			RequestTypes:     []string{"gemini_generate_content"},
			APIKey:           "key-a",
			Priority:         0,
			Weight:           1,
			Timeout:          2000,
		})

		var deleteStatus atomic.Int32
		deleteStatus.Store(http.StatusOK)

		h.upstreamA.setHandler(func(w http.ResponseWriter, r *http.Request, body []byte) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1beta/interactions":
				var payload map[string]any
				if assert.NoError(t, json.Unmarshal(body, &payload)) {
					assert.Equal(t, realMod, payload["model"])
				}

				id := "int_v1_compat"
				if storeFlag, ok := payload["store"].(bool); ok && !storeFlag {
					id = "int_nostore_compat"
				} else if payload["input"] == "for-v1beta" {
					id = "int_v1beta_compat"
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"id":%q,"status":"completed","outputs":[{"type":"text","text":"ok"}],"usage":{"total_input_tokens":10,"total_output_tokens":5}}`, id)

			case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1beta/interactions/"):
				assert.Empty(t, r.URL.Query().Get("key"))
				id := strings.TrimPrefix(r.URL.Path, "/v1beta/interactions/")
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"id":%q,"status":"completed","outputs":[{"type":"text","text":"fetched"}],"usage":{"total_input_tokens":10,"total_output_tokens":5}}`, id)

			case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/cancel"):
				id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1beta/interactions/"), "/cancel")
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"id":%q,"status":"cancelled"}`, id)

			case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1beta/interactions/"):
				code := int(deleteStatus.Load())
				if code == http.StatusNoContent {
					w.WriteHeader(http.StatusNoContent)
					return
				}
				w.WriteHeader(http.StatusOK)

			default:
				http.NotFound(w, r)
			}
		})

		// Auth failure checks (including short keys <= 8 chars and conflicting api_key query param).
		require.Equal(t, http.StatusUnauthorized, h.do(http.MethodPost, "/v1/interactions", "", `{"model":"gemini-legacy-compat","input":"hi"}`).Code)
		require.Equal(t, http.StatusUnauthorized, h.do(http.MethodPost, "/v1beta/interactions?key=wrong-key", "", `{"model":"gemini-legacy-compat","input":"hi"}`).Code)
		require.Equal(t, http.StatusUnauthorized, h.do(http.MethodPost, "/v1beta/interactions?key=bad", "", `{"model":"gemini-legacy-compat","input":"hi"}`).Code)
		require.Equal(t, http.StatusUnauthorized, h.do(http.MethodPost, "/v1/interactions", "short", `{"model":"gemini-legacy-compat","input":"hi"}`).Code)
		require.Equal(t, http.StatusUnauthorized, h.do(http.MethodPost, "/v1beta/interactions?key="+url.QueryEscape(apiKey)+"&api_key=leak", "", `{"model":"gemini-legacy-compat","input":"hi"}`).Code)
		require.Equal(t, http.StatusUnauthorized, h.do(http.MethodGet, "/v1/interactions/int_x", "", "").Code)

		// Validation checks (missing input, background+store=false, agent without model).
		assertInteractionsErrorJSON(t, h.do(http.MethodPost, "/v1beta/interactions", apiKey, `{"model":"gemini-legacy-compat"}`), http.StatusBadRequest, "INVALID_ARGUMENT")
		assertInteractionsErrorJSON(t, h.do(http.MethodPost, "/v1/interactions", apiKey, `{"model":"gemini-legacy-compat","input":"hi","background":true,"store":false}`), http.StatusBadRequest, "INVALID_ARGUMENT")
		assertInteractionsErrorJSON(t, h.do(http.MethodPost, "/v1beta/interactions", apiKey, `{"agent":"deep-research-v1","input":"hi"}`), http.StatusBadRequest, "INVALID_ARGUMENT")
		assertInteractionsErrorJSON(t, h.do(http.MethodPost, "/v1/interactions", apiKey, `{"agent":"deep-research-v1","input":"hi"}`), http.StatusBadRequest, "INVALID_ARGUMENT")
		require.Equal(t, 0, h.upstreamA.count())

		// /v1beta/models exposes "interactions" via backward-compatible gemini_generate_content.
		listResp := h.do(http.MethodGet, "/v1beta/models?key="+apiKey, "", "")
		require.Equal(t, http.StatusOK, listResp.Code, listResp.Body.String())
		require.Contains(t, listResp.Body.String(), `"interactions"`)

		// Full lifecycle on /v1/interactions using x-goog-api-key.
		w := h.do(http.MethodPost, "/v1/interactions", apiKey, `{"model":"gemini-legacy-compat","input":"hello"}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), `"int_v1_compat"`)
		require.Equal(t, int64(9980), h.getCredits(apiKey)) // 10*1 + 5*2 = 20

		w = h.do(http.MethodGet, "/v1/interactions/int_v1_compat", apiKey, "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, int64(9980), h.getCredits(apiKey)) // already settled

		w = h.do(http.MethodPost, "/v1/interactions/int_v1_compat/cancel", apiKey, `{}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), `"cancelled"`)

		deleteStatus.Store(http.StatusOK)
		w = h.do(http.MethodDelete, "/v1/interactions/int_v1_compat", apiKey, "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, int64(9980), h.getCredits(apiKey))

		assertInteractionsErrorJSON(t, h.do(http.MethodGet, "/v1/interactions/int_v1_compat", apiKey, ""), http.StatusNotFound, "NOT_FOUND")

		// Full lifecycle on /v1beta/interactions using ?key= and 204 DELETE.
		w = h.do(http.MethodPost, "/v1beta/interactions?key="+url.QueryEscape(apiKey), "", `{"model":"gemini-legacy-compat","input":"for-v1beta"}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), `"int_v1beta_compat"`)
		require.Equal(t, int64(9960), h.getCredits(apiKey))

		w = h.do(http.MethodGet, "/v1beta/interactions/int_v1beta_compat?key="+url.QueryEscape(apiKey), "", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		w = h.do(http.MethodPost, "/v1beta/interactions/int_v1beta_compat/cancel?key="+url.QueryEscape(apiKey), "", `{}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		deleteStatus.Store(http.StatusNoContent)
		w = h.do(http.MethodDelete, "/v1beta/interactions/int_v1beta_compat?key="+url.QueryEscape(apiKey), "", "")
		require.Equal(t, http.StatusNoContent, w.Code)
		require.Empty(t, w.Body.Bytes())

		assertInteractionsErrorJSON(t, h.do(http.MethodGet, "/v1beta/interactions/int_v1beta_compat?key="+url.QueryEscape(apiKey), "", ""), http.StatusNotFound, "NOT_FOUND")

		// store: false does not persist binding.
		w = h.do(http.MethodPost, "/v1beta/interactions", apiKey, `{"model":"gemini-legacy-compat","input":"ephemeral","store":false}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, int64(9940), h.getCredits(apiKey))
		binding, err := h.engine.StateStore().GetInteractionBinding(context.Background(), "int_nostore_compat")
		require.NoError(t, err)
		require.Nil(t, binding)
		assertInteractionsErrorJSON(t, h.do(http.MethodGet, "/v1beta/interactions/int_nostore_compat", apiKey, ""), http.StatusNotFound, "NOT_FOUND")

		require.Equal(t, 0, h.upstreamB.count())
		h.assertNoKeyInLogs(apiKey)
	})

	t.Run("alias_real_model_and_pinning_same_and_cross_model", func(t *testing.T) {
		h := newInteractionsHarness(t, "memory")

		const (
			tenant      = "tenant-pin"
			apiKey      = "tl_live_interactions_pin_key"
			aliasFlash  = "alias-gemini"
			modelFlash  = "gemini-2.5-flash"
			realFlash   = "neon-real"
			aliasPro    = "alias-pro"
			modelPro    = "gemini-2.5-pro"
			realPro     = "pro-real"
			modelSingle = "gemini-single-unbound"
		)
		h.seedAPIKey(apiKey, "user-pin", tenant, -1)
		h.seedAlias(aliasFlash, modelFlash)
		h.seedAlias(aliasPro, modelPro)

		h.seedTenantModel(tenant, modelFlash, "ep-flash-a1", "ep-flash-a2", "ep-flash-b")
		h.seedTenantModel(tenant, modelPro, "ep-pro-b", "ep-pro-wrong-prov", "ep-pro-a")
		h.seedTenantModel(tenant, modelSingle, "ep-single-a")

		for _, m := range []string{modelFlash, modelPro, modelSingle} {
			h.seedModelPolicy(m, nil, &policy.BillingPolicy{InputPrice: 1, OutputPrice: 1})
		}

		h.seedEndpoints(modelFlash,
			config.ResolvedEndpoint{
				ID:               "ep-flash-a1",
				URL:              h.upstreamA.server.URL + "/ep1/v1beta",
				RealModel:        realFlash,
				ProviderName:     "google-a1",
				ProviderCode:     "google",
				ProviderProtocol: "gemini",
				RequestTypes:     []string{"gemini_interactions"},
				APIKey:           "key-a",
				Priority:         0,
				Weight:           1,
			},
			config.ResolvedEndpoint{
				ID:               "ep-flash-a2",
				URL:              h.upstreamA.server.URL + "/ep2/v1beta",
				RealModel:        realFlash,
				ProviderName:     "google-a2",
				ProviderCode:     "google",
				ProviderProtocol: "gemini",
				RequestTypes:     []string{"gemini_interactions"},
				APIKey:           "key-a",
				Priority:         0,
				Weight:           1,
			},
			config.ResolvedEndpoint{
				ID:               "ep-flash-b",
				URL:              h.upstreamB.server.URL + "/v1beta",
				RealModel:        realFlash,
				ProviderName:     "google-b",
				ProviderCode:     "google",
				ProviderProtocol: "gemini",
				RequestTypes:     []string{"gemini_interactions"},
				APIKey:           "key-b",
				Priority:         0,
				Weight:           1,
			},
		)

		// Put ep-pro-b (key-b) first so unpinned round-robin would pick upstreamB first.
		h.seedEndpoints(modelPro,
			config.ResolvedEndpoint{
				ID:               "ep-pro-b",
				URL:              h.upstreamB.server.URL + "/pro/v1beta",
				RealModel:        realPro,
				ProviderName:     "google-pro-b",
				ProviderCode:     "google",
				ProviderProtocol: "gemini",
				RequestTypes:     []string{"gemini_interactions"},
				APIKey:           "key-b",
				Priority:         0,
				Weight:           1,
			},
			config.ResolvedEndpoint{
				ID:               "ep-pro-wrong-prov",
				URL:              h.upstreamA.server.URL + "/wrongprov/v1beta",
				RealModel:        realPro,
				ProviderName:     "vertex-a",
				ProviderCode:     "google-vertex",
				ProviderProtocol: "gemini",
				RequestTypes:     []string{"gemini_interactions"},
				APIKey:           "key-a",
				Priority:         0,
				Weight:           1,
			},
			config.ResolvedEndpoint{
				ID:               "ep-pro-a",
				URL:              h.upstreamA.server.URL + "/pro/v1beta",
				RealModel:        realPro,
				ProviderName:     "google-pro-a",
				ProviderCode:     "google",
				ProviderProtocol: "gemini",
				RequestTypes:     []string{"gemini_interactions"},
				APIKey:           "key-a",
				Priority:         0,
				Weight:           1,
			},
		)

		h.seedEndpoints(modelSingle, config.ResolvedEndpoint{
			ID:               "ep-single-a",
			URL:              h.upstreamA.server.URL + "/single/v1beta",
			RealModel:        realFlash,
			ProviderName:     "google-single-a",
			ProviderCode:     "google",
			ProviderProtocol: "gemini",
			RequestTypes:     []string{"gemini_interactions"},
			APIKey:           "key-a",
			Priority:         0,
			Weight:           1,
		})

		var seq atomic.Int32
		h.upstreamA.setHandler(func(w http.ResponseWriter, r *http.Request, body []byte) {
			var payload map[string]any
			assert.NoError(t, json.Unmarshal(body, &payload))
			n := seq.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"id":"int_turn_%d","status":"completed","outputs":[{"type":"text","text":"reply"}],"usage":{"total_input_tokens":5,"total_output_tokens":5}}`, n)
		})
		h.upstreamB.setHandler(func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"int_b_unpinned","status":"completed","outputs":[{"type":"text","text":"from-b"}],"usage":{"total_input_tokens":5,"total_output_tokens":5}}`)
		})

		// Turn 1 via alias-gemini -> resolves to gemini-2.5-flash -> upstream RealModel neon-real on ep-flash-a1.
		w := h.do(http.MethodPost, "/v1/interactions", apiKey, `{"model":"alias-gemini","input":"turn 1"}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		reqsA := h.upstreamA.requests()
		require.Len(t, reqsA, 1)
		require.Equal(t, "/ep1/v1beta/interactions", reqsA[0].Path)
		var body1 map[string]any
		require.NoError(t, json.Unmarshal(reqsA[0].Body, &body1))
		require.Equal(t, realFlash, body1["model"])

		b1, err := h.engine.StateStore().GetInteractionBinding(context.Background(), "int_turn_1")
		require.NoError(t, err)
		require.NotNil(t, b1)
		require.Equal(t, "ep-flash-a1", b1.EndpointID)
		require.Equal(t, "google", b1.ProviderCode)
		require.Equal(t, core.HashUpstreamKey("key-a"), b1.UpstreamKeyHash)
		require.Equal(t, modelFlash, b1.Model)

		// Turn 2 & Turn 3: same-model continuation (via alias and via logical model) stays pinned to ep-flash-a1 (/ep1).
		for i, reqModel := range []string{aliasFlash, modelFlash} {
			w = h.do(http.MethodPost, "/v1beta/interactions?key="+apiKey, "",
				fmt.Sprintf(`{"model":%q,"input":"follow up %d","previous_interaction_id":"int_turn_1"}`, reqModel, i+2))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		}
		reqsA = h.upstreamA.requests()
		require.Len(t, reqsA, 3)
		for idx := 1; idx <= 2; idx++ {
			require.Equal(t, "/ep1/v1beta/interactions", reqsA[idx].Path, "must pin exact EndpointID ep-flash-a1, never drift to ep-flash-a2")
			var p map[string]any
			require.NoError(t, json.Unmarshal(reqsA[idx].Body, &p))
			require.Equal(t, realFlash, p["model"])
			require.Equal(t, "int_turn_1", p["previous_interaction_id"])
		}
		require.Equal(t, 0, h.upstreamB.count())

		// Turn 4: cross-model continuation via alias-pro -> gemini-2.5-pro -> must pin to same ProviderCode+UpstreamKeyHash (ep-pro-a, never ep-pro-b or ep-pro-wrong-prov).
		w = h.do(http.MethodPost, "/v1/interactions", apiKey, `{"model":"alias-pro","input":"cross model","previous_interaction_id":"int_turn_2"}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		reqsA = h.upstreamA.requests()
		require.Len(t, reqsA, 4)
		require.Equal(t, "/pro/v1beta/interactions", reqsA[3].Path)
		var body4 map[string]any
		require.NoError(t, json.Unmarshal(reqsA[3].Body, &body4))
		require.Equal(t, realPro, body4["model"])
		require.Equal(t, "int_turn_2", body4["previous_interaction_id"])
		require.Equal(t, 0, h.upstreamB.count())

		b4, err := h.engine.StateStore().GetInteractionBinding(context.Background(), "int_turn_4")
		require.NoError(t, err)
		require.NotNil(t, b4)
		require.Equal(t, "ep-pro-a", b4.EndpointID)
		require.Equal(t, modelPro, b4.Model)
		require.Equal(t, "google", b4.ProviderCode)
		require.Equal(t, core.HashUpstreamKey("key-a"), b4.UpstreamKeyHash)

		// Unbound previous_interaction_id: multi-endpoint model rejects with 404; single-endpoint model passes through.
		assertInteractionsErrorJSON(t,
			h.do(http.MethodPost, "/v1/interactions", apiKey, `{"model":"gemini-2.5-flash","input":"expired","previous_interaction_id":"int_missing"}`),
			http.StatusNotFound, "NOT_FOUND")
		require.Equal(t, 0, h.upstreamB.count())

		w = h.do(http.MethodPost, "/v1/interactions", apiKey, `{"model":"gemini-single-unbound","input":"single","previous_interaction_id":"int_missing"}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		reqsA = h.upstreamA.requests()
		require.Len(t, reqsA, 5)
		require.Equal(t, "/single/v1beta/interactions", reqsA[4].Path)

		// Prove ep-pro-b on upstreamB IS genuinely enabled when unpinned.
		w = h.do(http.MethodPost, "/v1/interactions", apiKey, `{"model":"alias-pro","input":"unpinned"}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, 1, h.upstreamB.count())
		require.Equal(t, "/pro/v1beta/interactions", h.upstreamB.requests()[0].Path)
	})

	t.Run("sse_stream_first_frame_binding_tokens_and_reconnect", func(t *testing.T) {
		h := newInteractionsHarness(t, "redis")

		const (
			tenant         = "tenant-sse"
			model          = "gemini-2.5-flash"
			apiKey         = "tl_live_interactions_sse_key"
			initialCredits = int64(5000)
		)
		h.seedAPIKey(apiKey, "user-sse", tenant, initialCredits)
		h.seedTenantModel(tenant, model, "ep-sse-a", "ep-sse-b")
		h.seedModelPolicy(model, nil, &policy.BillingPolicy{
			InputPrice:  1.0,
			OutputPrice: 2.0,
			CachedPrice: 0.5,
		})
		h.seedEndpoints(model,
			config.ResolvedEndpoint{
				ID:               "ep-sse-a",
				URL:              h.upstreamA.server.URL + "/v1beta",
				RealModel:        "flash-real",
				ProviderName:     "google-a",
				ProviderCode:     "google",
				ProviderProtocol: "gemini",
				RequestTypes:     []string{"gemini_interactions"},
				APIKey:           "key-a",
				Priority:         0,
				Weight:           1,
			},
			config.ResolvedEndpoint{
				ID:               "ep-sse-b",
				URL:              h.upstreamB.server.URL + "/v1beta",
				RealModel:        "flash-real",
				ProviderName:     "google-b",
				ProviderCode:     "google",
				ProviderProtocol: "gemini",
				RequestTypes:     []string{"gemini_interactions"},
				APIKey:           "key-b",
				Priority:         1,
				Weight:           1,
			},
		)

		gatewayHTTP := httptest.NewServer(h.server)
		t.Cleanup(gatewayHTTP.Close)

		firstFrameReady := make(chan struct{})
		releaseStream := make(chan struct{})
		var streamMode atomic.Int32 // 0: normal gated stream, 1: premature disconnect stream

		h.upstreamA.setHandler(func(w http.ResponseWriter, r *http.Request, body []byte) {
			flusher, ok := w.(http.Flusher)
			if !assert.True(t, ok) {
				http.Error(w, "streaming unsupported", http.StatusInternalServerError)
				return
			}

			if r.Method == http.MethodPost && r.URL.Path == "/v1beta/interactions" {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)

				if streamMode.Load() == 1 {
					_, _ = io.WriteString(w, "event: interaction.created\n"+
						`data: {"event_type":"interaction.created","interaction":{"id":"int_sse_drop","status":"in_progress"}}`+"\n\n"+
						"event: step.delta\n"+
						`data: {"event_type":"step.delta","delta":{"type":"text","text":"partial"}}`+"\n\n")
					flusher.Flush()
					return
				}

				_, _ = io.WriteString(w, "event: interaction.created\n"+
					`data: {"event_type":"interaction.created","interaction":{"id":"int_sse_1","status":"in_progress"}}`+"\n\n")
				flusher.Flush()
				close(firstFrameReady)

				select {
				case <-releaseStream:
				case <-r.Context().Done():
					return
				}

				_, _ = io.WriteString(w, "event: step.delta\n"+
					`data: {"event_type":"step.delta","delta":{"type":"text","text":"hello world"}}`+"\n\n"+
					"event: interaction.completed\n"+
					`data: {"event_type":"interaction.completed","interaction":{"id":"int_sse_1","status":"completed","usage":{"total_input_tokens":100,"total_tool_use_tokens":25,"total_cached_tokens":20,"total_output_tokens":40,"total_thought_tokens":15}}}`+"\n\n")
				flusher.Flush()
				return
			}

			if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1beta/interactions/") {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				id := strings.TrimPrefix(r.URL.Path, "/v1beta/interactions/")
				_, _ = fmt.Fprintf(w, "event: step.delta\ndata: {\"event_type\":\"step.delta\",\"delta\":{\"type\":\"text\",\"text\":\"replayed\"}}\n\nevent: interaction.completed\ndata: {\"event_type\":\"interaction.completed\",\"interaction\":{\"id\":%q,\"status\":\"completed\",\"usage\":{\"total_input_tokens\":100,\"total_tool_use_tokens\":25,\"total_cached_tokens\":20,\"total_output_tokens\":40,\"total_thought_tokens\":15}}}\n\n", id)
				flusher.Flush()
				return
			}

			http.NotFound(w, r)
		})

		// 1. Streaming POST over real HTTP: verify binding is saved on first frame BEFORE EOF.
		req, err := http.NewRequest(http.MethodPost, gatewayHTTP.URL+"/v1beta/interactions?key="+url.QueryEscape(apiKey),
			strings.NewReader(`{"model":"gemini-2.5-flash","input":"stream test","stream":true}`))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")

		client := &http.Client{Timeout: 5 * time.Second}
		resp, err := client.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Contains(t, resp.Header.Get("Content-Type"), "text/event-stream")

		select {
		case <-firstFrameReady:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for first SSE frame")
		}

		reader := bufio.NewReader(resp.Body)
		var firstChunk strings.Builder
		for {
			line, readErr := reader.ReadString('\n')
			require.NoError(t, readErr)
			firstChunk.WriteString(line)
			if line == "\n" && strings.Contains(firstChunk.String(), "int_sse_1") {
				break
			}
		}

		// Binding must exist in StateStore while the upstream stream is still open (before EOF!).
		binding, err := h.engine.StateStore().GetInteractionBinding(context.Background(), "int_sse_1")
		require.NoError(t, err)
		require.NotNil(t, binding, "binding must be persisted on interaction.created before stream EOF")
		require.Equal(t, "ep-sse-a", binding.EndpointID)
		require.Equal(t, model, binding.Model)
		require.False(t, binding.UsageSettled)
		require.Equal(t, initialCredits, h.getCredits(apiKey))

		// Release rest of stream and verify thought + tool_use token billing.
		close(releaseStream)
		restBytes, err := io.ReadAll(reader)
		require.NoError(t, err)
		fullSSE := firstChunk.String() + string(restBytes)
		require.Contains(t, fullSSE, "interaction.completed")
		require.NotContains(t, fullSSE, "event: error")

		// Input: 100 + 25 = 125 (cached 20, nonCached 105 @1.0, cached @0.5 => 105 + 10 = 115).
		// Output: 40 + 15 = 55 (@2.0 => 110). Total deducted = 225.
		expectedAfterStream := initialCredits - 225
		require.Equal(t, expectedAfterStream, h.getCredits(apiKey))

		// 2. Reconnect GET ?stream=true&last_event_id=evt_1 with ?key= and unknown query params:
		// must forward whitelist only, strip gateway ?key= / unknown params, and not double-charge.
		reconnResp, err := client.Get(gatewayHTTP.URL + "/v1beta/interactions/int_sse_1?stream=true&last_event_id=evt_1&include_input=true&key=" + url.QueryEscape(apiKey) + "&evil=drop")
		require.NoError(t, err)
		defer reconnResp.Body.Close()
		require.Equal(t, http.StatusOK, reconnResp.StatusCode)
		reconnBody, err := io.ReadAll(reconnResp.Body)
		require.NoError(t, err)
		require.Contains(t, string(reconnBody), "replayed")
		require.Equal(t, expectedAfterStream, h.getCredits(apiKey), "reconnect GET must not deduct credits again")

		reqsA := h.upstreamA.requests()
		require.Len(t, reqsA, 2)
		getReq := reqsA[1]
		require.Equal(t, http.MethodGet, getReq.Method)
		require.Equal(t, "/v1beta/interactions/int_sse_1", getReq.Path)
		require.Equal(t, "true", getReq.Query.Get("stream"))
		require.Equal(t, "evt_1", getReq.Query.Get("last_event_id"))
		require.Equal(t, "true", getReq.Query.Get("include_input"))
		require.Empty(t, getReq.Query.Get("key"), "gateway ?key= must never reach upstream")
		require.Empty(t, getReq.Query.Get("evil"), "unknown query param must be stripped")
		require.Equal(t, 0, h.upstreamB.count())

		// 3. Premature EOF stream: gateway emits SSE error event, yet first-frame binding still enables reconnect GET.
		// Also verify Bearer auth strips both ?key= and ?api_key= query params before calling upstream.
		streamMode.Store(1)
		dropReq, err := http.NewRequest(http.MethodPost, gatewayHTTP.URL+"/v1/interactions",
			strings.NewReader(`{"model":"gemini-2.5-flash","input":"drop test","stream":true}`))
		require.NoError(t, err)
		dropReq.Header.Set("Content-Type", "application/json")
		dropReq.Header.Set("x-goog-api-key", apiKey)
		dropResp, err := client.Do(dropReq)
		require.NoError(t, err)
		defer dropResp.Body.Close()
		dropBody, err := io.ReadAll(dropResp.Body)
		require.NoError(t, err)
		require.Contains(t, string(dropBody), "interaction.created")
		require.Contains(t, string(dropBody), "event: error")
		creditsAfterDrop := h.getCredits(apiKey)
		require.Equal(t, expectedAfterStream, creditsAfterDrop, "premature EOF stream must not bill or claim settlement")

		dropReconnReq, err := http.NewRequest(http.MethodGet, gatewayHTTP.URL+"/v1/interactions/int_sse_drop?stream=true&last_event_id=evt_drop&key=unused_client_key&api_key=unused_client_api_key&evil=drop", nil)
		require.NoError(t, err)
		dropReconnReq.Header.Set("Authorization", "Bearer "+apiKey)
		dropReconnResp, err := client.Do(dropReconnReq)
		require.NoError(t, err)
		defer dropReconnResp.Body.Close()
		require.Equal(t, http.StatusOK, dropReconnResp.StatusCode)
		_, _ = io.ReadAll(dropReconnResp.Body)
		require.Equal(t, creditsAfterDrop-225, h.getCredits(apiKey), "reconnect GET with interaction.completed must settle the previously unsettled interaction once")

		reqsA = h.upstreamA.requests()
		require.Len(t, reqsA, 4)
		dropGetReq := reqsA[3]
		require.Equal(t, "true", dropGetReq.Query.Get("stream"))
		require.Equal(t, "evt_drop", dropGetReq.Query.Get("last_event_id"))
		require.Empty(t, dropGetReq.Query.Get("key"))
		require.Empty(t, dropGetReq.Query.Get("api_key"))
		require.Empty(t, dropGetReq.Query.Get("evil"))
		require.Equal(t, 0, h.upstreamB.count())

		h.assertNoKeyInLogs(apiKey)
	})

	t.Run("background_lifecycle_settlement_dedup_and_delete", func(t *testing.T) {
		for _, storeMode := range []string{"memory", "redis"} {
			t.Run("state_store_"+storeMode, func(t *testing.T) {
				h := newInteractionsHarness(t, storeMode)

				const (
					tenant         = "tenant-bg"
					model          = "gemini-2.5-flash"
					apiKey         = "tl_live_interactions_bg_key"
					initialCredits = int64(10000)
				)
				h.seedAPIKey(apiKey, "user-bg", tenant, initialCredits)
				h.seedTenantModel(tenant, model, "ep-bg-a", "ep-bg-b")
				// Include a token rate-limit policy to verify background create refunds pre-estimate
				// and repeated completed GETs do not double-charge quota.
				h.seedModelPolicy(model,
					&policy.Policy{
						LimitPolicies: []*policy.LimitPolicy{
							{
								ID:   "lp-token",
								Name: "token-limit",
								Type: "token",
								SlidingWindows: []*policy.SlidingWindow{
									{Threshold: 440, TimeWindowInMs: 60000},
								},
							},
						},
					},
					&policy.BillingPolicy{
						InputPrice:  1.0,
						OutputPrice: 2.0,
						CachedPrice: 0.5,
					},
				)
				h.seedEndpoints(model,
					config.ResolvedEndpoint{
						ID:               "ep-bg-a",
						URL:              h.upstreamA.server.URL + "/v1beta",
						RealModel:        "flash-real",
						ProviderName:     "google-a",
						ProviderCode:     "google",
						ProviderProtocol: "gemini",
						RequestTypes:     []string{"gemini_interactions"},
						APIKey:           "key-a",
						Priority:         0,
						Weight:           1,
					},
					config.ResolvedEndpoint{
						ID:               "ep-bg-b",
						URL:              h.upstreamB.server.URL + "/v1beta",
						RealModel:        "flash-real",
						ProviderName:     "google-b",
						ProviderCode:     "google",
						ProviderProtocol: "gemini",
						RequestTypes:     []string{"gemini_interactions"},
						APIKey:           "key-b",
						Priority:         1,
						Weight:           1,
					},
				)

				var getPhase atomic.Int32 // 0: in_progress, 1: completed (150 in + 60 out = 210 tokens)
				var nextID atomic.Int32
				h.upstreamA.setHandler(func(w http.ResponseWriter, r *http.Request, body []byte) {
					w.Header().Set("Content-Type", "application/json")
					switch {
					case r.Method == http.MethodPost && r.URL.Path == "/v1beta/interactions":
						if strings.Contains(string(body), `"budget ok"`) {
							_, _ = io.WriteString(w, `{"id":"int_bg_budget","status":"in_progress"}`)
							return
						}
						n := nextID.Add(1)
						_, _ = fmt.Fprintf(w, `{"id":"int_bg_%d","status":"in_progress"}`, n)
					case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1beta/interactions/"):
						id := strings.TrimPrefix(r.URL.Path, "/v1beta/interactions/")
						if getPhase.Load() == 0 {
							_, _ = fmt.Fprintf(w, `{"id":%q,"status":"in_progress"}`, id)
							return
						}
						_, _ = fmt.Fprintf(w, `{"id":%q,"status":"completed","outputs":[{"type":"text","text":"done"}],"usage":{"total_input_tokens":100,"total_tool_use_tokens":50,"total_cached_tokens":30,"total_output_tokens":40,"total_thought_tokens":20}}`, id)
					case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/cancel"):
						id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1beta/interactions/"), "/cancel")
						_, _ = fmt.Fprintf(w, `{"id":%q,"status":"cancelled","usage":{"total_input_tokens":50,"total_output_tokens":10}}`, id)
					case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1beta/interactions/"):
						w.WriteHeader(http.StatusNoContent)
					default:
						http.NotFound(w, r)
					}
				})

				_, accessLogCursor := h.completedAccessLogsSince(0)

				// 1. Background create -> in_progress, 0 credits deducted.
				w := h.do(http.MethodPost, "/v1/interactions", apiKey, `{"model":"gemini-2.5-flash","input":"long job","background":true}`)
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				require.Contains(t, w.Body.String(), `"int_bg_1"`)
				require.Equal(t, initialCredits, h.getCredits(apiKey))
				var entries []observer.LoggedEntry
				entries, accessLogCursor = h.completedAccessLogsSince(accessLogCursor)
				require.Len(t, entries, 1)
				assertAccessLogUsage(t, entries[0], 0, 0, 0, 0)

				// 2. Poll GET while still in_progress -> 0 credits deducted.
				w = h.do(http.MethodGet, "/v1/interactions/int_bg_1", apiKey, "")
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				require.Equal(t, initialCredits, h.getCredits(apiKey))
				entries, accessLogCursor = h.completedAccessLogsSince(accessLogCursor)
				require.Len(t, entries, 1)
				assertAccessLogUsage(t, entries[0], 0, 0, 0, 0)

				// 3. Poll GET when completed -> deducts strictly once.
				// Input: 100+50=150 (cached 30 -> nonCached 120*1.0 + 30*0.5 = 135).
				// Output: 40+20=60 (*2.0 = 120). Total = 255.
				getPhase.Store(1)
				w = h.do(http.MethodGet, "/v1/interactions/int_bg_1", apiKey, "")
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				afterFirstCompleted := initialCredits - 255
				require.Equal(t, afterFirstCompleted, h.getCredits(apiKey))
				entries, accessLogCursor = h.completedAccessLogsSince(accessLogCursor)
				require.Len(t, entries, 1)
				assertAccessLogUsage(t, entries[0], 150, 60, 30, 0.000255)

				if storeMode == "redis" {
					require.Equal(t, "1", h.redisServer.HGet("aigw:interaction:int_bg_1", "usage_settled"))
				}

				// 4. Repeated GET -> 0 additional deduction, and AccessLogFilter records 0 tokens/cost.
				for i := 0; i < 4; i++ {
					w = h.do(http.MethodGet, "/v1/interactions/int_bg_1", apiKey, "")
					require.Equal(t, http.StatusOK, w.Code, w.Body.String())
					require.Equal(t, afterFirstCompleted, h.getCredits(apiKey))
				}
				entries, accessLogCursor = h.completedAccessLogsSince(accessLogCursor)
				require.Len(t, entries, 4)
				for _, entry := range entries {
					assertAccessLogUsage(t, entry, 0, 0, 0, 0)
				}

				// 5. Cancel on already-settled interaction -> 0 additional deduction.
				w = h.do(http.MethodPost, "/v1/interactions/int_bg_1/cancel", apiKey, `{}`)
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				require.Equal(t, afterFirstCompleted, h.getCredits(apiKey))
				entries, accessLogCursor = h.completedAccessLogsSince(accessLogCursor)
				require.Len(t, entries, 1)
				assertAccessLogUsage(t, entries[0], 0, 0, 0, 0)

				// 6. Delete -> 204, binding deleted, subsequent GET returns 404.
				w = h.do(http.MethodDelete, "/v1/interactions/int_bg_1", apiKey, "")
				require.Equal(t, http.StatusNoContent, w.Code)
				entries, accessLogCursor = h.completedAccessLogsSince(accessLogCursor)
				require.Len(t, entries, 1)
				assertAccessLogUsage(t, entries[0], 0, 0, 0, 0)
				binding, err := h.engine.StateStore().GetInteractionBinding(context.Background(), "int_bg_1")
				require.NoError(t, err)
				require.Nil(t, binding)
				assertInteractionsErrorJSON(t, h.do(http.MethodGet, "/v1/interactions/int_bg_1", apiKey, ""), http.StatusNotFound, "NOT_FOUND")

				// 6.5 Verify lp-token (Threshold: 440) accrued exactly once (210 tokens):
				// - Small POST (57 bytes -> 14 in + 60..200 out = 74..214 pre-est): 210 + 214 = 424 <= 440 -> 200 OK
				//   (proves Step 1 refunded and 4 duplicate GETs did not multiply TPM 2x..5x).
				// - Large POST (~755 bytes -> 188 in + 60..200 out = 248..388 pre-est): 210 + 248 = 458 > 440 -> 429
				//   (proves Step 3 actually charged 210 TPM once rather than skipping TPM entirely).
				w = h.do(http.MethodPost, "/v1beta/interactions", apiKey, `{"model":"gemini-2.5-flash","input":"budget ok","background":true}`)
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				require.Equal(t, afterFirstCompleted, h.getCredits(apiKey))
				_, accessLogCursor = h.completedAccessLogsSince(accessLogCursor)
				largeBody := fmt.Sprintf(`{"model":"gemini-2.5-flash","input":%q,"background":true}`, strings.Repeat("a", 690))
				assertInteractionsErrorJSON(t, h.do(http.MethodPost, "/v1beta/interactions", apiKey, largeBody), http.StatusTooManyRequests, "RESOURCE_EXHAUSTED")

				// 7. Concurrent GET deduplication under -race (especially Redis Lua atomicity).
				// Create int_bg_2 while credits are reset cleanly and token limit is disabled so all 10 concurrent GETs pass rate limit.
				h.seedModelPolicy(model, &policy.Policy{}, &policy.BillingPolicy{
					InputPrice:  1.0,
					OutputPrice: 2.0,
					CachedPrice: 0.5,
				})
				h.policySvc.PurgeCache()

				w = h.do(http.MethodPost, "/v1beta/interactions", apiKey, `{"model":"gemini-2.5-flash","input":"concurrent race","background":true}`)
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				require.Contains(t, w.Body.String(), `"int_bg_2"`)
				require.Equal(t, afterFirstCompleted, h.getCredits(apiKey))

				const workers = 10
				startBarrier := make(chan struct{})
				var wg sync.WaitGroup
				codes := make([]int, workers)
				for i := 0; i < workers; i++ {
					wg.Add(1)
					go func(idx int) {
						defer wg.Done()
						<-startBarrier
						resp := h.do(http.MethodGet, "/v1beta/interactions/int_bg_2", apiKey, "")
						codes[idx] = resp.Code
					}(i)
				}
				close(startBarrier)
				wg.Wait()

				for i, code := range codes {
					require.Equal(t, http.StatusOK, code, "worker %d status", i)
				}
				afterConcurrent := afterFirstCompleted - 255
				require.Equal(t, afterConcurrent, h.getCredits(apiKey), "concurrent GETs must settle usage strictly once")

				// 8. Cancel before GET settles on int_bg_3: cancel deducts once (50*1 + 10*2 = 70), subsequent GET deducts 0.
				w = h.do(http.MethodPost, "/v1/interactions", apiKey, `{"model":"gemini-2.5-flash","input":"cancel before poll","background":true}`)
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				require.Contains(t, w.Body.String(), `"int_bg_3"`)

				w = h.do(http.MethodPost, "/v1/interactions/int_bg_3/cancel", apiKey, `{}`)
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				afterCancel := afterConcurrent - 70
				require.Equal(t, afterCancel, h.getCredits(apiKey))

				w = h.do(http.MethodGet, "/v1/interactions/int_bg_3", apiKey, "")
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				require.Equal(t, afterCancel, h.getCredits(apiKey))

				// 9. Exhausted credits (<=0): control ops (GET/cancel/DELETE) are NOT blocked, while new POST create gets 429.
				// Use a fresh key for the exhausted-credits check to avoid stale ApiKeyService LRU cache.
				const exhaustedKey = "tl_live_interactions_exhausted_key"
				h.seedAPIKey(exhaustedKey, "user-bg", tenant, 0)
				assertInteractionsErrorJSON(t, h.do(http.MethodPost, "/v1/interactions", exhaustedKey, `{"model":"gemini-2.5-flash","input":"blocked"}`), http.StatusTooManyRequests, "RESOURCE_EXHAUSTED")
				require.Equal(t, http.StatusOK, h.do(http.MethodGet, "/v1/interactions/int_bg_3", exhaustedKey, "").Code)
				require.Equal(t, http.StatusNoContent, h.do(http.MethodDelete, "/v1/interactions/int_bg_3", exhaustedKey, "").Code)
				assertInteractionsErrorJSON(t, h.do(http.MethodGet, "/v1/interactions/int_bg_3", exhaustedKey, ""), http.StatusNotFound, "NOT_FOUND")

				if storeMode == "redis" {
					require.Equal(t, "1", h.redisServer.HGet("aigw:interaction:int_bg_2", "usage_settled"))
				}
				require.Equal(t, 0, h.upstreamB.count())
				h.assertNoKeyInLogs(apiKey, exhaustedKey)
			})
		}
	})

	t.Run("cross_tenant_and_cross_user_isolation", func(t *testing.T) {
		h := newInteractionsHarness(t, "redis")

		const (
			model        = "gemini-2.5-flash"
			keyT1U1      = "tl_live_iso_t1_u1"
			keyT1U2      = "tl_live_iso_t1_u2"
			keyT2U1      = "tl_live_iso_t2_u1"
			keyT2U2      = "tl_live_iso_t2_u2"
			keyPersonal1 = "tl_live_iso_p1"
			keyPersonal2 = "tl_live_iso_p2"
			keyT1SameP1  = "tl_live_iso_t1_p1"
		)
		h.seedAPIKey(keyT1U1, "user-1", "tenant-1", -1)
		h.seedAPIKey(keyT1U2, "user-2", "tenant-1", -1)
		h.seedAPIKey(keyT2U1, "user-1", "tenant-2", -1)
		h.seedAPIKey(keyT2U2, "user-2", "tenant-2", -1)
		h.seedAPIKey(keyPersonal1, "toc-user-1", "", -1)
		h.seedAPIKey(keyPersonal2, "toc-user-2", "", -1)
		h.seedAPIKey(keyT1SameP1, "toc-user-1", "tenant-1", -1)

		h.seedTenantModel("tenant-1", model, "ep-iso-a")
		h.seedTenantModel("tenant-2", model, "ep-iso-a")
		h.seedModelPolicy(model, nil, &policy.BillingPolicy{InputPrice: 1, OutputPrice: 1})
		h.seedEndpoints(model, config.ResolvedEndpoint{
			ID:               "ep-iso-a",
			URL:              h.upstreamA.server.URL + "/v1beta",
			RealModel:        "flash-real",
			ProviderName:     "google-a",
			ProviderCode:     "google",
			ProviderProtocol: "gemini",
			RequestTypes:     []string{"gemini_interactions"},
			APIKey:           "key-a",
			Priority:         0,
			Weight:           1,
		})

		var seq atomic.Int32
		h.upstreamA.setHandler(func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "application/json")
			if r.Method == http.MethodPost && r.URL.Path == "/v1beta/interactions" {
				n := seq.Add(1)
				_, _ = fmt.Fprintf(w, `{"id":"int_iso_%d","status":"completed","usage":{"total_input_tokens":5,"total_output_tokens":5}}`, n)
				return
			}
			if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1beta/interactions/") {
				id := strings.TrimPrefix(r.URL.Path, "/v1beta/interactions/")
				_, _ = fmt.Fprintf(w, `{"id":%q,"status":"completed"}`, id)
				return
			}
			http.NotFound(w, r)
		})

		// Tenant-1 User-1 creates int_iso_1.
		require.Equal(t, http.StatusOK, h.do(http.MethodPost, "/v1beta/interactions", keyT1U1, `{"model":"gemini-2.5-flash","input":"secret t1u1"}`).Code)
		// Personal-1 creates int_iso_2.
		require.Equal(t, http.StatusOK, h.do(http.MethodPost, "/v1/interactions", keyPersonal1, `{"model":"gemini-2.5-flash","input":"secret p1"}`).Code)

		beforeUpstreamHits := h.upstreamA.count()
		require.Equal(t, 2, beforeUpstreamHits)

		// All unauthorized callers against int_iso_1 (cross-user in same tenant, cross-tenant, and personal ToC).
		for _, intruder := range []string{keyT1U2, keyT2U1, keyT2U2, keyPersonal1} {
			assertInteractionsErrorJSON(t, h.do(http.MethodGet, "/v1beta/interactions/int_iso_1", intruder, ""), http.StatusNotFound, "NOT_FOUND")
			assertInteractionsErrorJSON(t, h.do(http.MethodPost, "/v1beta/interactions/int_iso_1/cancel", intruder, `{}`), http.StatusNotFound, "NOT_FOUND")
			assertInteractionsErrorJSON(t, h.do(http.MethodDelete, "/v1beta/interactions/int_iso_1", intruder, ""), http.StatusNotFound, "NOT_FOUND")
			assertInteractionsErrorJSON(t, h.do(http.MethodPost, "/v1beta/interactions", intruder, `{"model":"gemini-2.5-flash","input":"hijack","previous_interaction_id":"int_iso_1"}`), http.StatusNotFound, "NOT_FOUND")

			assertInteractionsErrorJSON(t, h.do(http.MethodGet, "/v1/interactions/int_iso_1", intruder, ""), http.StatusNotFound, "NOT_FOUND")
			assertInteractionsErrorJSON(t, h.do(http.MethodPost, "/v1/interactions/int_iso_1/cancel", intruder, `{}`), http.StatusNotFound, "NOT_FOUND")
			assertInteractionsErrorJSON(t, h.do(http.MethodDelete, "/v1/interactions/int_iso_1", intruder, ""), http.StatusNotFound, "NOT_FOUND")
			assertInteractionsErrorJSON(t, h.do(http.MethodPost, "/v1/interactions", intruder, `{"model":"gemini-2.5-flash","input":"hijack","previous_interaction_id":"int_iso_1"}`), http.StatusNotFound, "NOT_FOUND")
		}

		// All unauthorized callers against int_iso_2 (other personal user, and tenant key even with same user_id string).
		for _, intruder := range []string{keyPersonal2, keyT1U1, keyT1SameP1} {
			assertInteractionsErrorJSON(t, h.do(http.MethodGet, "/v1/interactions/int_iso_2", intruder, ""), http.StatusNotFound, "NOT_FOUND")
			assertInteractionsErrorJSON(t, h.do(http.MethodPost, "/v1/interactions/int_iso_2/cancel", intruder, `{}`), http.StatusNotFound, "NOT_FOUND")
			assertInteractionsErrorJSON(t, h.do(http.MethodDelete, "/v1/interactions/int_iso_2", intruder, ""), http.StatusNotFound, "NOT_FOUND")
			assertInteractionsErrorJSON(t, h.do(http.MethodPost, "/v1/interactions", intruder, `{"model":"gemini-2.5-flash","input":"hijack","previous_interaction_id":"int_iso_2"}`), http.StatusNotFound, "NOT_FOUND")
		}

		// Unauthorized access must never touch upstream.
		require.Equal(t, beforeUpstreamHits, h.upstreamA.count())

		// Legitimate owners still succeed after failed unauthorized DELETE attempts.
		require.Equal(t, http.StatusOK, h.do(http.MethodGet, "/v1beta/interactions/int_iso_1", keyT1U1, "").Code)
		require.Equal(t, http.StatusOK, h.do(http.MethodGet, "/v1/interactions/int_iso_2", keyPersonal1, "").Code)
	})

	t.Run("pinned_endpoint_circuit_broken_never_drifts_or_fallbacks", func(t *testing.T) {
		h := newInteractionsHarness(t, "memory")

		const (
			tenant        = "tenant-cb"
			model         = "gemini-2.5-flash"
			fallbackModel = "gemini-fallback"
			apiKey        = "tl_live_interactions_cb_key"
		)
		h.seedAPIKey(apiKey, "user-cb", tenant, -1)
		h.seedTenantModel(tenant, model, "ep-cb-a", "ep-cb-b")
		h.seedTenantModel(tenant, fallbackModel, "ep-fb-b")

		h.seedModelPolicy(model,
			&policy.Policy{
				CircuitBreakPolicies: []*policy.CircuitBreakPolicy{
					{
						ID:                          "cb-instance",
						Name:                        "instance-breaker",
						Level:                       "INSTANCE",
						SlidingWindowType:           "count",
						SlidingWindowSize:           5,
						MinCallsThreshold:           1,
						FailureRateThreshold:        1,
						WaitDurationInOpenState:     60000,
						AllowedCallsInHalfOpenState: 1,
						OutlierMaxPercent:           50,
						ErrorCodes:                  []string{"500"},
					},
				},
				InvocationPolicy: &policy.InvocationPolicy{
					Type: "failover",
					RetryPolicy: &policy.RetryPolicy{
						Retry:      2,
						BaseMs:     1,
						ErrorCodes: []string{"500"},
					},
					FallbackPolicy: &policy.FallbackPolicy{
						Targets: []string{fallbackModel},
					},
				},
			},
			&policy.BillingPolicy{InputPrice: 1, OutputPrice: 1},
		)
		h.seedModelPolicy(fallbackModel, nil, &policy.BillingPolicy{InputPrice: 1, OutputPrice: 1})

		h.seedEndpoints(model,
			config.ResolvedEndpoint{
				ID:               "ep-cb-a",
				URL:              h.upstreamA.server.URL + "/v1beta",
				RealModel:        "flash-real",
				ProviderName:     "google-a",
				ProviderCode:     "google",
				ProviderProtocol: "gemini",
				RequestTypes:     []string{"gemini_interactions"},
				APIKey:           "key-a",
				Priority:         0,
				Weight:           1,
			},
			config.ResolvedEndpoint{
				ID:               "ep-cb-b",
				URL:              h.upstreamB.server.URL + "/v1beta",
				RealModel:        "flash-real",
				ProviderName:     "google-b",
				ProviderCode:     "google",
				ProviderProtocol: "gemini",
				RequestTypes:     []string{"gemini_interactions"},
				APIKey:           "key-b",
				Priority:         1,
				Weight:           1,
			},
		)
		h.seedEndpoints(fallbackModel, config.ResolvedEndpoint{
			ID:               "ep-fb-b",
			URL:              h.upstreamB.server.URL + "/fallback/v1beta",
			RealModel:        "fallback-real",
			ProviderName:     "google-fb-b",
			ProviderCode:     "google",
			ProviderProtocol: "gemini",
			RequestTypes:     []string{"gemini_interactions"},
			APIKey:           "key-b",
			Priority:         0,
			Weight:           1,
		})

		var failA atomic.Bool
		h.upstreamA.setHandler(func(w http.ResponseWriter, r *http.Request, body []byte) {
			if failA.Load() {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = io.WriteString(w, `{"error":{"code":500,"message":"upstream boom"}}`)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"int_cb_pin","status":"completed","usage":{"total_input_tokens":5,"total_output_tokens":5}}`)
		})
		h.upstreamB.setHandler(func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"int_b_healthy","status":"completed","usage":{"total_input_tokens":5,"total_output_tokens":5}}`)
		})

		// 1. Create interaction on ep-cb-a (upstreamA).
		w := h.do(http.MethodPost, "/v1beta/interactions", apiKey, `{"model":"gemini-2.5-flash","input":"start"}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, 1, h.upstreamA.count())
		require.Equal(t, 0, h.upstreamB.count())

		// 2. UpstreamA fails with 500 -> returns upstream 500 (NOT masked as 503) and trips ep-cb-a instance circuit breaker.
		// Retry must not drift to ep-cb-b or fallbackModel.
		failA.Store(true)
		w = h.do(http.MethodGet, "/v1beta/interactions/int_cb_pin", apiKey, "")
		assertInteractionsErrorJSON(t, w, http.StatusInternalServerError, "INTERNAL")
		require.Equal(t, core.CircuitOpen, h.engine.CircuitBreakerManager().GetState("ep-cb-a"))
		require.Equal(t, core.CircuitClosed, h.engine.CircuitBreakerManager().GetState("ep-cb-b"))
		require.Equal(t, 2, h.upstreamA.count()) // initial POST + 1 failing GET attempt before breaker opened
		require.Equal(t, 0, h.upstreamB.count())

		// 3. Subsequent pinned calls (multi-turn previous_interaction_id and GET) return 503 UNAVAILABLE,
		// do NOT dial upstreamA, do NOT drift to ep-cb-b, and do NOT trigger fallbackModel.
		for _, tc := range []struct {
			method string
			path   string
			body   string
		}{
			{http.MethodPost, "/v1beta/interactions", `{"model":"gemini-2.5-flash","input":"continue","previous_interaction_id":"int_cb_pin"}`},
			{http.MethodGet, "/v1beta/interactions/int_cb_pin", ""},
			{http.MethodPost, "/v1/interactions", `{"model":"gemini-2.5-flash","input":"continue v1","previous_interaction_id":"int_cb_pin"}`},
		} {
			resp := h.do(tc.method, tc.path, apiKey, tc.body)
			assertInteractionsErrorJSON(t, resp, http.StatusServiceUnavailable, "UNAVAILABLE")
		}
		require.Equal(t, 2, h.upstreamA.count(), "open breaker must block requests before hitting upstreamA")
		require.Equal(t, 0, h.upstreamB.count(), "pinned interaction must never drift to key-b endpoint or fallback model")
		require.Empty(t, h.logs.FilterMessage("circuit breaker: instance percent limit hit").All(), "pinned request must never release OPEN endpoint under outlier_max_percent")

		// 4. Control check: an unpinned create on the same model succeeds via healthy ep-cb-b.
		resp := h.do(http.MethodPost, "/v1beta/interactions", apiKey, `{"model":"gemini-2.5-flash","input":"fresh unpinned"}`)
		require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
		require.Equal(t, 1, h.upstreamB.count())
		require.Equal(t, "/v1beta/interactions", h.upstreamB.requests()[0].Path)
	})

	t.Run("multi_key_same_endpoint_id_pinning_never_drifts", func(t *testing.T) {
		h := newInteractionsHarness(t, "redis")

		const (
			tenant = "tenant-shared-ep"
			model  = "gemini-2.5-flash"
			apiKey = "tl_live_interactions_shared_ep_key"
		)
		h.seedAPIKey(apiKey, "user-shared", tenant, -1)
		h.seedTenantModel(tenant, model, "ep-shared")
		h.seedModelPolicy(model, nil, &policy.BillingPolicy{InputPrice: 1, OutputPrice: 1})
		// Simulates admin redis_sync fan-out: two keys under the exact same Endpoint ID.
		h.seedEndpoints(model,
			config.ResolvedEndpoint{
				ID:               "ep-shared",
				URL:              h.upstreamA.server.URL + "/v1beta",
				RealModel:        "flash-real",
				ProviderName:     "google-shared",
				ProviderCode:     "google",
				ProviderProtocol: "gemini",
				RequestTypes:     []string{"gemini_interactions"},
				APIKey:           "key-a",
				Priority:         0,
				Weight:           1,
			},
			config.ResolvedEndpoint{
				ID:               "ep-shared",
				URL:              h.upstreamB.server.URL + "/v1beta",
				RealModel:        "flash-real",
				ProviderName:     "google-shared",
				ProviderCode:     "google",
				ProviderProtocol: "gemini",
				RequestTypes:     []string{"gemini_interactions"},
				APIKey:           "key-b",
				Priority:         0,
				Weight:           1,
			},
		)

		var seqA, seqB atomic.Int32
		h.upstreamA.setHandler(func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/cancel"):
				id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1beta/interactions/"), "/cancel")
				_, _ = fmt.Fprintf(w, `{"id":%q,"status":"cancelled"}`, id)
			case r.Method == http.MethodPost && r.URL.Path == "/v1beta/interactions":
				n := seqA.Add(1)
				_, _ = fmt.Fprintf(w, `{"id":"int_key_a_%d","status":"completed","usage":{"total_input_tokens":5,"total_output_tokens":5}}`, n)
			case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1beta/interactions/"):
				id := strings.TrimPrefix(r.URL.Path, "/v1beta/interactions/")
				_, _ = fmt.Fprintf(w, `{"id":%q,"status":"completed"}`, id)
			case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1beta/interactions/"):
				w.WriteHeader(http.StatusNoContent)
			default:
				http.NotFound(w, r)
			}
		})
		h.upstreamB.setHandler(func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/cancel"):
				id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1beta/interactions/"), "/cancel")
				_, _ = fmt.Fprintf(w, `{"id":%q,"status":"cancelled"}`, id)
			case r.Method == http.MethodPost && r.URL.Path == "/v1beta/interactions":
				n := seqB.Add(1)
				_, _ = fmt.Fprintf(w, `{"id":"int_key_b_%d","status":"completed","usage":{"total_input_tokens":5,"total_output_tokens":5}}`, n)
			case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1beta/interactions/"):
				id := strings.TrimPrefix(r.URL.Path, "/v1beta/interactions/")
				_, _ = fmt.Fprintf(w, `{"id":%q,"status":"completed"}`, id)
			case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1beta/interactions/"):
				w.WriteHeader(http.StatusNoContent)
			default:
				http.NotFound(w, r)
			}
		})

		// 1. Unpinned create #1 lands on key-a (upstreamA).
		w := h.do(http.MethodPost, "/v1beta/interactions", apiKey, `{"model":"gemini-2.5-flash","input":"turn 1 on key-a"}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), `"int_key_a_1"`)
		require.Equal(t, 1, h.upstreamA.count())
		require.Equal(t, 0, h.upstreamB.count())

		bA, err := h.engine.StateStore().GetInteractionBinding(context.Background(), "int_key_a_1")
		require.NoError(t, err)
		require.NotNil(t, bA)
		require.Equal(t, "ep-shared", bA.EndpointID)
		require.Equal(t, core.HashUpstreamKey("key-a"), bA.UpstreamKeyHash)

		// 2. Follow-ups (previous_interaction_id x3, GET x2, cancel) MUST stay pinned 100% to key-a (upstreamA).
		for i := 0; i < 3; i++ {
			resp := h.do(http.MethodPost, "/v1/interactions", apiKey,
				fmt.Sprintf(`{"model":"gemini-2.5-flash","input":"follow %d","previous_interaction_id":"int_key_a_1"}`, i))
			require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
		}
		for i := 0; i < 2; i++ {
			resp := h.do(http.MethodGet, "/v1beta/interactions/int_key_a_1", apiKey, "")
			require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
		}
		resp := h.do(http.MethodPost, "/v1/interactions/int_key_a_1/cancel", apiKey, `{}`)
		require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
		require.Equal(t, 7, h.upstreamA.count())
		require.Equal(t, 0, h.upstreamB.count(), "pinned lifecycle on key-a must never drift to peer key-b sharing ep-shared")

		// 3. Unpinned create #2 rotates via round-robin to key-b (upstreamB), proving key-b is active on ep-shared.
		w = h.do(http.MethodPost, "/v1beta/interactions", apiKey, `{"model":"gemini-2.5-flash","input":"turn 1 on key-b"}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), `"int_key_b_1"`)
		require.Equal(t, 7, h.upstreamA.count())
		require.Equal(t, 1, h.upstreamB.count())

		bB, err := h.engine.StateStore().GetInteractionBinding(context.Background(), "int_key_b_1")
		require.NoError(t, err)
		require.NotNil(t, bB)
		require.Equal(t, "ep-shared", bB.EndpointID)
		require.Equal(t, core.HashUpstreamKey("key-b"), bB.UpstreamKeyHash)

		// 4. Follow-ups on int_key_b_1 (previous_interaction_id x2, GET, cancel, DELETE) MUST stay pinned 100% to key-b (upstreamB).
		for i := 0; i < 2; i++ {
			r := h.do(http.MethodPost, "/v1/interactions", apiKey,
				fmt.Sprintf(`{"model":"gemini-2.5-flash","input":"follow b %d","previous_interaction_id":"int_key_b_1"}`, i))
			require.Equal(t, http.StatusOK, r.Code, r.Body.String())
		}
		require.Equal(t, http.StatusOK, h.do(http.MethodGet, "/v1/interactions/int_key_b_1", apiKey, "").Code)
		require.Equal(t, http.StatusOK, h.do(http.MethodPost, "/v1beta/interactions/int_key_b_1/cancel", apiKey, `{}`).Code)
		require.Equal(t, http.StatusNoContent, h.do(http.MethodDelete, "/v1beta/interactions/int_key_b_1", apiKey, "").Code)
		require.Equal(t, 7, h.upstreamA.count(), "pinned lifecycle on key-b must never drift back to key-a")
		require.Equal(t, 6, h.upstreamB.count())

		// 5. DELETE on int_key_a_1 MUST stay pinned to key-a (upstreamA).
		require.Equal(t, http.StatusNoContent, h.do(http.MethodDelete, "/v1/interactions/int_key_a_1", apiKey, "").Code)
		require.Equal(t, 8, h.upstreamA.count())
		require.Equal(t, 6, h.upstreamB.count())
	})
}
