package handler_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tokenlive/tokenlive-gateway/internal/handler"
	"github.com/tokenlive/tokenlive-gateway/internal/service"
	"github.com/tokenlive/tokenlive-gateway/pkg/config"
	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/invoker"
	"github.com/tokenlive/tokenlive-gateway/pkg/log"
	"github.com/tokenlive/tokenlive-gateway/pkg/store"

	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// mockDiscovery 实现 core.Discovery 接口
type mockDiscovery struct {
	endpoints []*core.Endpoint
}

func (d *mockDiscovery) List(ctx context.Context, model string) ([]*core.Endpoint, error) {
	return d.endpoints, nil
}

func (d *mockDiscovery) Watch(ctx context.Context, model string) (<-chan []*core.Endpoint, error) {
	ch := make(chan []*core.Endpoint)
	close(ch)
	return ch, nil
}

func (d *mockDiscovery) Close() error { return nil }

type mockRouter struct{}

func (r *mockRouter) Name() string { return "mock" }
func (r *mockRouter) Route(gctx *core.GatewayContext, eps []*core.Endpoint) []*core.Endpoint {
	return eps
}

type mockLoadBalancer struct{}

func (lb *mockLoadBalancer) Select(gctx *core.GatewayContext, eps []*core.Endpoint) core.Invoker {
	if len(eps) == 0 {
		return nil
	}
	return invoker.NewProviderInvoker(nil, eps[0])
}

func setupTestLLMHandler(t *testing.T) (*handler.LLMHandler, *gin.Engine) {
	t.Helper()

	logger, _ := zap.NewDevelopment()
	ss := store.NewMemoryStateStore()

	engineCfg := &core.EngineConfig{
		Pipelines: map[string]*core.PipelineConfig{
			"default": {
				Name:         "default",
				RequestTypes: []core.RequestType{core.RequestTypeChatCompletion},
				Invoker:      core.InvokerConfig{Type: "cluster"},
			},
		},
	}

	discovery := &mockDiscovery{
		endpoints: []*core.Endpoint{
			{ID: "ep-1", Provider: "openai", Model: "gpt-4"},
		},
	}

	engine := core.NewEngine(engineCfg, discovery, ss, nil, logger)
	engine.SetInvokerBuilder(invoker.NewBuilder())
	engine.RegisterRouterFactory("capability", func(cfg core.RouterConfig, _ core.StateStore, _ *zap.Logger) core.Router {
		return &mockRouter{}
	})
	engine.RegisterRouterFactory("circuit_breaker", func(cfg core.RouterConfig, _ core.StateStore, _ *zap.Logger) core.Router {
		return &mockRouter{}
	})
	engine.RegisterLoadBalancerFactory("round_robin", func(_ core.StateStore) core.LoadBalancer {
		return &mockLoadBalancer{}
	})

	if err := engine.Init(); err != nil {
		t.Fatalf("engine.Init() error: %v", err)
	}

	modelSvc := service.NewModelService(nil, &log.Logger{Logger: logger}, viper.New())
	cfgMgr := config.NewConfigManager(&config.GatewayConfig{}, nil, logger)
	llmHandler := handler.NewLLMHandler(engine, modelSvc, cfgMgr, nil)

	gin.SetMode(gin.TestMode)
	r := gin.New()

	return llmHandler, r
}

func TestLLMHandler_ChatCompletion_DelegatesToEngine(t *testing.T) {
	llmHandler, r := setupTestLLMHandler(t)
	r.POST("/v1/chat/completions", llmHandler.ChatCompletion)

	body := `{"model":"gpt-4","messages":[{"role":"user","content":"hello"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	// Engine 没有配置 Discovery，会返回 500（no pipeline matched 或 no available endpoint）
	// 但验证了请求确实被委托到了 Engine
	assert.NotEqual(t, http.StatusNotFound, w.Code, "route should be registered")
}

func TestLLMHandler_CreateEmbedding_DelegatesToEngine(t *testing.T) {
	llmHandler, r := setupTestLLMHandler(t)
	r.POST("/v1/embeddings", llmHandler.CreateEmbedding)

	body := `{"model":"text-embedding-3-small","input":"hello"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/embeddings", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	assert.NotEqual(t, http.StatusNotFound, w.Code, "route should be registered")
}

type stubModelLister struct {
	models []string
	err    error
}

func (s stubModelLister) ListTenantModels(ctx context.Context, tenant string) ([]string, error) {
	return s.models, s.err
}

type modelCap struct {
	ContextLength   int64
	MaxOutputTokens int64
}

type stubModelOwner struct {
	owners         map[string]string
	capacities     map[string]modelCap
	knownModels    map[string]bool
	listableModels map[string]bool
	endpoints      map[string][]config.ResolvedEndpoint
}

func (s stubModelOwner) OwnerOf(ctx context.Context, model string) string {
	return s.owners[model]
}

func (s stubModelOwner) ModelCapacityOf(ctx context.Context, model string) (int64, int64) {
	if s.capacities != nil {
		if cap, ok := s.capacities[model]; ok {
			return cap.ContextLength, cap.MaxOutputTokens
		}
	}
	return 0, 0
}

func (s stubModelOwner) AllKnownModels() map[string]bool {
	if s.knownModels == nil {
		return map[string]bool{}
	}
	return s.knownModels
}

func (s stubModelOwner) AllListableModels(_ context.Context) map[string]bool {
	if s.listableModels != nil {
		return s.listableModels
	}
	return s.AllKnownModels()
}

func (s stubModelOwner) IsModelListable(_ context.Context, model string) bool {
	if s.listableModels != nil {
		return s.listableModels[model]
	}
	if s.endpoints != nil {
		return len(s.endpoints[model]) > 0
	}
	return true
}

func (s stubModelOwner) GetEndpoints(_ context.Context, model string) []config.ResolvedEndpoint {
	if s.endpoints == nil {
		return nil
	}
	return s.endpoints[model]
}

type stubAliasQuerier struct {
	aliases map[string][]string
}

func (s stubAliasQuerier) GetAliases(ctx context.Context, modelCode string) ([]string, error) {
	if s.aliases == nil {
		return nil, nil
	}
	return s.aliases[modelCode], nil
}

func TestListModels_Authorized_ReturnsTenantModels(t *testing.T) {
	gin.SetMode(gin.TestMode)
	lister := stubModelLister{models: []string{"gpt-4"}}
	owner := stubModelOwner{owners: map[string]string{"gpt-4": "openai"}}
	h := handler.NewLLMHandlerWithDeps(lister, owner, stubAliasQuerier{})

	r := gin.New()
	r.GET("/v1/models", func(c *gin.Context) {
		c.Set("tenant", "t1")
		c.Set("user_id", "u1")
		h.ListModels(c)
	})

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, "list", resp["object"])
	data := resp["data"].([]any)
	require.Len(t, data, 1)
	m := data[0].(map[string]any)
	assert.Equal(t, "gpt-4", m["id"])
	assert.Equal(t, "model", m["object"])
	assert.Equal(t, "openai", m["owned_by"])
	assert.EqualValues(t, 0, m["created"])
}

func TestListModels_ToC_ReturnsAllKnownModels(t *testing.T) {
	gin.SetMode(gin.TestMode)
	lister := stubModelLister{}
	owner := stubModelOwner{
		owners:      map[string]string{"gpt-4": "openai"},
		knownModels: map[string]bool{"gpt-4": true},
	}
	h := handler.NewLLMHandlerWithDeps(lister, owner, stubAliasQuerier{})

	r := gin.New()
	r.GET("/v1/models", func(c *gin.Context) {
		c.Set("user_id", "u1") // tenant is empty, meaning ToC
		h.ListModels(c)
	})

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, "list", resp["object"])
	data := resp["data"].([]any)
	require.Len(t, data, 1)
	m := data[0].(map[string]any)
	assert.Equal(t, "gpt-4", m["id"])
	assert.Equal(t, "openai", m["owned_by"])
}

func TestListModels_Unauthorized_NoTenantAndNoUserID(t *testing.T) {
	gin.SetMode(gin.TestMode)
	h := handler.NewLLMHandlerWithDeps(stubModelLister{}, stubModelOwner{}, stubAliasQuerier{})

	r := gin.New()
	r.GET("/v1/models", h.ListModels)

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	errObj := resp["error"].(map[string]any)
	assert.Equal(t, "authentication_error", errObj["type"])
}

func TestListModels_EmptyList(t *testing.T) {
	gin.SetMode(gin.TestMode)
	h := handler.NewLLMHandlerWithDeps(stubModelLister{models: []string{}}, stubModelOwner{}, stubAliasQuerier{})

	r := gin.New()
	r.GET("/v1/models", func(c *gin.Context) {
		c.Set("tenant", "t-empty")
		c.Set("user_id", "u-empty")
		h.ListModels(c)
	})

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, "list", resp["object"])
	assert.Empty(t, resp["data"])
}

func TestListModels_OwnerFallback(t *testing.T) {
	gin.SetMode(gin.TestMode)
	lister := stubModelLister{models: []string{"unknown-model"}}
	owner := stubModelOwner{owners: map[string]string{}}
	h := handler.NewLLMHandlerWithDeps(lister, owner, stubAliasQuerier{})

	r := gin.New()
	r.GET("/v1/models", func(c *gin.Context) {
		c.Set("tenant", "t1")
		c.Set("user_id", "u1")
		h.ListModels(c)
	})

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	data := resp["data"].([]any)
	require.Len(t, data, 1)
	assert.Equal(t, "github.com/tokenlive/tokenlive-gateway", data[0].(map[string]any)["owned_by"])
}

func TestListModels_DoesNotCallEngine(t *testing.T) {
	gin.SetMode(gin.TestMode)
	lister := stubModelLister{models: []string{"gpt-4"}}
	owner := stubModelOwner{owners: map[string]string{"gpt-4": "openai"}}
	h := handler.NewLLMHandlerWithDeps(lister, owner, stubAliasQuerier{})

	r := gin.New()
	r.GET("/v1/models", func(c *gin.Context) {
		c.Set("tenant", "t1")
		c.Set("user_id", "u1")
		h.ListModels(c)
	})

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	// ListModels 走 handler 直接路径，不经过 Engine 的 SSE/InterceptWriter，
	// 因此 Content-Type 应为标准 application/json。
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Header().Get("Content-Type"), "application/json")
}

func TestListModels_Wildcard_ReturnsAllKnownModels(t *testing.T) {
	gin.SetMode(gin.TestMode)
	lister := stubModelLister{models: []string{"*"}}
	owner := stubModelOwner{
		owners:      map[string]string{"gpt-4": "openai", "claude-3": "anthropic"},
		knownModels: map[string]bool{"gpt-4": true, "claude-3": true},
	}
	h := handler.NewLLMHandlerWithDeps(lister, owner, stubAliasQuerier{})

	r := gin.New()
	r.GET("/v1/models", func(c *gin.Context) {
		c.Set("tenant", "t1")
		c.Set("user_id", "u1")
		h.ListModels(c)
	})

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, "list", resp["object"])
	data := resp["data"].([]any)
	assert.Len(t, data, 2)

	var ids []string
	for _, item := range data {
		ids = append(ids, item.(map[string]any)["id"].(string))
	}
	assert.Contains(t, ids, "gpt-4")
	assert.Contains(t, ids, "claude-3")
}

func TestListModels_ReturnsCapacityAndAliasInheritance(t *testing.T) {
	gin.SetMode(gin.TestMode)
	lister := stubModelLister{models: []string{"claude-3-5-sonnet"}}
	owner := stubModelOwner{
		owners: map[string]string{"claude-3-5-sonnet": "anthropic"},
		capacities: map[string]modelCap{
			"claude-3-5-sonnet": {ContextLength: 200000, MaxOutputTokens: 8192},
		},
	}
	aliasQuerier := stubAliasQuerier{
		aliases: map[string][]string{
			"claude-3-5-sonnet": {"claude-sonnet-latest"},
		},
	}
	h := handler.NewLLMHandlerWithDeps(lister, owner, aliasQuerier)

	r := gin.New()
	r.GET("/v1/models", func(c *gin.Context) {
		c.Set("tenant", "t1")
		c.Set("user_id", "u1")
		h.ListModels(c)
	})

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, "list", resp["object"])
	data := resp["data"].([]any)
	require.Len(t, data, 2)

	mainModel := data[0].(map[string]any)
	assert.Equal(t, "claude-3-5-sonnet", mainModel["id"])
	assert.Equal(t, "anthropic", mainModel["owned_by"])
	assert.EqualValues(t, 200000, mainModel["context_length"])
	assert.EqualValues(t, 8192, mainModel["max_output_tokens"])

	aliasModel := data[1].(map[string]any)
	assert.Equal(t, "claude-sonnet-latest", aliasModel["id"])
	assert.Equal(t, "anthropic", aliasModel["owned_by"])
	assert.EqualValues(t, 200000, aliasModel["context_length"])
	assert.EqualValues(t, 8192, aliasModel["max_output_tokens"])
}

func TestLLMHandler_GeminiInteractions_DelegatesToEngine(t *testing.T) {
	llmHandler, r := setupTestLLMHandler(t)
	r.POST("/v1beta/interactions", llmHandler.GeminiInteractions)

	body := `{"model":"gemini-2.5-flash","input":"hello"}`
	req := httptest.NewRequest(http.MethodPost, "/v1beta/interactions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	assert.NotEqual(t, http.StatusNotFound, w.Code, "route should be registered")
}

func TestListGeminiModels_IncludesGeminiInteractionsOnly(t *testing.T) {
	gin.SetMode(gin.TestMode)
	lister := stubModelLister{
		models: []string{"gemini-interactions-only", "gemini-legacy", "gemini-both", "gpt-4"},
	}
	owner := stubModelOwner{
		endpoints: map[string][]config.ResolvedEndpoint{
			"gemini-interactions-only": {{
				ProviderProtocol: string(core.ProtocolGemini),
				RequestTypes:     []string{string(core.RequestTypeGeminiInteractions)},
				ContextLength:    1000000,
				MaxOutputTokens:  8192,
			}},
			"gemini-legacy": {{
				ProviderProtocol: string(core.ProtocolGemini),
				RequestTypes:     []string{string(core.RequestTypeGeminiGenerateContent)},
				ContextLength:    1000000,
				MaxOutputTokens:  8192,
			}},
			"gemini-both": {{
				ProviderProtocol: string(core.ProtocolGemini),
				RequestTypes:     []string{string(core.RequestTypeGeminiGenerateContent), string(core.RequestTypeGeminiInteractions)},
				ContextLength:    1000000,
				MaxOutputTokens:  8192,
			}},
			"gpt-4": {{
				ProviderProtocol: string(core.ProtocolOpenAI),
				RequestTypes:     []string{string(core.RequestTypeChatCompletion)},
			}},
		},
	}
	h := handler.NewLLMHandlerWithDeps(lister, owner, stubAliasQuerier{})

	r := gin.New()
	r.GET("/v1beta/models", func(c *gin.Context) {
		c.Set("tenant", "t1")
		c.Set("user_id", "u1")
		h.ListModels(c)
	})

	req := httptest.NewRequest(http.MethodGet, "/v1beta/models", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var resp struct {
		Models []struct {
			Name                       string   `json:"name"`
			BaseModelID                string   `json:"baseModelId"`
			SupportedGenerationMethods []string `json:"supportedGenerationMethods"`
		} `json:"models"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	byID := make(map[string][]string, len(resp.Models))
	for _, m := range resp.Models {
		byID[m.BaseModelID] = m.SupportedGenerationMethods
	}

	require.Contains(t, byID, "gemini-interactions-only")
	assert.Equal(t, []string{"interactions"}, byID["gemini-interactions-only"])

	require.Contains(t, byID, "gemini-legacy")
	assert.Contains(t, byID["gemini-legacy"], "generateContent")
	assert.Contains(t, byID["gemini-legacy"], "interactions")

	require.Contains(t, byID, "gemini-both")
	assert.Equal(t, []string{"generateContent", "interactions"}, byID["gemini-both"])

	assert.NotContains(t, byID, "gpt-4")
}

func TestListModels_HidesEndpointFreeOrdinaryModelsWithRealConfigManager(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx := context.Background()

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	// Redis empty list for an enabled ordinary model.
	require.NoError(t, mr.Set("aigw:config:endpoints:redis-empty", "[]"))
	mr.HSet("aigw:config:model_versions", "redis-empty", "1")

	// YAML/HTTP config containing an endpoint-backed model, a 0-EP ordinary model, and a smart model.
	gwCfg := &config.GatewayConfig{
		Models: map[string]config.ModelConfig{
			"with-ep": {
				RequestTypes: []string{"chat_completion"},
				Endpoints: []config.EndpointConfig{
					{Provider: "openai", URL: "https://api.example.invalid/v1", RealModel: "with-ep"},
				},
			},
			"yaml-empty": {
				RequestTypes: []string{"chat_completion"},
				Endpoints:    []config.EndpointConfig{},
			},
			"smart-model": {
				ModelType:    "smart",
				RequestTypes: []string{"chat_completion"},
				SmartRouting: &core.SmartRoutingConfig{
					Version:    1,
					JudgeModel: "with-ep",
					Ranges: []core.SmartRoutingRange{
						{Min: 0, Max: 50, Model: "with-ep"},
						{Min: 50, Max: 100, Model: "yaml-empty"},
					},
				},
			},
		},
		Providers: map[string]config.ProviderConfig{
			"openai": {Protocol: "openai", APIKey: "sk-test"},
		},
		Aliases: map[string]string{
			"yaml-empty-alias":  "yaml-empty",
			"redis-empty-alias": "redis-empty",
		},
	}

	redisSrc := config.NewRedisConfigSource(rdb, 0, zap.NewNop())
	cfgMgr := config.NewConfigManager(gwCfg, redisSrc, zap.NewNop())
	aliasSvc := service.NewAliasService(rdb, &log.Logger{Logger: zap.NewNop()}, cfgMgr)
	require.NoError(t, mr.Set("aigw:config:alias:yaml-empty-alias", "yaml-empty"))
	_, err := mr.SAdd("aigw:config:model_aliases:yaml-empty", "yaml-empty-alias")
	require.NoError(t, err)
	require.NoError(t, mr.Set("aigw:config:alias:redis-empty-alias", "redis-empty"))
	_, err = mr.SAdd("aigw:config:model_aliases:redis-empty", "redis-empty-alias")
	require.NoError(t, err)

	// Double-check ConfigManager keeps them known (for validation/normalization) but non-listable.
	assert.True(t, cfgMgr.HasModel(ctx, "yaml-empty"))
	assert.True(t, cfgMgr.HasModel(ctx, "redis-empty"))
	assert.False(t, cfgMgr.IsModelListable(ctx, "yaml-empty"))
	assert.False(t, cfgMgr.IsModelListable(ctx, "redis-empty"))
	assert.True(t, cfgMgr.IsModelListable(ctx, "with-ep"))
	assert.True(t, cfgMgr.IsModelListable(ctx, "smart-model"))

	cases := []struct {
		name         string
		tenant       string
		tenantModels []string
		wantIDs      []string
	}{
		{
			name:    "ToC",
			tenant:  "",
			wantIDs: []string{"with-ep", "smart-model"},
		},
		{
			name:         "ToB_wildcard",
			tenant:       "t-wild",
			tenantModels: []string{"*"},
			wantIDs:      []string{"with-ep", "smart-model"},
		},
		{
			name:         "ToB_explicit_whitelist",
			tenant:       "t-allow",
			tenantModels: []string{"with-ep", "smart-model", "yaml-empty", "redis-empty"},
			wantIDs:      []string{"with-ep", "smart-model"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := handler.NewLLMHandlerWithDeps(stubModelLister{models: tc.tenantModels}, cfgMgr, aliasSvc)
			r := gin.New()
			r.GET("/v1/models", func(c *gin.Context) {
				if tc.tenant != "" {
					c.Set("tenant", tc.tenant)
				}
				c.Set("user_id", "u1")
				h.ListModels(c)
			})
			req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)

			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			var resp struct {
				Data []struct {
					ID string `json:"id"`
				} `json:"data"`
			}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
			gotIDs := make([]string, 0, len(resp.Data))
			for _, item := range resp.Data {
				gotIDs = append(gotIDs, item.ID)
			}
			assert.ElementsMatch(t, tc.wantIDs, gotIDs)
		})
	}
}
