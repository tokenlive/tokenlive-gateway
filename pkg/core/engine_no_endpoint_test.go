package core_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tokenlive/tokenlive-gateway/internal/service"
	"github.com/tokenlive/tokenlive-gateway/pkg/config"
	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/filters/inbound"
	"github.com/tokenlive/tokenlive-gateway/pkg/invoker"
	"github.com/tokenlive/tokenlive-gateway/pkg/log"
	"github.com/tokenlive/tokenlive-gateway/pkg/policy"
	"github.com/tokenlive/tokenlive-gateway/pkg/store"
	"go.uber.org/zap"
)

type testAuthoritativeAdapter struct {
	mgr *config.ConfigManager
}

func (a *testAuthoritativeAdapter) HasModel(ctx context.Context, model string) bool {
	return a.mgr != nil && a.mgr.HasModel(ctx, model)
}

func (a *testAuthoritativeAdapter) GetEndpoints(ctx context.Context, model string) []core.DynamicEndpoint {
	eps := a.mgr.GetEndpoints(ctx, model)
	res := make([]core.DynamicEndpoint, len(eps))
	for i, ep := range eps {
		res[i] = core.DynamicEndpoint{
			ID:               ep.ID,
			Code:             ep.Code,
			ProviderName:     ep.ProviderName,
			ProviderCode:     ep.ProviderCode,
			ProviderProtocol: ep.ProviderProtocol,
			URL:              ep.URL,
			APIKey:           ep.APIKey,
			RealModel:        ep.RealModel,
			Weight:           ep.Weight,
			Priority:         ep.Priority,
			RequestTypes:     ep.RequestTypes,
		}
	}
	return res
}

type testStaticModelLB struct{}

func (testStaticModelLB) Select(_ *core.GatewayContext, endpoints []*core.Endpoint) core.Invoker {
	if len(endpoints) == 0 {
		return nil
	}
	return &testStaticEndpointInvoker{ep: endpoints[0]}
}

type testStaticEndpointInvoker struct {
	ep *core.Endpoint
}

func (i *testStaticEndpointInvoker) Invoke(gctx *core.GatewayContext) error {
	gctx.Response = map[string]interface{}{"id": "fallback-response", "model": gctx.Model}
	return nil
}

func (i *testStaticEndpointInvoker) Endpoint() *core.Endpoint { return i.ep }

func newNoEndpointEngineFixture(t *testing.T, gwCfg *config.GatewayConfig, rdb *redis.Client, reqPolicy *policy.Policy) (*core.Engine, *config.ConfigManager, *config.RedisConfigSource) {
	t.Helper()
	var redisSrc *config.RedisConfigSource
	if rdb != nil {
		redisSrc = config.NewRedisConfigSource(rdb, 0, zap.NewNop())
	}
	manager := config.NewConfigManager(gwCfg, redisSrc, zap.NewNop())
	logger := &log.Logger{Logger: zap.NewNop()}
	modelSvc := service.NewModelService(rdb, logger, viper.New())
	modelSvc.SetConfigManager(manager)
	aliases := service.NewAliasService(rdb, logger, manager)
	state := store.NewMemoryStateStore()

	dynamicDisc := core.NewDynamicDiscovery()
	dynamicDisc.SetDynamicProvider(&testAuthoritativeAdapter{mgr: manager})
	staticDisc := core.NewStaticDiscovery()
	discovery := core.NewCompositeDiscovery([]core.Discovery{dynamicDisc, staticDisc})

	engineCfg := &core.EngineConfig{Pipelines: make(map[string]*core.PipelineConfig)}
	for _, protocol := range engineModelValidationProtocols() {
		name := string(protocol.requestType)
		engineCfg.Pipelines[name] = &core.PipelineConfig{
			Name:           name,
			RequestTypes:   []core.RequestType{protocol.requestType},
			InboundFilters: []string{"auth", "validate"},
			Invoker:        core.InvokerConfig{Type: "cluster", LoadBalancer: "round_robin"},
		}
	}

	engine := core.NewEngine(engineCfg, discovery, state, &mockPolicyProvider{policy: reqPolicy}, zap.NewNop())
	t.Cleanup(func() {
		_ = engine.Close()
	})
	engine.SetAliasService(aliases)
	engine.SetInvokerBuilder(invoker.NewBuilder())
	engine.RegisterLoadBalancerFactory("round_robin", func(_ core.StateStore) core.LoadBalancer {
		return testStaticModelLB{}
	})
	engine.RegisterFilter("auth", inbound.NewAuthFilter())
	engine.RegisterFilter("validate", inbound.NewValidateFilter(modelSvc))
	require.NoError(t, engine.Init())
	return engine, manager, redisSrc
}

func assertNoEndpointErrorResponse(t *testing.T, resp *httptest.ResponseRecorder, protocol engineModelValidationProtocol, wantStatus int, wantMsg string) {
	t.Helper()
	assert.Equal(t, wantStatus, resp.Code, "body=%s", resp.Body.String())
	assert.Equal(t, "application/json", resp.Header().Get("Content-Type"))
	if protocol.requestType == core.RequestTypeMessages {
		errType := "invalid_request_error"
		if wantStatus == http.StatusServiceUnavailable {
			errType = "api_error"
		}
		assert.JSONEq(t, fmt.Sprintf(`{"type":"error","error":{"type":%q,"message":%q}}`, errType, wantMsg), resp.Body.String())
		return
	}
	assert.JSONEq(t, fmt.Sprintf(`{"error":{"code":%d,"message":%q,"type":"gateway_error"}}`, wantStatus, wantMsg), resp.Body.String())
}

func TestEngineNoEndpoint_Returns503AcrossSourcesAndProtocols(t *testing.T) {
	sources := []struct {
		name  string
		setup func(t *testing.T) (*config.GatewayConfig, *redis.Client, *miniredis.Miniredis)
	}{
		{
			name: "yaml_or_http_empty_endpoints",
			setup: func(t *testing.T) (*config.GatewayConfig, *redis.Client, *miniredis.Miniredis) {
				cfg := &config.GatewayConfig{
					Models: map[string]config.ModelConfig{
						"GLM-5.4": {
							RequestTypes: []string{"chat_completion", "responses", "messages"},
							Endpoints:    []config.EndpointConfig{},
						},
					},
				}
				return cfg, nil, nil
			},
		},
		{
			name: "redis_empty_endpoints",
			setup: func(t *testing.T) (*config.GatewayConfig, *redis.Client, *miniredis.Miniredis) {
				mr := miniredis.RunT(t)
				rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
				t.Cleanup(func() { _ = rdb.Close() })
				require.NoError(t, mr.Set("aigw:config:endpoints:GLM-5.4", "[]"))
				mr.HSet("aigw:config:model_versions", "GLM-5.4", "1")
				return &config.GatewayConfig{}, rdb, mr
			},
		},
	}

	for _, src := range sources {
		t.Run(src.name, func(t *testing.T) {
			gwCfg, rdb, _ := src.setup(t)
			reqPolicy := &policy.Policy{Permissions: []string{"*"}, Billing: &policy.BillingPolicy{}}
			engine, _, _ := newNoEndpointEngineFixture(t, gwCfg, rdb, reqPolicy)

			for _, protocol := range engineModelValidationProtocols() {
				t.Run(protocol.name, func(t *testing.T) {
					req := httptest.NewRequest(http.MethodPost, protocol.path, strings.NewReader(fmt.Sprintf(protocol.bodyFormat, "GLM-5.4")))
					req.Header.Set("Content-Type", "application/json")
					req.Header.Set("Authorization", "Bearer fixture-key")
					req.Header.Set("X-User-ID", "user-fixture")
					resp := httptest.NewRecorder()
					engine.HandleRequest(resp, req)
					assertNoEndpointErrorResponse(t, resp, protocol, http.StatusServiceUnavailable, "no available endpoint for model: GLM-5.4")
				})
			}
		})
	}
}

func TestEngineNoEndpoint_TriggersFallbackAndDisabledReturns400(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	gwCfg := &config.GatewayConfig{
		Models: map[string]config.ModelConfig{
			"GLM-5.4": {
				RequestTypes: []string{"chat_completion"},
				Endpoints:    []config.EndpointConfig{},
			},
			"backup-model": {
				RequestTypes: []string{"chat_completion"},
				Endpoints: []config.EndpointConfig{
					{ID: "ep-backup", Provider: "provider-fixture", URL: "https://upstream.invalid/v1", RealModel: "backup-model"},
				},
			},
		},
		Providers: map[string]config.ProviderConfig{
			"provider-fixture": {Protocol: "openai", APIKey: "k"},
		},
	}

	fallbackPolicy := &policy.Policy{
		Permissions: []string{"*"},
		Billing:     &policy.BillingPolicy{},
		InvocationPolicy: &policy.InvocationPolicy{
			FallbackPolicy: &policy.FallbackPolicy{Targets: []string{"backup-model"}},
		},
	}
	protocol := engineModelValidationProtocols()[0]
	engine, manager, _ := newNoEndpointEngineFixture(t, gwCfg, rdb, fallbackPolicy)

	req := httptest.NewRequest(http.MethodPost, protocol.path, strings.NewReader(fmt.Sprintf(protocol.bodyFormat, "GLM-5.4")))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer fixture-key")
	req.Header.Set("X-User-ID", "user-fixture")
	resp := httptest.NewRecorder()
	engine.HandleRequest(resp, req)
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	assert.JSONEq(t, `{"id":"fallback-response","model":"backup-model"}`, resp.Body.String())

	// Removing/disabling the model returns 400 unknown model again.
	manager.UpdateYAMLConfig(&config.GatewayConfig{})
	req2 := httptest.NewRequest(http.MethodPost, protocol.path, strings.NewReader(fmt.Sprintf(protocol.bodyFormat, "GLM-5.4")))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Authorization", "Bearer fixture-key")
	req2.Header.Set("X-User-ID", "user-fixture")
	resp2 := httptest.NewRecorder()
	engine.HandleRequest(resp2, req2)
	assertNoEndpointErrorResponse(t, resp2, protocol, http.StatusBadRequest, "unknown model: GLM-5.4")
}

func TestEngineNoEndpoint_CaseInsensitiveModelReturns503(t *testing.T) {
	gwCfg := &config.GatewayConfig{
		Models: map[string]config.ModelConfig{
			"glm-5.4": {
				RequestTypes: []string{"chat_completion"},
				Endpoints:    []config.EndpointConfig{},
			},
		},
	}
	reqPolicy := &policy.Policy{Permissions: []string{"*"}, Billing: &policy.BillingPolicy{}}
	protocol := engineModelValidationProtocols()[0]
	engine, _, _ := newNoEndpointEngineFixture(t, gwCfg, nil, reqPolicy)

	req := httptest.NewRequest(http.MethodPost, protocol.path, strings.NewReader(fmt.Sprintf(protocol.bodyFormat, "GLM-5.4")))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer fixture-key")
	req.Header.Set("X-User-ID", "user-fixture")
	resp := httptest.NewRecorder()
	engine.HandleRequest(resp, req)
	assertNoEndpointErrorResponse(t, resp, protocol, http.StatusServiceUnavailable, "no available endpoint for model: glm-5.4")
}
