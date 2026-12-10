package router

import (
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/spf13/viper"
	"go.uber.org/zap"

	"github.com/tokenlive/tokenlive-gateway/internal/handler"
	"github.com/tokenlive/tokenlive-gateway/pkg/log"
)

func TestInitLLMRouterRegistersImageGeneration(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cfg := viper.New()
	cfg.Set("llm.enable_auth", false)
	cfg.Set("llm.enable_logging", false)

	engine := gin.New()
	InitLLMRouter(RouterDeps{
		Logger:     &log.Logger{Logger: zap.NewNop()},
		Config:     cfg,
		LLMHandler: handler.NewLLMHandler(nil, nil, nil, nil),
	}, engine.Group("/v1"))

	for _, route := range engine.Routes() {
		if route.Method == "POST" && route.Path == "/v1/images/generations" {
			return
		}
	}
	t.Fatal("POST /v1/images/generations was not registered")
}

func TestInitLLMAndGeminiRouter_RegistersInteractionsRoutes(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cfg := viper.New()
	cfg.Set("llm.enable_auth", false)
	cfg.Set("llm.enable_logging", false)

	engine := gin.New()
	deps := RouterDeps{
		Logger:     &log.Logger{Logger: zap.NewNop()},
		Config:     cfg,
		LLMHandler: handler.NewLLMHandler(nil, nil, nil, nil),
	}
	InitLLMRouter(deps, engine.Group("/v1"))
	InitGeminiRouter(deps, engine.Group("/v1beta"))

	registered := make(map[string]bool)
	for _, route := range engine.Routes() {
		registered[route.Method+" "+route.Path] = true
	}

	expected := []string{
		"POST /v1/interactions",
		"GET /v1/interactions/:id",
		"POST /v1/interactions/:id/cancel",
		"DELETE /v1/interactions/:id",
		"POST /v1beta/interactions",
		"GET /v1beta/interactions/:id",
		"POST /v1beta/interactions/:id/cancel",
		"DELETE /v1beta/interactions/:id",
	}
	for _, routeKey := range expected {
		if !registered[routeKey] {
			t.Fatalf("expected route %q to be registered", routeKey)
		}
	}
}
