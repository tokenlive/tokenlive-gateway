package middleware

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

type fakeAPIKeyValidator struct{}

func (fakeAPIKeyValidator) VerifyKey(context.Context, string) (string, string, string, string, string, string, error) {
	return "usr_1", "tenant_a", "wsp_1", "tenant_a", "ak_1", "hash_1", nil
}

func TestAuthMiddlewareInjectsAPIKeyIdentityHeaders(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.Use(NewAuthMiddleware(&AuthConfig{
		Validator: fakeAPIKeyValidator{},
		Logger:    zap.NewNop(),
	}))
	router.GET("/ping", func(c *gin.Context) {
		if got := c.Request.Header.Get("X-API-Key-ID"); got != "ak_1" {
			t.Fatalf("X-API-Key-ID = %q, want ak_1", got)
		}
		if got := c.Request.Header.Get("X-API-Key-Hash"); got != "hash_1" {
			t.Fatalf("X-API-Key-Hash = %q, want hash_1", got)
		}
		c.Status(http.StatusNoContent)
	})

	req := httptest.NewRequest(http.MethodGet, "/ping", nil)
	req.Header.Set("Authorization", "Bearer tl_live_test")
	rec := httptest.NewRecorder()

	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNoContent)
	}
}

func TestExtractAPIKey_GeminiInteractionsRoutes(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cases := []struct {
		method string
		route  string
		target string
	}{
		{http.MethodPost, "/v1/interactions", "/v1/interactions"},
		{http.MethodGet, "/v1/interactions/:id", "/v1/interactions/int_1"},
		{http.MethodPost, "/v1/interactions/:id/cancel", "/v1/interactions/int_1/cancel"},
		{http.MethodDelete, "/v1/interactions/:id", "/v1/interactions/int_1"},
		{http.MethodPost, "/v1beta/interactions", "/v1beta/interactions"},
		{http.MethodGet, "/v1beta/interactions/:id", "/v1beta/interactions/int_1"},
		{http.MethodPost, "/v1beta/interactions/:id/cancel", "/v1beta/interactions/int_1/cancel"},
		{http.MethodDelete, "/v1beta/interactions/:id", "/v1beta/interactions/int_1"},
	}

	for _, tc := range cases {
		for _, authMode := range []string{"header", "query"} {
			t.Run(tc.method+"_"+tc.route+"_"+authMode, func(t *testing.T) {
				router := gin.New()
				router.Use(NewAuthMiddleware(&AuthConfig{
					Validator: fakeAPIKeyValidator{},
					Logger:    zap.NewNop(),
				}))
				router.Handle(tc.method, tc.route, func(c *gin.Context) {
					if got := c.Request.Header.Get("X-API-Key"); got != "goog-secret" {
						t.Fatalf("X-API-Key = %q, want goog-secret", got)
					}
					c.Status(http.StatusNoContent)
				})

				target := tc.target
				if authMode == "query" {
					target += "?key=goog-secret"
				}
				req := httptest.NewRequest(tc.method, target, nil)
				if authMode == "header" {
					req.Header.Set("x-goog-api-key", "goog-secret")
				}
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, req)

				if rec.Code != http.StatusNoContent {
					t.Fatalf("status = %d, want %d (body=%s)", rec.Code, http.StatusNoContent, rec.Body.String())
				}
			})
		}
	}
}
