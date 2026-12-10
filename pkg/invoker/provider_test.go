package invoker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
)

// mockProvider 实现 Provider 接口，用于测试
type mockProvider struct {
	name         string
	providerType core.ProviderType
	apis         []core.RequestType
	invokeErr    error
	onInvoke     func(*core.GatewayContext) error
	healthErr    error
	validateErr  error
}

func (m *mockProvider) Name() string                     { return m.name }
func (m *mockProvider) Type() core.ProviderType          { return m.providerType }
func (m *mockProvider) RequestTypes() []core.RequestType { return m.apis }
func (m *mockProvider) Invoke(gctx *core.GatewayContext) error {
	if m.onInvoke != nil {
		return m.onInvoke(gctx)
	}
	return m.invokeErr
}
func (m *mockProvider) HealthCheck(ctx context.Context) error  { return m.healthErr }
func (m *mockProvider) ValidateConfig() error                  { return m.validateErr }

// 编译时检查：mockProvider 实现 Provider 接口
var _ core.Provider = (*mockProvider)(nil)

func TestProviderInvoker_Invoke_SetsFields(t *testing.T) {
	provider := &mockProvider{
		name:         "test-openai",
		providerType: core.ProviderOpenAI,
		apis:         []core.RequestType{core.RequestTypeChatCompletion},
	}
	ep := &core.Endpoint{ID: "ep-1", Provider: "openai"}
	pi := NewProviderInvoker(provider, ep)

	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	gctx := core.AcquireContext(w, r)
	defer core.ReleaseContext(gctx)

	before := time.Now()
	err := pi.Invoke(gctx)
	after := time.Now()

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if gctx.SelectedInvoker != pi {
		t.Error("expected SelectedInvoker to be set to pi")
	}
	if gctx.SelectedEndpoint != ep {
		t.Errorf("expected SelectedEndpoint to be ep-1, got %v", gctx.SelectedEndpoint)
	}
	if gctx.UpstreamConnect.Before(before) || gctx.UpstreamConnect.After(after) {
		t.Errorf("UpstreamConnect %v not in range [%v, %v]", gctx.UpstreamConnect, before, after)
	}
}

func TestProviderInvoker_Invoke_NilProvider(t *testing.T) {
	ep := &core.Endpoint{ID: "ep-nil", Provider: "unknown"}
	pi := NewProviderInvoker(nil, ep)

	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	gctx := core.AcquireContext(w, r)
	defer core.ReleaseContext(gctx)

	before := time.Now()
	err := pi.Invoke(gctx)
	after := time.Now()

	if err != nil {
		t.Fatalf("expected no error for nil provider, got %v", err)
	}
	if gctx.SelectedInvoker != pi {
		t.Error("expected SelectedInvoker to be set to pi")
	}
	if gctx.SelectedEndpoint != ep {
		t.Errorf("expected SelectedEndpoint to be ep-nil, got %v", gctx.SelectedEndpoint)
	}
	if gctx.UpstreamConnect.Before(before) || gctx.UpstreamConnect.After(after) {
		t.Errorf("UpstreamConnect %v not in range [%v, %v]", gctx.UpstreamConnect, before, after)
	}
}

func TestProviderInvoker_Invoke_ProviderError(t *testing.T) {
	expectedErr := errors.New("upstream unavailable")
	provider := &mockProvider{
		name:      "failing-provider",
		invokeErr: expectedErr,
	}
	ep := &core.Endpoint{ID: "ep-err", Provider: "test"}
	pi := NewProviderInvoker(provider, ep)

	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	gctx := core.AcquireContext(w, r)
	defer core.ReleaseContext(gctx)

	err := pi.Invoke(gctx)
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected error %v, got %v", expectedErr, err)
	}
	if gctx.SelectedInvoker != pi {
		t.Error("expected SelectedInvoker to be set even on error")
	}
}

func TestProviderInterface_Constants(t *testing.T) {
	if core.ProviderOpenAI != "openai" {
		t.Errorf("expected ProviderOpenAI='openai', got %s", core.ProviderOpenAI)
	}
	if core.ProviderAnthropic != "anthropic" {
		t.Errorf("expected ProviderAnthropic='anthropic', got %s", core.ProviderAnthropic)
	}
}

func TestProviderInvoker_CreatedByLB_WithoutProvider(t *testing.T) {
	// 模拟 LB 的典型用法：只设置 Endpoint，不设置 Provider
	ep := &core.Endpoint{ID: "lb-ep", Provider: "openai"}
	pi := NewProviderInvoker(nil, ep)

	if pi.Provider != nil {
		t.Error("expected Provider to be nil when created by LB without setting Provider")
	}

	// Invoke 应该是 no-op，不 panic
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	gctx := core.AcquireContext(w, r)
	defer core.ReleaseContext(gctx)

	err := pi.Invoke(gctx)
	if err != nil {
		t.Fatalf("expected no error for LB-created invoker, got %v", err)
	}
}

func TestProviderInvoker_InteractionsModelRewriteOnlyOnCreate(t *testing.T) {
	ep := &core.Endpoint{
		ID:               "ep-gemini",
		Provider:         "gemini",
		ProviderProtocol: "gemini",
		Model:            "gemini-2.5-flash",
		UpstreamModel:    "gemini-2.5-flash-preview",
	}

	t.Run("create rewrites model in RawBody and restores afterwards", func(t *testing.T) {
		var seenModel string
		var seenBodyModel string
		var seenInput string
		provider := &mockProvider{
			name:         "gemini",
			providerType: core.ProviderGemini,
			apis:         []core.RequestType{core.RequestTypeGeminiInteractions},
			onInvoke: func(gctx *core.GatewayContext) error {
				seenModel = gctx.Model
				var payload struct {
					Model string `json:"model"`
					Input string `json:"input"`
				}
				if err := json.Unmarshal(gctx.RawBody, &payload); err != nil {
					return err
				}
				seenBodyModel = payload.Model
				seenInput = payload.Input
				return nil
			},
		}
		pi := NewProviderInvoker(provider, ep)

		origBody := []byte(`{"model":"gemini-2.5-flash","input":"hello"}`)
		gctx := &core.GatewayContext{
			Ctx:           context.Background(),
			RequestType:   core.RequestTypeGeminiInteractions,
			InteractionOp: core.InteractionOpCreate,
			Model:         "gemini-2.5-flash",
			OriginalModel: "gemini-2.5-flash",
			RawBody:       origBody,
		}

		if err := pi.Invoke(gctx); err != nil {
			t.Fatalf("Invoke: %v", err)
		}
		if seenModel != "gemini-2.5-flash-preview" {
			t.Fatalf("seen gctx.Model = %q, want %q", seenModel, "gemini-2.5-flash-preview")
		}
		if seenBodyModel != "gemini-2.5-flash-preview" {
			t.Fatalf("seen body model = %q, want %q", seenBodyModel, "gemini-2.5-flash-preview")
		}
		if seenInput != "hello" {
			t.Fatalf("seen input = %q, want %q", seenInput, "hello")
		}
		if gctx.Model != "gemini-2.5-flash" {
			t.Fatalf("restored gctx.Model = %q, want %q", gctx.Model, "gemini-2.5-flash")
		}
		if string(gctx.RawBody) != string(origBody) {
			t.Fatalf("restored RawBody = %s, want %s", gctx.RawBody, origBody)
		}
	})

	for _, op := range []core.InteractionOp{
		core.InteractionOpGet,
		core.InteractionOpCancel,
		core.InteractionOpDelete,
	} {
		t.Run(string(op)+" leaves empty RawBody untouched", func(t *testing.T) {
			var seenRawBody []byte
			var seenModel string
			provider := &mockProvider{
				name:         "gemini",
				providerType: core.ProviderGemini,
				apis:         []core.RequestType{core.RequestTypeGeminiInteractions},
				onInvoke: func(gctx *core.GatewayContext) error {
					seenModel = gctx.Model
					seenRawBody = append([]byte(nil), gctx.RawBody...)
					return nil
				},
			}
			pi := NewProviderInvoker(provider, ep)

			gctx := &core.GatewayContext{
				Ctx:           context.Background(),
				RequestType:   core.RequestTypeGeminiInteractions,
				InteractionOp: op,
				InteractionID: "int_1",
				Model:         "gemini-2.5-flash",
				OriginalModel: "gemini-2.5-flash",
			}
			if err := pi.Invoke(gctx); err != nil {
				t.Fatalf("Invoke: %v", err)
			}
			if seenModel != "gemini-2.5-flash-preview" {
				t.Fatalf("seen gctx.Model = %q, want %q", seenModel, "gemini-2.5-flash-preview")
			}
			if len(seenRawBody) != 0 {
				t.Fatalf("expected empty RawBody for %s, got %q", op, seenRawBody)
			}
		})
	}

	t.Run("cancel with non-empty RawBody does not inject model", func(t *testing.T) {
		var seenRawBody string
		provider := &mockProvider{
			name:         "gemini",
			providerType: core.ProviderGemini,
			apis:         []core.RequestType{core.RequestTypeGeminiInteractions},
			onInvoke: func(gctx *core.GatewayContext) error {
				seenRawBody = string(gctx.RawBody)
				return nil
			},
		}
		pi := NewProviderInvoker(provider, ep)

		gctx := &core.GatewayContext{
			Ctx:           context.Background(),
			RequestType:   core.RequestTypeGeminiInteractions,
			InteractionOp: core.InteractionOpCancel,
			InteractionID: "int_1",
			Model:         "gemini-2.5-flash",
			OriginalModel: "gemini-2.5-flash",
			RawBody:       []byte(`{}`),
		}
		if err := pi.Invoke(gctx); err != nil {
			t.Fatalf("Invoke: %v", err)
		}
		if seenRawBody != `{}` {
			t.Fatalf("expected RawBody untouched as {}, got %s", seenRawBody)
		}
	})
}
