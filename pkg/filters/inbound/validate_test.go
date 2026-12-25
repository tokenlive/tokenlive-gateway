package inbound

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
)

type mockModelValidator func(ctx context.Context, model string, tenant string, userID string) (bool, error)

func (m mockModelValidator) ValidateModel(ctx context.Context, model string, tenant string, userID string) (bool, error) {
	return m(ctx, model, tenant, userID)
}

func TestValidateFilter_MissingMessages(t *testing.T) {
	knownModels := map[string]bool{"gpt-4": true}
	validator := mockModelValidator(func(ctx context.Context, model string, tenant string, userID string) (bool, error) {
		return knownModels[model], nil
	})
	f := NewValidateFilter(validator)

	gctx := &core.GatewayContext{
		Model:       "gpt-4",
		RequestType: core.RequestTypeChatCompletion,
		RawBody:     []byte(`{"model":"gpt-4","stream":false}`),
	}

	err := f.OnRequest(gctx)
	if err == nil {
		t.Fatal("expected error for missing messages")
	}
	if core.HTTPStatusCode(err) != http.StatusBadRequest {
		t.Errorf("expected status %d, got %d", http.StatusBadRequest, core.HTTPStatusCode(err))
	}
	if !strings.Contains(err.Error(), "messages") {
		t.Errorf("expected 'messages' in error, got '%s'", err.Error())
	}
}

func TestValidateFilter_EmptyMessages(t *testing.T) {
	knownModels := map[string]bool{"gpt-4": true}
	validator := mockModelValidator(func(ctx context.Context, model string, tenant string, userID string) (bool, error) {
		return knownModels[model], nil
	})
	f := NewValidateFilter(validator)

	gctx := &core.GatewayContext{
		Model:       "gpt-4",
		RequestType: core.RequestTypeChatCompletion,
		RawBody:     []byte(`{"model":"gpt-4","messages":[]}`),
	}

	err := f.OnRequest(gctx)
	if err == nil {
		t.Fatal("expected error for empty messages")
	}
	if core.HTTPStatusCode(err) != http.StatusBadRequest {
		t.Errorf("expected status %d, got %d", http.StatusBadRequest, core.HTTPStatusCode(err))
	}
	if !strings.Contains(err.Error(), "messages") {
		t.Errorf("expected 'messages' in error, got '%s'", err.Error())
	}
}

func TestValidateFilter_ValidChatRequest(t *testing.T) {
	knownModels := map[string]bool{"gpt-4": true}
	validator := mockModelValidator(func(ctx context.Context, model string, tenant string, userID string) (bool, error) {
		return knownModels[model], nil
	})
	f := NewValidateFilter(validator)

	gctx := &core.GatewayContext{
		Model:       "gpt-4",
		RequestType: core.RequestTypeChatCompletion,
		RawBody:     []byte(`{"model":"gpt-4","messages":[{"role":"user","content":"hello"}]}`),
	}

	err := f.OnRequest(gctx)
	if err != nil {
		t.Fatalf("expected no error for valid chat request, got: %v", err)
	}
}

func TestValidateFilter_Messages_MissingMaxTokens(t *testing.T) {
	knownModels := map[string]bool{"claude-sonnet-4-20250514": true}
	validator := mockModelValidator(func(ctx context.Context, model string, tenant string, userID string) (bool, error) {
		return knownModels[model], nil
	})
	f := NewValidateFilter(validator)

	gctx := &core.GatewayContext{
		Model:       "claude-sonnet-4-20250514",
		RequestType: core.RequestTypeMessages,
		RawBody:     []byte(`{"model":"claude-sonnet-4-20250514","messages":[{"role":"user","content":"hi"}]}`),
	}

	err := f.OnRequest(gctx)
	if err == nil {
		t.Fatal("expected error for missing max_tokens")
	}
	if core.HTTPStatusCode(err) != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", core.HTTPStatusCode(err))
	}
	if !strings.Contains(err.Error(), "max_tokens is required") {
		t.Errorf("expected 'max_tokens is required', got '%s'", err.Error())
	}
}

func TestValidateFilter_Messages_MaxTokensZero(t *testing.T) {
	knownModels := map[string]bool{"claude-sonnet-4-20250514": true}
	validator := mockModelValidator(func(ctx context.Context, model string, tenant string, userID string) (bool, error) {
		return knownModels[model], nil
	})
	f := NewValidateFilter(validator)

	gctx := &core.GatewayContext{
		Model:       "claude-sonnet-4-20250514",
		RequestType: core.RequestTypeMessages,
		RawBody:     []byte(`{"model":"claude-sonnet-4-20250514","messages":[{"role":"user","content":"hi"}],"max_tokens":0}`),
	}

	err := f.OnRequest(gctx)
	if err == nil {
		t.Fatal("expected error for max_tokens=0")
	}
	if core.HTTPStatusCode(err) != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", core.HTTPStatusCode(err))
	}
	if !strings.Contains(err.Error(), "must be positive") {
		t.Errorf("expected 'must be positive', got '%s'", err.Error())
	}
}

func TestValidateFilter_Messages_MissingMessages(t *testing.T) {
	knownModels := map[string]bool{"claude-sonnet-4-20250514": true}
	validator := mockModelValidator(func(ctx context.Context, model string, tenant string, userID string) (bool, error) {
		return knownModels[model], nil
	})
	f := NewValidateFilter(validator)

	gctx := &core.GatewayContext{
		Model:       "claude-sonnet-4-20250514",
		RequestType: core.RequestTypeMessages,
		RawBody:     []byte(`{"model":"claude-sonnet-4-20250514","max_tokens":100}`),
	}

	err := f.OnRequest(gctx)
	if err == nil {
		t.Fatal("expected error for missing messages")
	}
	if core.HTTPStatusCode(err) != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", core.HTTPStatusCode(err))
	}
	if !strings.Contains(err.Error(), "messages") {
		t.Errorf("expected 'messages' in error, got '%s'", err.Error())
	}
}

func TestValidateFilter_Messages_Valid(t *testing.T) {
	knownModels := map[string]bool{"claude-sonnet-4-20250514": true}
	validator := mockModelValidator(func(ctx context.Context, model string, tenant string, userID string) (bool, error) {
		return knownModels[model], nil
	})
	f := NewValidateFilter(validator)

	gctx := &core.GatewayContext{
		Model:       "claude-sonnet-4-20250514",
		RequestType: core.RequestTypeMessages,
		RawBody:     []byte(`{"model":"claude-sonnet-4-20250514","messages":[{"role":"user","content":"hi"}],"max_tokens":100}`),
	}

	err := f.OnRequest(gctx)
	if err != nil {
		t.Fatalf("expected no error for valid messages request, got: %v", err)
	}
}

func TestValidateFilter_Messages_ValidWithOptional(t *testing.T) {
	knownModels := map[string]bool{"claude-sonnet-4-20250514": true}
	validator := mockModelValidator(func(ctx context.Context, model string, tenant string, userID string) (bool, error) {
		return knownModels[model], nil
	})
	f := NewValidateFilter(validator)

	gctx := &core.GatewayContext{
		Model:       "claude-sonnet-4-20250514",
		RequestType: core.RequestTypeMessages,
		RawBody:     []byte(`{"model":"claude-sonnet-4-20250514","system":"You are helpful","messages":[{"role":"user","content":"hi"}],"max_tokens":100,"stream":true,"tools":[]}`),
	}

	err := f.OnRequest(gctx)
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

func TestValidateFilter_GeminiGenerateContent(t *testing.T) {
	knownModels := map[string]bool{"gemini-2.5-flash": true}
	validator := mockModelValidator(func(ctx context.Context, model string, tenant string, userID string) (bool, error) {
		return knownModels[model], nil
	})
	f := NewValidateFilter(validator)

	tests := []struct {
		name    string
		body    string
		wantErr string
	}{
		{
			name: "valid minimal native body",
			body: `{"contents":[{"parts":[{"text":"hi"}]}]}`,
		},
		{
			name:    "invalid JSON",
			body:    `{broken`,
			wantErr: "invalid JSON body",
		},
		{
			name:    "missing contents",
			body:    `{"generationConfig":{"temperature":0.2}}`,
			wantErr: "contents is required",
		},
		{
			name:    "empty contents",
			body:    `{"contents":[]}`,
			wantErr: "contents is required",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gctx := &core.GatewayContext{
				Model:       "gemini-2.5-flash",
				RequestType: core.RequestTypeGeminiGenerateContent,
				RawBody:     []byte(tt.body),
			}

			err := f.OnRequest(gctx)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("expected no error, got: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q", tt.wantErr)
			}
			if core.HTTPStatusCode(err) != http.StatusBadRequest {
				t.Fatalf("expected status 400, got %d", core.HTTPStatusCode(err))
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("expected error containing %q, got %q", tt.wantErr, err.Error())
			}
		})
	}
}

func TestValidateFilter_GeminiInteractions(t *testing.T) {
	knownModels := map[string]bool{"gemini-2.5-flash": true}
	validator := mockModelValidator(func(ctx context.Context, model string, tenant string, userID string) (bool, error) {
		return knownModels[model], nil
	})
	f := NewValidateFilter(validator)

	boolFalse := false
	boolTrue := true

	t.Run("create rejects agent without model with explicit unsupported message", func(t *testing.T) {
		gctx := &core.GatewayContext{
			RequestType:   core.RequestTypeGeminiInteractions,
			InteractionOp: core.InteractionOpCreate,
			RawBody:       []byte(`{"agent":"deep-research-v1","input":"hi"}`),
		}
		err := f.OnRequest(gctx)
		if err == nil {
			t.Fatal("expected error for agent request without model")
		}
		if core.HTTPStatusCode(err) != http.StatusBadRequest {
			t.Fatalf("expected status 400, got %d", core.HTTPStatusCode(err))
		}
		if !strings.Contains(strings.ToLower(err.Error()), "agent") || !strings.Contains(strings.ToLower(err.Error()), "not supported") {
			t.Fatalf("expected explicit agent unsupported message, got %q", err.Error())
		}
	})

	createCases := []struct {
		name       string
		body       string
		store      *bool
		background bool
		wantErr    bool
	}{
		{
			name:    "missing input",
			body:    `{"model":"gemini-2.5-flash"}`,
			wantErr: true,
		},
		{
			name:    "empty string input",
			body:    `{"model":"gemini-2.5-flash","input":""}`,
			wantErr: true,
		},
		{
			name:    "empty array input",
			body:    `{"model":"gemini-2.5-flash","input":[]}`,
			wantErr: true,
		},
		{
			name:    "null input",
			body:    `{"model":"gemini-2.5-flash","input":null}`,
			wantErr: true,
		},
		{
			name:       "background true with store false",
			body:       `{"model":"gemini-2.5-flash","input":"hi","background":true,"store":false}`,
			store:      &boolFalse,
			background: true,
			wantErr:    true,
		},
		{
			name:    "valid string input",
			body:    `{"model":"gemini-2.5-flash","input":"hi"}`,
			wantErr: false,
		},
		{
			name:    "valid array input",
			body:    `{"model":"gemini-2.5-flash","input":[{"type":"text","text":"hi"}]}`,
			wantErr: false,
		},
		{
			name:       "valid background true with store true",
			body:       `{"model":"gemini-2.5-flash","input":"hi","background":true,"store":true}`,
			store:      &boolTrue,
			background: true,
			wantErr:    false,
		},
	}

	for _, tc := range createCases {
		t.Run("create_"+tc.name, func(t *testing.T) {
			gctx := &core.GatewayContext{
				Model:                 "gemini-2.5-flash",
				RequestType:           core.RequestTypeGeminiInteractions,
				InteractionOp:         core.InteractionOpCreate,
				InteractionStore:      tc.store,
				InteractionBackground: tc.background,
				RawBody:               []byte(tc.body),
			}
			err := f.OnRequest(gctx)
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected validation error, got nil")
				}
				if core.HTTPStatusCode(err) != http.StatusBadRequest {
					t.Fatalf("expected status 400, got %d", core.HTTPStatusCode(err))
				}
				return
			}
			if err != nil {
				t.Fatalf("expected no error, got %v", err)
			}
		})
	}

	for _, op := range []core.InteractionOp{core.InteractionOpGet, core.InteractionOpCancel, core.InteractionOpDelete} {
		t.Run(string(op)+"_with_id_passes", func(t *testing.T) {
			gctx := &core.GatewayContext{
				Model:         "gemini-2.5-flash",
				RequestType:   core.RequestTypeGeminiInteractions,
				InteractionOp: op,
				InteractionID: "int_1",
			}
			if err := f.OnRequest(gctx); err != nil {
				t.Fatalf("expected no error, got %v", err)
			}
		})

		t.Run(string(op)+"_empty_id_fails", func(t *testing.T) {
			gctx := &core.GatewayContext{
				Model:         "gemini-2.5-flash",
				RequestType:   core.RequestTypeGeminiInteractions,
				InteractionOp: op,
				InteractionID: "",
			}
			err := f.OnRequest(gctx)
			if err == nil {
				t.Fatal("expected error for empty InteractionID")
			}
			if core.HTTPStatusCode(err) != http.StatusBadRequest {
				t.Fatalf("expected status 400, got %d", core.HTTPStatusCode(err))
			}
		})
	}
}
