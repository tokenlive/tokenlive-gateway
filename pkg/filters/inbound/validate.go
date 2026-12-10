package inbound

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
)

// ModelValidator validates whether a model exists and is legal (distinguishes tenant ToB from individual ToC).
type ModelValidator interface {
	ValidateModel(ctx context.Context, model string, tenant string, userID string) (bool, error)
}

// ValidateFilter validates the request model.
type ValidateFilter struct {
	validator ModelValidator
}

// NewValidateFilter creates a ValidateFilter.
func NewValidateFilter(validator ModelValidator) *ValidateFilter {
	return &ValidateFilter{validator: validator}
}

func (f *ValidateFilter) Name() string { return "validate" }
func (f *ValidateFilter) Order() int   { return 13 } // after AuthFilter(10), before CreditsCheckFilter(15)

func (f *ValidateFilter) OnRequest(gctx *core.GatewayContext) error {
	if gctx.RequestType == core.RequestTypeGeminiInteractions &&
		gctx.InteractionOp == core.InteractionOpCreate &&
		len(gctx.RawBody) > 0 &&
		gctx.Model == "" {
		var agentReq struct {
			Agent string `json:"agent"`
			Model string `json:"model"`
		}
		if err := json.Unmarshal(gctx.RawBody, &agentReq); err == nil &&
			strings.TrimSpace(agentReq.Agent) != "" &&
			strings.TrimSpace(agentReq.Model) == "" {
			return &HTTPError{Code: http.StatusBadRequest, Message: "agent interactions are not supported; model is required"}
		}
	}

	if gctx.Model == "" {
		return &HTTPError{Code: http.StatusBadRequest, Message: "model is required"}
	}

	// toC: fall back to userTenant when tenant is empty
	tenant := gctx.Tenant
	if tenant == "" {
		tenant = gctx.UserTenant
	}

	valid, err := f.validator.ValidateModel(gctx.Ctx, gctx.Model, tenant, gctx.UserID)
	if err != nil {
		return &HTTPError{Code: http.StatusBadRequest, Message: "failed to validate model: " + err.Error()}
	}
	if !valid {
		return &HTTPError{Code: http.StatusBadRequest, Message: "unknown model: " + gctx.Model}
	}

	if gctx.RequestType == core.RequestTypeGeminiInteractions {
		return f.validateGeminiInteractions(gctx)
	}

	if len(gctx.RawBody) > 0 {
		switch gctx.RequestType {
		case core.RequestTypeChatCompletion:
			var body struct {
				Messages []json.RawMessage `json:"messages"`
			}
			if err := json.Unmarshal(gctx.RawBody, &body); err != nil {
				return &HTTPError{Code: http.StatusBadRequest, Message: "invalid JSON body"}
			}
			if len(body.Messages) == 0 {
				return &HTTPError{Code: http.StatusBadRequest, Message: "messages is required and must not be empty"}
			}
		case core.RequestTypeMessages:
			return f.validateAnthropicMessages(gctx.RawBody)
		case core.RequestTypeResponses:
			var body interface{}
			if err := json.Unmarshal(gctx.RawBody, &body); err != nil {
				return &HTTPError{Code: http.StatusBadRequest, Message: "invalid JSON body"}
			}
		case core.RequestTypeGeminiGenerateContent:
			return f.validateGeminiGenerateContent(gctx.RawBody)
		}
	}
	return nil
}

func (f *ValidateFilter) validateAnthropicMessages(body []byte) error {
	var req struct {
		Messages  []json.RawMessage `json:"messages"`
		MaxTokens *int              `json:"max_tokens"` // pointer to distinguish omitted vs explicit 0
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return &HTTPError{Code: http.StatusBadRequest, Message: "invalid JSON body"}
	}
	if len(req.Messages) == 0 {
		return &HTTPError{Code: http.StatusBadRequest, Message: "messages is required and must not be empty"}
	}
	if req.MaxTokens == nil {
		return &HTTPError{Code: http.StatusBadRequest, Message: "max_tokens is required"}
	}
	if *req.MaxTokens <= 0 {
		return &HTTPError{Code: http.StatusBadRequest, Message: "max_tokens must be positive"}
	}
	return nil
}

func (f *ValidateFilter) validateGeminiGenerateContent(body []byte) error {
	var req struct {
		Contents []json.RawMessage `json:"contents"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return &HTTPError{Code: http.StatusBadRequest, Message: "invalid JSON body"}
	}
	if len(req.Contents) == 0 {
		return &HTTPError{Code: http.StatusBadRequest, Message: "contents is required and must not be empty"}
	}
	return nil
}

func (f *ValidateFilter) validateGeminiInteractions(gctx *core.GatewayContext) error {
	switch gctx.InteractionOp {
	case core.InteractionOpCreate:
		trimmedBody := bytes.TrimSpace(gctx.RawBody)
		if len(trimmedBody) == 0 {
			return &HTTPError{Code: http.StatusBadRequest, Message: "request body is required"}
		}
		if trimmedBody[0] != '{' {
			return &HTTPError{Code: http.StatusBadRequest, Message: "invalid JSON body"}
		}
		var req struct {
			Input      json.RawMessage `json:"input"`
			Store      *bool           `json:"store"`
			Background bool            `json:"background"`
		}
		if err := json.Unmarshal(trimmedBody, &req); err != nil {
			return &HTTPError{Code: http.StatusBadRequest, Message: "invalid JSON body"}
		}
		if err := validateInteractionInput(req.Input); err != nil {
			return err
		}
		background := gctx.InteractionBackground || req.Background
		store := req.Store
		if store == nil {
			store = gctx.InteractionStore
		}
		if background && store != nil && !*store {
			return &HTTPError{Code: http.StatusBadRequest, Message: "background execution requires store=true"}
		}
		return nil
	case core.InteractionOpGet, core.InteractionOpCancel, core.InteractionOpDelete:
		if strings.TrimSpace(gctx.InteractionID) == "" {
			return &HTTPError{Code: http.StatusBadRequest, Message: "interaction_id is required"}
		}
		return nil
	default:
		return &HTTPError{Code: http.StatusBadRequest, Message: "unsupported interaction operation"}
	}
}

func validateInteractionInput(raw json.RawMessage) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return &HTTPError{Code: http.StatusBadRequest, Message: "input is required and must not be empty"}
	}
	switch trimmed[0] {
	case '"':
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil || s == "" {
			return &HTTPError{Code: http.StatusBadRequest, Message: "input is required and must not be empty"}
		}
	case '[':
		var arr []json.RawMessage
		if err := json.Unmarshal(trimmed, &arr); err != nil || len(arr) == 0 {
			return &HTTPError{Code: http.StatusBadRequest, Message: "input is required and must not be empty"}
		}
	case '{':
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			return &HTTPError{Code: http.StatusBadRequest, Message: "invalid input object"}
		}
	default:
		return &HTTPError{Code: http.StatusBadRequest, Message: "input must be a string, array, or object"}
	}
	return nil
}
