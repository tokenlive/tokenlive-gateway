package core

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// parseRequest parses the HTTP request.
func (e *Engine) parseRequest(gctx *GatewayContext) error {
	// Resolve RequestType
	rawPath := rawOrEscapedPath(gctx.Request.URL)
	gctx.RequestType = resolveRequestType(rawPath)

	// 1. Extract API Key and identity metadata
	populateRequestIdentity(gctx)

	// Read body
	if err := e.readBody(gctx); err != nil {
		return fmt.Errorf("read body: %w", err)
	}

	// Extract model and stream
	switch gctx.RequestType {
	case RequestTypeGeminiGenerateContent:
		gctx.Model = extractGeminiModelFromPath(gctx.Request.URL.Path)
		gctx.OriginalModel = gctx.Model
		gctx.IsStream = isGeminiStreamPath(gctx.Request.URL.Path)
	case RequestTypeGeminiInteractions:
		if err := parseGeminiInteractionsRequest(gctx, rawPath); err != nil {
			return err
		}
	default:
		if len(gctx.RawBody) > 0 {
			gctx.Model = e.extractModel(gctx.RawBody)
			gctx.OriginalModel = gctx.Model
			gctx.IsStream = e.extractStream(gctx.RawBody)
		}
	}

	return nil
}

// populateRequestIdentity extracts API key, tenant, user, and workspace identity from gctx.Request
// for both HTTP and WebSocket entry points.
func populateRequestIdentity(gctx *GatewayContext) {
	if gctx == nil || gctx.Request == nil {
		return
	}
	req := gctx.Request
	apiKey := req.Header.Get("X-API-Key")
	if apiKey == "" {
		// Extract from Authorization / api-key / x-api-key for legacy test and direct-connect compatibility
		auth := req.Header.Get("Authorization")
		if auth != "" {
			parts := strings.SplitN(auth, " ", 2)
			if len(parts) == 2 && strings.ToLower(parts[0]) == "bearer" {
				apiKey = parts[1]
			}
		}
		if apiKey == "" {
			apiKey = req.Header.Get("api-key")
		}
		if apiKey == "" {
			apiKey = req.Header.Get("x-api-key")
		}
		if apiKey == "" && req.URL != nil {
			apiKey = req.URL.Query().Get("api_key")
		}
		if apiKey == "" && (gctx.RequestType == RequestTypeGeminiGenerateContent || gctx.RequestType == RequestTypeGeminiInteractions) {
			apiKey = req.Header.Get("x-goog-api-key")
			if apiKey == "" && req.URL != nil {
				apiKey = req.URL.Query().Get("key")
			}
		}
	}
	gctx.APIKey = apiKey
	gctx.APIKeyID = req.Header.Get("X-API-Key-ID")
	gctx.APIKeyHash = req.Header.Get("X-API-Key-Hash")
	if gctx.APIKeyHash == "" && gctx.APIKey != "" {
		gctx.APIKeyHash = HashUpstreamKey(gctx.APIKey)
	}
	if tenant, ok := req.Context().Value("tenant").(string); ok && tenant != "" {
		gctx.Tenant = tenant
	} else {
		gctx.Tenant = req.Header.Get("X-Tenant-ID")
	}
	if userID, ok := req.Context().Value("user_id").(string); ok && userID != "" {
		gctx.UserID = userID
	} else {
		gctx.UserID = req.Header.Get("X-User-ID")
	}
	if userTenant, ok := req.Context().Value("user_tenant").(string); ok && userTenant != "" {
		gctx.UserTenant = userTenant
	} else {
		gctx.UserTenant = req.Header.Get("X-User-Tenant")
	}
	gctx.WorkspaceID = req.Header.Get("X-Workspace-ID")
}

// matchPipeline matches a Pipeline by standard RequestType with exact 1:1 lookup.
func (e *Engine) matchPipeline(rt RequestType) *Pipeline {
	e.mu.RLock()
	defer e.mu.RUnlock()

	// 1. O(1) direct lookup by standard RequestType
	if p, ok := e.pipelines[string(rt)]; ok {
		return p
	}

	// 2. Image generation shares the chat completion pipeline by default (if no dedicated pipeline declared)
	if rt == RequestTypeImageGeneration {
		if p, ok := e.pipelines[string(RequestTypeChatCompletion)]; ok {
			return p
		}
	}

	// 3. Generic fallback
	if p, ok := e.pipelines["default"]; ok {
		return p
	}

	return nil
}

// readBody reads the request body.
func (e *Engine) readBody(gctx *GatewayContext) error {
	if gctx.Request.Body == nil {
		return nil
	}
	defer gctx.Request.Body.Close()

	body, err := io.ReadAll(gctx.Request.Body)
	if err != nil {
		return err
	}
	gctx.RawBody = body
	return nil
}

// extractModel extracts the model field from JSON body.
func (e *Engine) extractModel(body []byte) string {
	var req struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return ""
	}
	return req.Model
}

// extractStream extracts the stream field from JSON body.
func (e *Engine) extractStream(body []byte) bool {
	var req struct {
		Stream bool `json:"stream"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return false
	}
	return req.Stream
}

// resolveRequestType maps URL path to RequestType.
func resolveRequestType(path string) RequestType {
	switch {
	case isGeminiInteractionsPath(path):
		return RequestTypeGeminiInteractions
	case isGeminiGenerateContentPath(path):
		return RequestTypeGeminiGenerateContent
	case strings.HasSuffix(path, "/chat/completions"):
		return RequestTypeChatCompletion
	case strings.HasSuffix(path, "/messages"):
		return RequestTypeMessages
	case strings.HasSuffix(path, "/embeddings"):
		return RequestTypeEmbedding
	case strings.HasSuffix(path, "/images/generations"):
		return RequestTypeImageGeneration
	case strings.HasSuffix(path, "/responses"):
		return RequestTypeResponses
	default:
		return RequestTypeChatCompletion
	}
}

func isGeminiGenerateContentPath(path string) bool {
	return strings.Contains(path, "/models/") &&
		(strings.HasSuffix(path, ":generateContent") || strings.HasSuffix(path, ":streamGenerateContent"))
}

func isGeminiStreamPath(path string) bool {
	return strings.Contains(path, "/models/") && strings.HasSuffix(path, ":streamGenerateContent")
}

func extractGeminiModelFromPath(path string) string {
	const marker = "/models/"
	idx := strings.LastIndex(path, marker)
	if idx < 0 {
		return ""
	}
	modelWithMethod := path[idx+len(marker):]
	switch {
	case strings.HasSuffix(modelWithMethod, ":generateContent"):
		modelWithMethod = strings.TrimSuffix(modelWithMethod, ":generateContent")
	case strings.HasSuffix(modelWithMethod, ":streamGenerateContent"):
		modelWithMethod = strings.TrimSuffix(modelWithMethod, ":streamGenerateContent")
	default:
		return ""
	}
	model, err := url.PathUnescape(modelWithMethod)
	if err != nil {
		return modelWithMethod
	}
	return model
}

func rawOrEscapedPath(u *url.URL) string {
	if u == nil {
		return ""
	}
	if p := u.EscapedPath(); p != "" {
		return p
	}
	return u.Path
}

func interactionsSubpath(path string) (string, bool) {
	switch {
	case path == "/v1/interactions":
		return "", true
	case strings.HasPrefix(path, "/v1/interactions/"):
		return strings.TrimPrefix(path, "/v1/interactions/"), true
	case path == "/v1beta/interactions":
		return "", true
	case strings.HasPrefix(path, "/v1beta/interactions/"):
		return strings.TrimPrefix(path, "/v1beta/interactions/"), true
	default:
		return "", false
	}
}

func isGeminiInteractionsPath(path string) bool {
	_, ok := interactionsSubpath(path)
	return ok
}

func parseGeminiInteractionsRequest(gctx *GatewayContext, rawPath string) error {
	subpath, ok := interactionsSubpath(rawPath)
	if !ok {
		return fmt.Errorf("invalid interactions path: %s", rawPath)
	}

	method := gctx.Request.Method
	if subpath == "" {
		if method != http.MethodPost {
			return fmt.Errorf("unsupported interactions operation: %s %s", method, rawPath)
		}
		gctx.InteractionOp = InteractionOpCreate
		if len(gctx.RawBody) > 0 {
			var req struct {
				Model                 string `json:"model"`
				Agent                 string `json:"agent"`
				Stream                bool   `json:"stream"`
				PreviousInteractionID string `json:"previous_interaction_id"`
				Store                 *bool  `json:"store"`
				Background            bool   `json:"background"`
			}
			if err := json.Unmarshal(gctx.RawBody, &req); err == nil {
				if strings.TrimSpace(req.Agent) != "" && strings.TrimSpace(req.Model) == "" {
					return NewInteractionHTTPError(http.StatusBadRequest, "agent interactions are not supported; model is required")
				}
				gctx.Model = req.Model
				gctx.OriginalModel = req.Model
				gctx.IsStream = req.Stream
				gctx.PreviousInteractionID = req.PreviousInteractionID
				gctx.InteractionStore = req.Store
				gctx.InteractionBackground = req.Background
			}
		}
		return nil
	}

	if strings.HasSuffix(subpath, "/cancel") {
		rawID := strings.TrimSuffix(subpath, "/cancel")
		if rawID == "" || strings.Contains(rawID, "/") || method != http.MethodPost {
			return fmt.Errorf("unsupported interactions operation: %s %s", method, rawPath)
		}
		id, err := parseInteractionID(rawID)
		if err != nil {
			return err
		}
		gctx.InteractionOp = InteractionOpCancel
		gctx.InteractionID = id
		gctx.IsStream = false
		return nil
	}

	if strings.Contains(subpath, "/") {
		return fmt.Errorf("unsupported interactions path: %s %s", method, rawPath)
	}
	id, err := parseInteractionID(subpath)
	if err != nil {
		return err
	}
	switch method {
	case http.MethodGet:
		gctx.InteractionOp = InteractionOpGet
		gctx.InteractionID = id
		if gctx.Request.URL != nil {
			gctx.IsStream = strings.EqualFold(gctx.Request.URL.Query().Get("stream"), "true")
		}
		return nil
	case http.MethodDelete:
		gctx.InteractionOp = InteractionOpDelete
		gctx.InteractionID = id
		gctx.IsStream = false
		return nil
	default:
		return fmt.Errorf("unsupported interactions operation: %s %s", method, rawPath)
	}
}

func parseInteractionID(raw string) (string, error) {
	id, err := url.PathUnescape(raw)
	if err != nil {
		return "", fmt.Errorf("invalid interaction id: %w", err)
	}
	if id == "" || id == "." || id == ".." {
		return "", fmt.Errorf("invalid interaction id: %q", id)
	}
	return id, nil
}
