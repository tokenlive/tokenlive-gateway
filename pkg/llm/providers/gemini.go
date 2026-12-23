package providers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/upstream"
	"github.com/tokenlive/tokenlive-gateway/pkg/usage"
)

func init() {
	core.RegisterProviderFactory(core.ProviderGemini, func(name, baseURL, apiKey string, models []string) core.Provider {
		return NewGeminiProvider(name, baseURL, apiKey, models)
	})
	core.RegisterRequestInvoker(core.ProviderGemini, core.RequestTypeGeminiGenerateContent, &geminiGenerateContentInvoker{})
	core.RegisterRequestInvoker(core.ProviderGemini, core.RequestTypeGeminiInteractions, &geminiInteractionsInvoker{})
}

// GeminiProvider adapts Google Gemini native generateContent and Interactions protocols.
type GeminiProvider struct {
	name    string
	baseURL string
	apiKey  string
	client  *http.Client
	models  []string
}

func NewGeminiProvider(name, baseURL, apiKey string, models []string) *GeminiProvider {
	return &GeminiProvider{
		name:    name,
		baseURL: strings.TrimRight(baseURL, "/"),
		apiKey:  apiKey,
		client:  &http.Client{},
		models:  models,
	}
}

func (p *GeminiProvider) Name() string            { return p.name }
func (p *GeminiProvider) Type() core.ProviderType { return core.ProviderGemini }
func (p *GeminiProvider) ValidateConfig() error   { return nil }

func (p *GeminiProvider) RequestTypes() []core.RequestType {
	return []core.RequestType{
		core.RequestTypeGeminiGenerateContent,
		core.RequestTypeGeminiInteractions,
	}
}

func (p *GeminiProvider) HealthCheck(ctx context.Context) error {
	model := "gemini-2.5-flash"
	if len(p.models) > 0 && p.models[0] != "" {
		model = p.models[0]
	}
	body := []byte(`{"contents":[{"parts":[{"text":"ping"}]}],"generationConfig":{"maxOutputTokens":1}}`)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.generateContentURL(model, false), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-goog-api-key", p.apiKey)

	resp, err := p.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 500 {
		return fmt.Errorf("health check failed: status %d", resp.StatusCode)
	}
	return nil
}

func (p *GeminiProvider) Invoke(gctx *core.GatewayContext) error {
	invoker, ok := core.GetRequestInvoker(p.Type(), gctx.RequestType)
	if !ok {
		return fmt.Errorf("unsupported request type: %s", gctx.RequestType)
	}
	return invoker.Invoke(gctx, p)
}

func (p *GeminiProvider) generateContentURL(model string, stream bool) string {
	method := "generateContent"
	if stream {
		method = "streamGenerateContent"
	}
	u := fmt.Sprintf("%s/models/%s:%s", p.baseURL, url.PathEscape(model), method)
	if stream {
		u += "?alt=sse"
	}
	return u
}

type geminiGenerateContentInvoker struct{}

func (i *geminiGenerateContentInvoker) Invoke(gctx *core.GatewayContext, p core.Provider) error {
	gp, ok := p.(*GeminiProvider)
	if !ok {
		return fmt.Errorf("expected *GeminiProvider, got %T", p)
	}
	return gp.doGenerateContent(gctx)
}

func (p *GeminiProvider) doGenerateContent(gctx *core.GatewayContext) error {
	model := gctx.Model
	if gctx.SelectedEndpoint != nil && gctx.SelectedEndpoint.EffectiveModel() != "" {
		model = gctx.SelectedEndpoint.EffectiveModel()
	}

	h := make(http.Header)
	h.Set("Content-Type", "application/json")
	h.Set("x-goog-api-key", p.apiKey)

	body := geminiRequestBody(gctx.RawBody)
	body, promptApplied := applyPromptOverride(gctx.SelectedEndpoint, dialectProtocolGemini, body)
	resp, err := upstream.Call(gctx, upstream.Request{
		Client:                  p.client,
		URL:                     p.generateContentURL(model, gctx.IsStream),
		Body:                    body,
		Header:                  h,
		Stream:                  upstream.Consume,
		OmitRequestBodyFromLogs: promptApplied,
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if gctx.IsStream {
		return p.handleGenerateContentStream(gctx, resp)
	}
	return p.handleGenerateContentNonStream(gctx, resp)
}

// geminiRequestBody keeps model selection in the upstream URL.
func geminiRequestBody(body []byte) []byte {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return body
	}
	if _, hasModel := fields["model"]; !hasModel {
		return body
	}
	delete(fields, "model")
	encoded, err := json.Marshal(fields)
	if err != nil {
		return body
	}
	return encoded
}

func (p *GeminiProvider) handleGenerateContentNonStream(gctx *core.GatewayContext, resp *http.Response) error {
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	gctx.TriggerFirstByte()
	gctx.UpstreamBody = body

	gctx.ObserveUsage(usage.Gemini(string(body)))
	return nil
}

func (p *GeminiProvider) handleGenerateContentStream(gctx *core.GatewayContext, resp *http.Response) error {
	return llm.PassthroughStream(gctx, resp, usage.Gemini)
}

type geminiInteractionsInvoker struct{}

func (i *geminiInteractionsInvoker) Invoke(gctx *core.GatewayContext, p core.Provider) error {
	gp, ok := p.(*GeminiProvider)
	if !ok {
		return fmt.Errorf("expected *GeminiProvider, got %T", p)
	}
	return gp.doInteractions(gctx)
}

func (p *GeminiProvider) doInteractions(gctx *core.GatewayContext) error {
	method, targetURL, body, headers, err := p.buildInteractionsRequest(gctx)
	if err != nil {
		return err
	}

	promptApplied := false
	if gctx.InteractionOp == core.InteractionOpCreate {
		body, promptApplied = applyPromptOverride(gctx.SelectedEndpoint, dialectProtocolGeminiInteractions, body)
	}
	resp, err := upstream.Call(gctx, upstream.Request{
		Client:                  p.client,
		Method:                  method,
		URL:                     targetURL,
		Body:                    body,
		Header:                  headers,
		Stream:                  upstream.Consume,
		OmitRequestBodyFromLogs: promptApplied,
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	observe := newInteractionsObserver(gctx)
	if gctx.IsStream {
		return llm.PassthroughStream(gctx, resp, usage.GeminiInteractions, llm.WithEventObserver(func(ev llm.SSEEvent) {
			if !ev.Done {
				observe(ev.Event, ev.Data)
			}
		}))
	}
	return p.handleInteractionsNonStream(gctx, resp, observe)
}

func (p *GeminiProvider) buildInteractionsRequest(gctx *core.GatewayContext) (string, string, []byte, http.Header, error) {
	h := make(http.Header)
	h.Set("x-goog-api-key", p.apiKey)

	switch gctx.InteractionOp {
	case core.InteractionOpCreate:
		h.Set("Content-Type", "application/json")
		return http.MethodPost, p.baseURL + "/interactions", gctx.RawBody, h, nil
	case core.InteractionOpGet:
		if gctx.InteractionID == "" {
			return "", "", nil, nil, fmt.Errorf("gemini interactions get: interaction_id is required")
		}
		targetURL := fmt.Sprintf("%s/interactions/%s", p.baseURL, url.PathEscape(gctx.InteractionID))
		if query := filterInteractionsGetQuery(gctx.Request); query != "" {
			targetURL += "?" + query
		}
		return http.MethodGet, targetURL, nil, h, nil
	case core.InteractionOpCancel:
		if gctx.InteractionID == "" {
			return "", "", nil, nil, fmt.Errorf("gemini interactions cancel: interaction_id is required")
		}
		h.Set("Content-Type", "application/json")
		targetURL := fmt.Sprintf("%s/interactions/%s/cancel", p.baseURL, url.PathEscape(gctx.InteractionID))
		return http.MethodPost, targetURL, gctx.RawBody, h, nil
	case core.InteractionOpDelete:
		if gctx.InteractionID == "" {
			return "", "", nil, nil, fmt.Errorf("gemini interactions delete: interaction_id is required")
		}
		targetURL := fmt.Sprintf("%s/interactions/%s", p.baseURL, url.PathEscape(gctx.InteractionID))
		return http.MethodDelete, targetURL, nil, h, nil
	default:
		return "", "", nil, nil, fmt.Errorf("unsupported gemini interactions operation: %q", gctx.InteractionOp)
	}
}

// filterInteractionsGetQuery forwards only the Gemini Interactions GET query whitelist.
func filterInteractionsGetQuery(req *http.Request) string {
	if req == nil || req.URL == nil {
		return ""
	}
	src := req.URL.Query()
	dst := url.Values{}
	for _, key := range []string{"stream", "last_event_id", "include_input"} {
		if vals, ok := src[key]; ok {
			for _, v := range vals {
				dst.Add(key, v)
			}
		}
	}
	return dst.Encode()
}

func (p *GeminiProvider) handleInteractionsNonStream(gctx *core.GatewayContext, resp *http.Response, observe func(eventHeader, rawData string)) error {
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	gctx.TriggerFirstByte()
	gctx.UpstreamBody = body

	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	observe("", string(body))
	gctx.ObserveUsage(usage.GeminiInteractions(string(body)))
	return nil
}

func newInteractionsObserver(gctx *core.GatewayContext) func(eventHeader, rawData string) {
	saved := false
	return func(eventHeader, rawData string) {
		trimmed := strings.TrimSpace(rawData)
		if trimmed == "" || trimmed == "[DONE]" {
			return
		}
		var payload struct {
			ID            string `json:"id"`
			InteractionID string `json:"interaction_id"`
			Status        string `json:"status"`
			EventType     string `json:"event_type"`
			Interaction   *struct {
				ID     string `json:"id"`
				Status string `json:"status"`
			} `json:"interaction"`
		}
		if err := json.Unmarshal([]byte(trimmed), &payload); err != nil {
			return
		}

		eventType := payload.EventType
		if eventType == "" {
			eventType = eventHeader
		}
		id := ""
		if payload.Interaction != nil {
			id = payload.Interaction.ID
		}
		if id == "" {
			id = payload.InteractionID
		}
		if id == "" && !strings.HasPrefix(eventType, "step.") && eventType != "error" {
			id = payload.ID
		}
		if id != "" && gctx.InteractionOp == core.InteractionOpCreate && gctx.InteractionID == "" {
			gctx.InteractionID = id
			if !saved &&
				(gctx.InteractionStore == nil || *gctx.InteractionStore) &&
				gctx.OnInteractionCreated != nil {
				saved = true
				gctx.OnInteractionCreated(id)
			}
		}
		if effectiveID := gctx.InteractionID; effectiveID != "" {
			setGatewayTag(gctx, "interaction_id", effectiveID)
		}

		status := payload.Status
		if status == "" && payload.Interaction != nil {
			status = payload.Interaction.Status
		}
		if status != "" {
			setGatewayTag(gctx, "interaction_status", status)
		}
		if terminalStatus, terminal := terminalInteractionStatus(eventType, status); terminal {
			if status == "" {
				setGatewayTag(gctx, "interaction_status", terminalStatus)
			}
			setGatewayTag(gctx, "interaction_terminal_sent", "true")
		}
	}
}

func terminalInteractionStatus(eventType, status string) (string, bool) {
	if isTerminalInteractionStatus(status) {
		return status, true
	}
	switch eventType {
	case "interaction.completed":
		return "completed", true
	case "interaction.failed":
		return "failed", true
	case "interaction.cancelled":
		return "cancelled", true
	case "interaction.incomplete":
		return "incomplete", true
	default:
		return "", false
	}
}

func isTerminalInteractionStatus(status string) bool {
	switch status {
	case "completed", "failed", "cancelled", "incomplete":
		return true
	default:
		return false
	}
}

func setGatewayTag(gctx *core.GatewayContext, key, val string) {
	if gctx.Tags == nil {
		gctx.Tags = make(map[string]string)
	}
	gctx.Tags[key] = val
}

var _ core.Provider = (*GeminiProvider)(nil)
