package providers

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/stream"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/upstream"
	"github.com/tokenlive/tokenlive-gateway/pkg/usage"
)

func init() {
	core.RegisterProviderFactory(core.ProviderOpenAI, func(name, baseURL, apiKey string, models []string) core.Provider {
		return NewOpenAIProvider(name, baseURL, apiKey, models)
	})
	core.RegisterRequestInvoker(core.ProviderOpenAI, core.RequestTypeChatCompletion, &openaiChatInvoker{})
	core.RegisterRequestInvoker(core.ProviderOpenAI, core.RequestTypeEmbedding, &openaiEmbeddingInvoker{})
	core.RegisterRequestInvoker(core.ProviderOpenAI, core.RequestTypeImageGeneration, &openaiImageGenerationInvoker{})
	core.RegisterRequestInvoker(core.ProviderOpenAI, core.RequestTypeResponses, &openaiResponsesInvoker{})
	core.RegisterRequestInvoker(core.ProviderOpenAI, core.RequestTypeMessages, &openaiMessagesInvoker{})
}

// OpenAIProvider implements core.Provider, adapting OpenAI-compatible APIs.
type OpenAIProvider struct {
	name    string
	baseURL string
	apiKey  string
	client  *http.Client
	models  []string
}

// NewOpenAIProvider creates an OpenAI provider instance.
func NewOpenAIProvider(name, baseURL, apiKey string, models []string) *OpenAIProvider {
	return &OpenAIProvider{
		name:    name,
		baseURL: strings.TrimRight(baseURL, "/"),
		apiKey:  apiKey,
		client:  &http.Client{},
		models:  models,
	}
}

func (p *OpenAIProvider) Name() string            { return p.name }
func (p *OpenAIProvider) Type() core.ProviderType { return core.ProviderOpenAI }
func (p *OpenAIProvider) ValidateConfig() error   { return nil }

// RequestTypes returns the request types supported by this provider.
func (p *OpenAIProvider) RequestTypes() []core.RequestType {
	return []core.RequestType{
		core.RequestTypeChatCompletion,
		core.RequestTypeEmbedding,
		core.RequestTypeImageGeneration,
		core.RequestTypeResponses,
		core.RequestTypeMessages,
	}
}

// HealthCheck probes upstream reachability via GET /models.
func (p *OpenAIProvider) HealthCheck(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.baseURL+"/models", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+p.apiKey)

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

// Invoke dispatches to the corresponding RequestInvoker handler based on request type.
func (p *OpenAIProvider) Invoke(gctx *core.GatewayContext) error {
	invoker, ok := core.GetRequestInvoker(p.Type(), gctx.RequestType)
	if !ok {
		return fmt.Errorf("unsupported request type: %s", gctx.RequestType)
	}
	return invoker.Invoke(gctx, p)
}

// callUpstream prepares auth headers / protocol-specific body and executes one upstream POST call.
func (p *OpenAIProvider) callUpstream(gctx *core.GatewayContext, endpoint string, body []byte) (*upstream.Response, error) {
	isChat := strings.HasSuffix(endpoint, "/chat/completions")
	isResponses := strings.HasSuffix(endpoint, "/responses")
	hasDialect := isChat && hasChatDialects(gctx.SelectedEndpoint)
	if hasDialect {
		var err error
		body, err = adaptChatDialect(gctx.SelectedEndpoint.DialectImplementations, body)
		if err != nil {
			return nil, err
		}
	}
	promptApplied := false
	if isChat {
		body, promptApplied = applyPromptOverride(gctx.SelectedEndpoint, dialectProtocolOpenAIChat, body)
	} else if isResponses {
		body, promptApplied = applyPromptOverride(gctx.SelectedEndpoint, dialectProtocolOpenAIResponses, body)
	}
	if gctx.IsStream {
		// To prevent third-party OpenAI-compatible endpoints (e.g. Volcano Engine) from erroring with InvalidParameter,
		// only inject stream_options when explicitly targeting official OpenAI or local testing.
		isOfficialOrTest := strings.Contains(p.baseURL, "api.openai.com") ||
			strings.Contains(p.baseURL, "127.0.0.1") ||
			strings.Contains(p.baseURL, "localhost")
		if isOfficialOrTest {
			body = ensureStreamUsage(body)
		}
	}

	h := make(http.Header)
	h.Set("Content-Type", "application/json")
	h.Set("Authorization", "Bearer "+p.apiKey)

	return upstream.Call(gctx, upstream.Request{
		Client:                  p.client,
		URL:                     endpoint,
		Body:                    body,
		Header:                  h,
		OmitRequestBodyFromLogs: hasDialect || promptApplied,
	})
}

// doRequest executes a native OpenAI POST request (passthrough stream or non-stream).
func (p *OpenAIProvider) doRequest(gctx *core.GatewayContext, endpoint string, body []byte) error {
	resp, err := p.callUpstream(gctx, endpoint, body)
	if err != nil {
		return err
	}
	if gctx.IsStream {
		return stream.RelayPassthrough(gctx, resp)
	}
	defer resp.Close()
	return handleOpenAINonStream(gctx, resp.Response)
}

// handleOpenAINonStream handles non-streaming responses, parsing JSON and extracting usage info.
func handleOpenAINonStream(gctx *core.GatewayContext, resp *http.Response) error {
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	gctx.TriggerFirstByte()
	gctx.UpstreamBody = body

	var result map[string]interface{}
	if err := json.Unmarshal(body, &result); err != nil {
		return fmt.Errorf("parse response: %w", err)
	}
	gctx.Response = result

	extractor := usage.OpenAI
	if gctx.RequestType == core.RequestTypeResponses {
		extractor = usage.Responses
	}
	gctx.ObserveUsage(extractor(string(body)))
	return nil
}

// ensureStreamUsage injects stream_options.include_usage = true into the streaming request body,
// so the upstream OpenAI-compatible API returns usage stats in the final SSE chunk.
func ensureStreamUsage(body []byte) []byte {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		return body
	}

	var opts struct {
		IncludeUsage *bool `json:"include_usage"`
	}
	if raw, ok := m["stream_options"]; ok {
		if err := json.Unmarshal(raw, &opts); err == nil && opts.IncludeUsage != nil && *opts.IncludeUsage {
			return body // already has include_usage: true, no modification needed
		}
	}

	m["stream_options"] = json.RawMessage(`{"include_usage":true}`)
	out, err := json.Marshal(m)
	if err != nil {
		return body
	}
	return out
}

// Compile-time interface assertion
var _ core.Provider = (*OpenAIProvider)(nil)
