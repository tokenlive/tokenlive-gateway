package providers

import (
	"fmt"
	"net/http"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/stream"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/upstream"
)

type anthropicMessagesInvoker struct{}

func (i *anthropicMessagesInvoker) Invoke(gctx *core.GatewayContext, p core.Provider) error {
	ap, ok := p.(*AnthropicProvider)
	if !ok {
		return fmt.Errorf("expected *AnthropicProvider, got %T", p)
	}

	mocked, err := llm.TryMockMessagesProbe(gctx)
	if err != nil {
		return err
	}
	if mocked {
		return nil
	}

	endpoint := ap.baseURL + "/messages"

	h := make(http.Header)
	h.Set("Content-Type", "application/json")

	isOAuth := false
	if gctx.SelectedEndpoint != nil && gctx.SelectedEndpoint.AuthType == "oauth_token" {
		isOAuth = true
	}

	h.Set("Authorization", "Bearer "+ap.apiKey)
	if !isOAuth {
		h.Set("x-api-key", ap.apiKey)
	}

	// Forward client Anthropic protocol headers. Claude Code relies on anthropic-beta
	// for tools/thinking/caching features; dropping it breaks xAI Anthropic-compat.
	version := "2023-06-01"
	if gctx.Request != nil {
		if ver := gctx.Request.Header.Get("anthropic-version"); ver != "" {
			version = ver
		}
		if beta := gctx.Request.Header.Get("anthropic-beta"); beta != "" {
			h.Set("anthropic-beta", beta)
		}
	}
	h.Set("anthropic-version", version)

	body, promptApplied := applyPromptOverride(gctx.SelectedEndpoint, dialectProtocolAnthropic, gctx.RawBody)
	resp, err := upstream.Call(gctx, upstream.Request{
		Client:                  ap.client,
		URL:                     endpoint,
		Body:                    body,
		Header:                  h,
		OmitRequestBodyFromLogs: promptApplied,
	})
	if err != nil {
		return err
	}

	if gctx.IsStream {
		return stream.RelayPassthrough(gctx, resp)
	}
	defer resp.Close()
	return ap.handleMessagesNonStream(gctx, resp.Response)
}
