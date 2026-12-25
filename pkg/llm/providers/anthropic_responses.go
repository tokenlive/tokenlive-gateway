package providers

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"go.uber.org/zap"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/stream"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/translate"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/upstream"
)

// anthropicResponsesInvoker serves client /responses requests on an Anthropic Messages
// upstream: request Responses→Messages, response Messages→Responses (stream + non-stream).
type anthropicResponsesInvoker struct{}

func (i *anthropicResponsesInvoker) Invoke(gctx *core.GatewayContext, p core.Provider) error {
	ap, ok := p.(*AnthropicProvider)
	if !ok {
		return fmt.Errorf("expected *AnthropicProvider, got %T", p)
	}

	// 1. Protocol translation: Responses -> Anthropic Messages (pure function).
	// gctx.Model is the engine-resolved upstream model name.
	var maxOutputTokens int
	if gctx.SelectedEndpoint != nil {
		maxOutputTokens = int(gctx.SelectedEndpoint.MaxOutputTokens)
	}
	req, err := translate.ResponsesRequestToMessages(gctx.RawBody, gctx.Model, maxOutputTokens)
	if err != nil {
		return fmt.Errorf("translate responses request: %w", err)
	}
	for _, w := range req.Warnings {
		gctx.Logger(zap.L()).Warn("responses to messages translation degraded",
			zap.String("warning", w), zap.String("model", gctx.Model))
	}
	gctx.RawBody = req.Body

	// 2. Call upstream /messages (same auth as native messages invoker).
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
	h.Set("anthropic-version", "2023-06-01")

	body, promptApplied := applyPromptOverride(gctx.SelectedEndpoint, dialectProtocolAnthropic, req.Body)
	resp, err := upstream.Call(gctx, upstream.Request{
		Client:                  ap.client,
		URL:                     endpoint,
		Body:                    body,
		Header:                  h,
		OmitRequestBodyFromLogs: promptApplied,
	})
	if err != nil {
		return enrichAnthropicError(err, gctx.UpstreamBody)
	}

	// 3. Translate response Messages -> Responses.
	if gctx.IsStream {
		return relayAnthropicResponsesStream(gctx, resp)
	}
	defer resp.Close()

	body, err = io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	gctx.TriggerFirstByte()

	res, err := translate.MessagesResponseToResponses(body, responsesReplyModel(gctx))
	if err != nil {
		return fmt.Errorf("translate messages response: %w", err)
	}
	gctx.UpstreamBody = res.Body
	var result map[string]interface{}
	if err := json.Unmarshal(res.Body, &result); err != nil {
		return fmt.Errorf("parse translated response: %w", err)
	}
	gctx.Response = result
	gctx.MergeUsage(res.Usage)
	return nil
}

// responsesReplyModel returns the client-facing model name for response payloads.
func responsesReplyModel(gctx *core.GatewayContext) string {
	if gctx.OriginalModel != "" {
		return gctx.OriginalModel
	}
	return gctx.Model
}

// enrichAnthropicError rewrites the upstream error body into the Responses error
// envelope inside the error string, keeping the "upstream error: status N" prefix
// that engine.getErrorCode parses. Falls back to the original error otherwise.
func enrichAnthropicError(err error, upstreamBody []byte) error {
	if len(upstreamBody) == 0 {
		return err
	}
	converted, ok := translate.MessagesErrorToResponses(upstreamBody)
	if !ok {
		return err
	}
	status := 0
	if _, scanErr := fmt.Sscanf(err.Error(), "upstream error: status %d", &status); scanErr != nil || status == 0 {
		return err
	}
	return fmt.Errorf("upstream error: status %d, body: %s", status, string(converted))
}

func relayAnthropicResponsesStream(gctx *core.GatewayContext, src stream.UpstreamStream) error {
	return stream.RelayTranslated(
		gctx,
		src,
		newMessagesToResponsesCodec(responsesReplyModel(gctx)),
		stream.WithRequireTerminal(true),
	)
}
