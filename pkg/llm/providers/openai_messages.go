package providers

import (
	"encoding/json"
	"fmt"
	"io"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/stream"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/translate"
)

type openaiMessagesInvoker struct{}

func (i *openaiMessagesInvoker) Invoke(gctx *core.GatewayContext, p core.Provider) error {
	op, ok := p.(*OpenAIProvider)
	if !ok {
		return fmt.Errorf("expected *OpenAIProvider, got %T", p)
	}

	// 1. Translate request body (Anthropic -> OpenAI)
	var payload map[string]interface{}
	if err := json.Unmarshal(gctx.RawBody, &payload); err != nil {
		return fmt.Errorf("parse raw body: %w", err)
	}

	mocked, err := llm.TryMockMessagesProbe(gctx)
	if err != nil {
		return err
	}
	if mocked {
		return nil
	}

	// 1b. Protocol translation: Anthropic Messages -> OpenAI Chat (pure function)
	newBody, err := translate.MessagesRequestToChat(gctx.RawBody, translate.MessagesToChatOptions{
		OfficialOrTest: translate.IsOfficialOrTestBaseURL(op.baseURL),
	})
	if err != nil {
		return err
	}

	// 2. Override request URL — redirect to upstream provider's /chat/completions endpoint and execute
	endpoint := op.baseURL + "/chat/completions"
	resp, err := op.callUpstream(gctx, endpoint, newBody)
	if err != nil {
		return err
	}

	// 3. Translate response body (OpenAI -> Anthropic)
	if gctx.IsStream {
		return relayMessagesStream(gctx, resp)
	}
	defer resp.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	gctx.UpstreamBody = body
	gctx.TriggerFirstByte()
	if err := translateNonStreamResponse(gctx); err != nil {
		return fmt.Errorf("translate response: %w", err)
	}
	return nil
}

func translateNonStreamResponse(gctx *core.GatewayContext) error {
	respModel := gctx.OriginalModel
	if respModel == "" {
		respModel = gctx.Model
	}

	res, err := translate.ChatCompletionToMessages(gctx.UpstreamBody, respModel)
	if err != nil {
		return err
	}

	if gctx.Request != nil {
		if ver := gctx.Request.Header.Get("anthropic-version"); ver != "" {
			gctx.ResponseWriter.Header().Set("anthropic-version", ver)
		}
	}

	gctx.UpstreamBody = res.Body
	var result map[string]interface{}
	if err := json.Unmarshal(res.Body, &result); err != nil {
		return err
	}
	gctx.Response = result
	gctx.MergeUsage(res.Usage)
	return nil
}

func setStreamDiagTag(gctx *core.GatewayContext, key, value string) {
	if gctx == nil || value == "" {
		return
	}
	if gctx.Tags == nil {
		gctx.Tags = make(map[string]string)
	}
	gctx.Tags[key] = value
}

func relayMessagesStream(gctx *core.GatewayContext, src stream.UpstreamStream) error {
	respModel := gctx.OriginalModel
	if respModel == "" {
		respModel = gctx.Model
	}
	return stream.RelayTranslated(
		gctx,
		src,
		newChatToMessagesCodec(respModel, gctx.Usage()),
		stream.WithRequireTerminal(true),
	)
}
