package providers

import (
	"encoding/json"
	"fmt"
	"io"

	"go.uber.org/zap"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/stream"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/translate"
)

type openaiResponsesInvoker struct{}

func (i *openaiResponsesInvoker) Invoke(gctx *core.GatewayContext, p core.Provider) error {
	gctx.Logger(zap.L()).Info("openaiResponsesInvoker Invoke entry called", zap.String("model", gctx.Model), zap.String("req_type", string(gctx.RequestType)))
	op, ok := p.(*OpenAIProvider)
	if !ok {
		return fmt.Errorf("expected *OpenAIProvider, got %T", p)
	}

	// 1. Branch decision: does the endpoint natively support responses?
	hasResponseCapability := false
	if gctx.SelectedEndpoint != nil {
		for _, cap := range gctx.SelectedEndpoint.RequestTypes {
			if cap == core.RequestTypeResponses {
				hasResponseCapability = true
				break
			}
		}
	}

	// Branch A: native same-name forwarding.
	// Codex sends a client-side description on server-executed tool_search.
	// OpenAI rejects that field with 400 invalid_request_error; strip only it.
	if hasResponseCapability {
		if body, stripped, err := translate.StripToolSearchDescription(gctx.RawBody); err != nil {
			gctx.Logger(zap.L()).Warn("failed to strip tool_search description", zap.Error(err))
		} else if stripped {
			gctx.RawBody = body
			gctx.Logger(zap.L()).Debug("stripped tool_search description for native responses")
		}
		endpoint := op.baseURL + "/responses"
		return op.doRequest(gctx, endpoint, gctx.RawBody)
	}

	// Branch B: protocol downgrade and translation (Responses -> Chat/Completions)
	newBody, toolMapper, err := translate.ResponsesRequestToChat(gctx.RawBody)
	if err != nil {
		return err
	}
	endpoint := op.baseURL + "/chat/completions"
	resp, err := op.callUpstream(gctx, endpoint, newBody)
	if err != nil {
		return err
	}

	if gctx.IsStream {
		return relayResponsesStream(gctx, resp, toolMapper)
	}
	defer resp.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	gctx.UpstreamBody = body
	gctx.TriggerFirstByte()
	if err := translateResponsesNonStreamResponse(gctx, toolMapper); err != nil {
		return fmt.Errorf("translate response: %w", err)
	}
	return nil
}

// Compatible with same-package callers (joycode / tests)
func translateResponsesToChatCompletion(rawBody []byte) ([]byte, error) {
	body, _, err := translate.ResponsesRequestToChat(rawBody)
	return body, err
}

func translateResponsesNonStreamResponse(gctx *core.GatewayContext, toolMapper *translate.ToolNameMapper) error {
	res, err := translate.ChatCompletionToResponses(gctx.UpstreamBody, gctx.Model, toolMapper)
	if err != nil {
		return err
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

func relayResponsesStream(gctx *core.GatewayContext, src stream.UpstreamStream, toolMapper *translate.ToolNameMapper) error {
	return stream.RelayTranslated(
		gctx,
		src,
		newChatToResponsesCodec(gctx.Model, toolMapper, gctx.Usage()),
		stream.WithRequireTerminal(true),
	)
}
