package llm_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/stream"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/translate"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/upstream"
	"github.com/tokenlive/tokenlive-gateway/pkg/usage"
)

func TestAnthropicUsageConsistentAcrossPassthroughAndTranslations(t *testing.T) {
	chat, responses := translate.NewMessagesToChatStream("model"), translate.NewMessagesToResponsesStream("model")
	chatContext, responsesContext := &core.GatewayContext{}, &core.GatewayContext{}
	steps := []struct {
		frame string
		want  usage.Tokens
	}{
		{`{"type":"message_start","message":{"usage":{"input_tokens":100,"cache_read_input_tokens":40,"cache_creation_input_tokens":10}}}`, usage.Tokens{InputTokens: 150, CachedTokens: 40, CacheCreationTokens: 10}},
		{`{"type":"message_delta","usage":{"cache_read_input_tokens":60,"output_tokens":20}}`, usage.Tokens{InputTokens: 170, OutputTokens: 20, CachedTokens: 60, CacheCreationTokens: 10}},
		{`{"type":"message_delta","usage":{"input_tokens":120}}`, usage.Tokens{InputTokens: 190, OutputTokens: 20, CachedTokens: 60, CacheCreationTokens: 10}},
		{`{"type":"message_delta","usage":{"output_tokens":20}}`, usage.Tokens{InputTokens: 190, OutputTokens: 20, CachedTokens: 60, CacheCreationTokens: 10}},
		{`{"type":"message_delta","usage":{"input_tokens":0,"output_tokens":0,"cache_read_input_tokens":0}}`, usage.Tokens{InputTokens: 190, OutputTokens: 20, CachedTokens: 60, CacheCreationTokens: 10}},
		{"not json", usage.Tokens{InputTokens: 190, OutputTokens: 20, CachedTokens: 60, CacheCreationTokens: 10}},
	}

	var sseBuf strings.Builder
	for _, step := range steps {
		sseBuf.WriteString("data: " + step.frame + "\n\n")
		_, chatMeta := chat.FeedJSON(step.frame)
		chatContext.MergeUsage(chatMeta.TokenUsage)
		_, responsesMeta := responses.FeedJSON(step.frame)
		responsesContext.MergeUsage(responsesMeta.TokenUsage)
		for name, got := range map[string]usage.Tokens{"MessagesToChat": chatContext.Usage(), "MessagesToResponses": responsesContext.Usage()} {
			if got != step.want {
				t.Fatalf("%s after %s: got %+v, want %+v", name, step.frame, got, step.want)
			}
		}
	}
	sseBuf.WriteString("data: {\"type\":\"message_stop\"}\n\n")

	// Feed the same SSE stream through StreamRelay (split across arbitrary chunk sizes).
	native := &core.GatewayContext{
		Ctx:            t.Context(),
		Request:        httptest.NewRequest(http.MethodPost, "/v1/messages", nil),
		ResponseWriter: httptest.NewRecorder(),
		RequestType:    core.RequestTypeMessages,
		StartTime:      time.Now(),
		IsStream:       true,
	}
	resp := upstream.NewResponse(&http.Response{Body: io.NopCloser(&splitReader{data: sseBuf.String(), step: 9})}, nil, nil)
	if err := stream.RelayPassthrough(native, resp); err != nil {
		t.Fatalf("RelayPassthrough failed: %v", err)
	}
	wantFinal := steps[len(steps)-1].want
	if native.Usage() != wantFinal || chatContext.Usage() != wantFinal || responsesContext.Usage() != wantFinal {
		t.Fatalf("stream usage mismatch: native=%+v chat=%+v responses=%+v want=%+v", native.Usage(), chatContext.Usage(), responsesContext.Usage(), wantFinal)
	}

	// Whole JSON responses must produce the same totals as the stream above.
	body := []byte(`{"id":"msg_1","role":"assistant","content":[],"usage":{"input_tokens":120,"output_tokens":20,"cache_read_input_tokens":60,"cache_creation_input_tokens":10}}`)
	chatReply, err := translate.MessagesToChatCompletion(body, "model")
	if err != nil {
		t.Fatal(err)
	}
	responsesReply, err := translate.MessagesResponseToResponses(body, "model")
	if err != nil {
		t.Fatal(err)
	}
	if chatReply.Usage != native.Usage() || responsesReply.Usage != native.Usage() {
		t.Fatalf("whole replies disagree with stream: chat=%+v responses=%+v stream=%+v", chatReply.Usage, responsesReply.Usage, native.Usage())
	}
}

type splitReader struct {
	data string
	step int
	idx  int
}

func (r *splitReader) Read(p []byte) (int, error) {
	if r.idx >= len(r.data) {
		return 0, io.EOF
	}
	end := min(len(r.data), r.idx+r.step)
	n := copy(p, r.data[r.idx:end])
	r.idx += n
	return n, nil
}
