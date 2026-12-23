package providers

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tokenlive/tokenlive-gateway/pkg/core"
)

func promptOverrideEndpoint(cfg string) *core.Endpoint {
	return &core.Endpoint{
		DialectImplementations: []string{dialectPromptOverride},
		DialectConfigs: map[string]json.RawMessage{
			dialectPromptOverride: json.RawMessage(cfg),
		},
	}
}

func TestPromptOverrideOpenAIChatModes(t *testing.T) {
	const base = `{"model":"m","messages":[{"role":"system","content":"orig"},{"role":"user","content":"hi"}]}`

	t.Run("append", func(t *testing.T) {
		ep := promptOverrideEndpoint(`{"mode":"append","system_prompt":"extra"}`)
		out, ok := applyPromptOverride(ep, dialectProtocolOpenAIChat, []byte(base))
		require.True(t, ok)
		var payload struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		require.NoError(t, json.Unmarshal(out, &payload))
		require.Len(t, payload.Messages, 2)
		require.Equal(t, "orig\nextra", payload.Messages[0].Content)
	})

	t.Run("prepend", func(t *testing.T) {
		ep := promptOverrideEndpoint(`{"mode":"prepend","system_prompt":"first"}`)
		out, ok := applyPromptOverride(ep, dialectProtocolOpenAIChat, []byte(base))
		require.True(t, ok)
		var payload struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		require.NoError(t, json.Unmarshal(out, &payload))
		require.Equal(t, "first\norig", payload.Messages[0].Content)
	})

	t.Run("replace", func(t *testing.T) {
		const withDev = `{"model":"m","messages":[{"role":"developer","content":"d"},{"role":"system","content":"s"},{"role":"user","content":"hi"}]}`
		ep := promptOverrideEndpoint(`{"mode":"replace","system_prompt":"only"}`)
		out, ok := applyPromptOverride(ep, dialectProtocolOpenAIChat, []byte(withDev))
		require.True(t, ok)
		var payload struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		require.NoError(t, json.Unmarshal(out, &payload))
		require.Len(t, payload.Messages, 2)
		require.Equal(t, "system", payload.Messages[0].Role)
		require.Equal(t, "only", payload.Messages[0].Content)
	})

	t.Run("strip", func(t *testing.T) {
		ep := promptOverrideEndpoint(`{"mode":"strip"}`)
		out, ok := applyPromptOverride(ep, dialectProtocolOpenAIChat, []byte(base))
		require.True(t, ok)
		var payload struct {
			Messages []struct {
				Role string `json:"role"`
			} `json:"messages"`
		}
		require.NoError(t, json.Unmarshal(out, &payload))
		require.Len(t, payload.Messages, 1)
		require.Equal(t, "user", payload.Messages[0].Role)
	})
}

func TestPromptOverrideOpenAIResponsesModes(t *testing.T) {
	const base = `{"model":"m","instructions":"orig","input":[{"role":"system","content":"sys"},{"role":"user","content":"hi"}]}`

	out, ok := applyPromptOverride(promptOverrideEndpoint(`{"mode":"append","system_prompt":"extra"}`), dialectProtocolOpenAIResponses, []byte(base))
	require.True(t, ok)
	require.Contains(t, string(out), `"instructions":"orig\nextra"`)

	out, ok = applyPromptOverride(promptOverrideEndpoint(`{"mode":"replace","system_prompt":"new"}`), dialectProtocolOpenAIResponses, []byte(base))
	require.True(t, ok)
	var replaced map[string]any
	require.NoError(t, json.Unmarshal(out, &replaced))
	require.Equal(t, "new", replaced["instructions"])
	require.Len(t, replaced["input"].([]any), 1)

	out, ok = applyPromptOverride(promptOverrideEndpoint(`{"mode":"strip"}`), dialectProtocolOpenAIResponses, []byte(base))
	require.True(t, ok)
	var stripped map[string]any
	require.NoError(t, json.Unmarshal(out, &stripped))
	_, hasInst := stripped["instructions"]
	require.False(t, hasInst)
	require.Len(t, stripped["input"].([]any), 1)
}

func TestPromptOverrideAnthropicCacheControl(t *testing.T) {
	const arraySystem = `{"model":"claude","system":[{"type":"text","text":"cached","cache_control":{"type":"ephemeral"}}],"messages":[{"role":"user","content":"hi"}]}`

	// preserve_cache_control defaults to true: append adds a new block and preserves existing cache_control.
	out, ok := applyPromptOverride(promptOverrideEndpoint(`{"mode":"append","system_prompt":"extra"}`), dialectProtocolAnthropic, []byte(arraySystem))
	require.True(t, ok)
	var payload struct {
		System []map[string]any `json:"system"`
	}
	require.NoError(t, json.Unmarshal(out, &payload))
	require.Len(t, payload.System, 2)
	require.Equal(t, "cached", payload.System[0]["text"])
	require.NotNil(t, payload.System[0]["cache_control"])
	require.Equal(t, "extra", payload.System[1]["text"])

	// When preserve_cache_control is false, merges into the existing text block.
	out, ok = applyPromptOverride(promptOverrideEndpoint(`{"mode":"append","system_prompt":"extra","preserve_cache_control":false}`), dialectProtocolAnthropic, []byte(arraySystem))
	require.True(t, ok)
	require.NoError(t, json.Unmarshal(out, &payload))
	require.Len(t, payload.System, 1)
	require.Equal(t, "cached\nextra", payload.System[0]["text"])
}

func TestPromptOverrideGeminiModes(t *testing.T) {
	const camel = `{"systemInstruction":{"parts":[{"text":"orig"}]},"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`
	out, ok := applyPromptOverride(promptOverrideEndpoint(`{"mode":"prepend","system_prompt":"pre"}`), dialectProtocolGemini, []byte(camel))
	require.True(t, ok)
	var payload struct {
		SystemInstruction struct {
			Parts []struct {
				Text string `json:"text"`
			} `json:"parts"`
		} `json:"systemInstruction"`
	}
	require.NoError(t, json.Unmarshal(out, &payload))
	require.Len(t, payload.SystemInstruction.Parts, 2)
	require.Equal(t, "pre", payload.SystemInstruction.Parts[0].Text)
	require.Equal(t, "orig", payload.SystemInstruction.Parts[1].Text)

	const snake = `{"system_instruction":"orig","input":"hi"}`
	out, ok = applyPromptOverride(promptOverrideEndpoint(`{"mode":"append","system_prompt":"tail"}`), dialectProtocolGeminiInteractions, []byte(snake))
	require.True(t, ok)
	require.Contains(t, string(out), `"system_instruction":"orig\ntail"`)
}

func TestPromptOverrideStripTagsAndRollback(t *testing.T) {
	// Empty strip_tags leaves user messages untouched.
	const untouched = `{"messages":[{"role":"user","content":"<custom_meta>keep</custom_meta> hello"}]}`
	out, ok := applyPromptOverride(promptOverrideEndpoint(`{"mode":"append","system_prompt":"","strip_tags":[]}`), dialectProtocolOpenAIChat, []byte(untouched))
	require.False(t, ok)
	require.Equal(t, untouched, string(out))

	// Paired, attributed, self-closing, and unclosed tags (truncated to blank line).
	input := "<custom_meta attr=\"1\">drop paired</custom_meta>\n<flag/>\n<open_tag>drop unclosed\nstill inside\n\nactual question"
	cleaned := stripXMLTags(input, []string{"custom_meta", "flag", "open_tag"})
	require.Equal(t, "actual question", cleaned)

	// Empty-message rollback protects against upstream 400.
	const onlyTag = `{"messages":[{"role":"user","content":"<custom_meta>only</custom_meta>"}]}`
	out, ok = applyPromptOverride(promptOverrideEndpoint(`{"mode":"append","strip_tags":["custom_meta"]}`), dialectProtocolOpenAIChat, []byte(onlyTag))
	require.False(t, ok)
	require.Equal(t, onlyTag, string(out))

	// Multimodal preservation: non-text block remains intact even when text block becomes empty.
	const multimodal = `{"messages":[{"role":"user","content":[{"type":"text","text":"<custom_meta>only</custom_meta>"},{"type":"image_url","image_url":{"url":"https://example.com/a.png"}}]}]}`
	out, ok = applyPromptOverride(promptOverrideEndpoint(`{"mode":"append","strip_tags":["custom_meta"]}`), dialectProtocolAnthropic, []byte(multimodal))
	require.True(t, ok)
	require.Contains(t, string(out), "https://example.com/a.png")
	require.NotContains(t, string(out), "custom_meta")
}

func TestPromptOverrideDefensiveMalformedJSON(t *testing.T) {
	bad := []byte(`{not-json`)
	out, ok := applyPromptOverride(promptOverrideEndpoint(`{"mode":"replace","system_prompt":"x"}`), dialectProtocolOpenAIChat, bad)
	require.False(t, ok)
	require.Equal(t, bad, out)
}

func TestPromptOverrideProviderInvokePreservesRawBody(t *testing.T) {
	ep := promptOverrideEndpoint(`{"mode":"append","system_prompt":"gw-note"}`)
	ep.RequestTypes = []core.RequestType{core.RequestTypeChatCompletion, core.RequestTypeResponses, core.RequestTypeMessages, core.RequestTypeGeminiGenerateContent, core.RequestTypeGeminiInteractions}

	cases := []struct {
		name          string
		model         string
		requestType   core.RequestType
		interactionOp core.InteractionOp
		provider      func(url string) core.Provider
		body          string
		wantSubstr    string
		response      string
	}{
		{
			name:        "openai chat",
			model:       "m",
			requestType: core.RequestTypeChatCompletion,
			provider:    func(url string) core.Provider { return NewOpenAIProvider("t", url, "k", nil) },
			body:        `{"model":"m","messages":[{"role":"user","content":"hi"}]}`,
			wantSubstr:  `"content":"gw-note"`,
			response:    `{"id":"1","choices":[{"message":{"role":"assistant","content":"ok"}}]}`,
		},
		{
			name:        "openai native responses",
			model:       "m",
			requestType: core.RequestTypeResponses,
			provider:    func(url string) core.Provider { return NewOpenAIProvider("t", url, "k", nil) },
			body:        `{"model":"m","input":"hi"}`,
			wantSubstr:  `"instructions":"gw-note"`,
			response:    `{"id":"resp_1","object":"response","output":[]}`,
		},
		{
			name:        "anthropic messages",
			model:       "claude",
			requestType: core.RequestTypeMessages,
			provider:    func(url string) core.Provider { return NewAnthropicProvider("t", url, "k", nil) },
			body:        `{"model":"claude","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`,
			wantSubstr:  `"system":"gw-note"`,
			response:    `{"id":"msg_1","type":"message","content":[{"type":"text","text":"ok"}]}`,
		},
		{
			name:        "gemini generateContent",
			model:       "gemini",
			requestType: core.RequestTypeGeminiGenerateContent,
			provider:    func(url string) core.Provider { return NewGeminiProvider("t", url, "k", nil) },
			body:        `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`,
			wantSubstr:  `"systemInstruction":{"parts":[{"text":"gw-note"}]}`,
			response:    `{"candidates":[{"content":{"parts":[{"text":"ok"}]}}]}`,
		},
		{
			name:          "gemini interactions create",
			model:         "gemini",
			requestType:   core.RequestTypeGeminiInteractions,
			interactionOp: core.InteractionOpCreate,
			provider:      func(url string) core.Provider { return NewGeminiProvider("t", url, "k", nil) },
			body:          `{"model":"gemini","input":"hi"}`,
			wantSubstr:    `"system_instruction":{"parts":[{"text":"gw-note"}]}`,
			response:      `{"id":"int_1","status":"completed"}`,
		},
		{
			name:        "joycode chat",
			model:       "m",
			requestType: core.RequestTypeChatCompletion,
			provider:    func(url string) core.Provider { return NewJoyCodeProvider("t", url, "k", nil) },
			body:        `{"model":"m","messages":[{"role":"user","content":"hi"}]}`,
			wantSubstr:  `"content":"gw-note"`,
			response:    `{"id":"1","choices":[{"message":{"role":"assistant","content":"ok"}}]}`,
		},
		{
			name:        "joycode responses",
			model:       "m",
			requestType: core.RequestTypeResponses,
			provider:    func(url string) core.Provider { return NewJoyCodeProvider("t", url, "k", nil) },
			body:        `{"model":"m","input":"hi"}`,
			wantSubstr:  `"instructions":"gw-note"`,
			response:    `{"id":"resp_1","object":"response","output":[]}`,
		},
		{
			name:        "joycode messages",
			model:       "claude-3-5-sonnet-v2",
			requestType: core.RequestTypeMessages,
			provider:    func(url string) core.Provider { return NewJoyCodeProvider("t", url, "k", nil) },
			body:        `{"model":"claude-3-5-sonnet-v2","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`,
			wantSubstr:  `"system":"gw-note"`,
			response:    `{"id":"msg_1","type":"message","content":[{"type":"text","text":"ok"}]}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			received := make(chan string, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				data, _ := io.ReadAll(r.Body)
				received <- string(data)
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tc.response)
			}))
			defer server.Close()

			gctx := core.AcquireContext(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body)))
			defer core.ReleaseContext(gctx)
			gctx.RawBody = []byte(tc.body)
			gctx.Model = tc.model
			gctx.RequestType = tc.requestType
			gctx.InteractionOp = tc.interactionOp
			gctx.SelectedEndpoint = ep

			err := tc.provider(server.URL).Invoke(gctx)
			require.NoError(t, err)
			require.Equal(t, tc.body, string(gctx.RawBody), "gctx.RawBody must not be mutated")
			require.Contains(t, <-received, tc.wantSubstr)
		})
	}
}
