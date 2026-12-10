package usage_test

import (
	"testing"

	"github.com/tokenlive/tokenlive-gateway/pkg/usage"
)

func TestOpenAITokenExtractor_WithUsage(t *testing.T) {
	data := `{"id":"chatcmpl-123","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":20}}`
	var tokens usage.Tokens
	tokens.Observe(usage.OpenAI(data))
	pt, ct, cached, cc := tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens
	if pt != 10 || ct != 20 || cached != 0 || cc != 0 {
		t.Errorf("expected (10, 20, 0, 0), got (%d, %d, %d, %d)", pt, ct, cached, cc)
	}
}

func TestOpenAITokenExtractor_WithCachedUsage(t *testing.T) {
	data := `{"id":"chatcmpl-123","choices":[],"usage":{"prompt_tokens":100,"completion_tokens":20,"prompt_tokens_details":{"cached_tokens":40}}}`
	var tokens usage.Tokens
	tokens.Observe(usage.OpenAI(data))
	pt, ct, cached, cc := tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens
	if pt != 100 || ct != 20 || cached != 40 || cc != 0 {
		t.Errorf("expected (100, 20, 40, 0), got (%d, %d, %d, %d)", pt, ct, cached, cc)
	}
}

func TestOpenAITokenExtractor_NoUsage(t *testing.T) {
	data := `{"id":"chatcmpl-123","choices":[{"delta":{"content":"hi"}}]}`
	var tokens usage.Tokens
	tokens.Observe(usage.OpenAI(data))
	pt, ct, cached, cc := tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens
	if pt != 0 || ct != 0 || cached != 0 || cc != 0 {
		t.Errorf("expected (0, 0, 0, 0), got (%d, %d, %d, %d)", pt, ct, cached, cc)
	}
}

func TestOpenAITokenExtractor_InvalidJSON(t *testing.T) {
	var tokens usage.Tokens
	tokens.Observe(usage.OpenAI("not json"))
	pt, ct, cached, cc := tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens
	if pt != 0 || ct != 0 || cached != 0 || cc != 0 {
		t.Errorf("expected (0, 0, 0, 0), got (%d, %d, %d, %d)", pt, ct, cached, cc)
	}
}

func TestAnthropicTokenExtractor_MessageStart(t *testing.T) {
	data := `{"type":"message_start","message":{"id":"msg-1","usage":{"input_tokens":50,"output_tokens":0}}}`
	var tokens usage.Tokens
	tokens.Observe(usage.Anthropic(data))
	pt, ct, cached, cc := tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens
	if pt != 50 || ct != 0 || cached != 0 || cc != 0 {
		t.Errorf("expected (50, 0, 0, 0), got (%d, %d, %d, %d)", pt, ct, cached, cc)
	}
}

func TestAnthropicTokenExtractor_MessageStartWithCaching(t *testing.T) {
	// Anthropic 的 input_tokens 仅含「未命中缓存」部分，提取器需归一化为「总输入」对齐 OpenAI 语义：
	// total = input_tokens(100) + cache_read(60) + cache_creation(40) = 200
	data := `{"type":"message_start","message":{"id":"msg-1","usage":{"input_tokens":100,"output_tokens":0,"cache_read_input_tokens":60,"cache_creation_input_tokens":40}}}`
	var tokens usage.Tokens
	tokens.Observe(usage.Anthropic(data))
	pt, ct, cached, cc := tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens
	if pt != 200 || ct != 0 || cached != 60 || cc != 40 {
		t.Errorf("expected (200, 0, 60, 40), got (%d, %d, %d, %d)", pt, ct, cached, cc)
	}
}

func TestAnthropicTokenExtractor_MessageDelta(t *testing.T) {
	data := `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":30}}`
	var tokens usage.Tokens
	tokens.Observe(usage.Anthropic(data))
	pt, ct, cached, cc := tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens
	if pt != 0 || ct != 30 || cached != 0 || cc != 0 {
		t.Errorf("expected (0, 30, 0, 0), got (%d, %d, %d, %d)", pt, ct, cached, cc)
	}
}

func TestAnthropicTokenExtractor_MessageDeltaWithInputAndCaching(t *testing.T) {
	// message_delta 携带输入时同样归一化为总输入：80 + 120 + 10 = 210
	data := `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"input_tokens":80,"output_tokens":40,"cache_read_input_tokens":120,"cache_creation_input_tokens":10}}`
	var tokens usage.Tokens
	tokens.Observe(usage.Anthropic(data))
	pt, ct, cached, cc := tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens
	if pt != 210 || ct != 40 || cached != 120 || cc != 10 {
		t.Errorf("expected (210, 40, 120, 10), got (%d, %d, %d, %d)", pt, ct, cached, cc)
	}
}

func TestAnthropicTokenExtractor_ContentBlockDelta(t *testing.T) {
	data := `{"type":"content_block_delta","delta":{"type":"text_delta","text":"hello"}}`
	var tokens usage.Tokens
	tokens.Observe(usage.Anthropic(data))
	pt, ct, cached, cc := tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens
	if pt != 0 || ct != 0 || cached != 0 || cc != 0 {
		t.Errorf("expected (0, 0, 0, 0), got (%d, %d, %d, %d)", pt, ct, cached, cc)
	}
}

func TestAnthropicTokenExtractor_InvalidJSON(t *testing.T) {
	var tokens usage.Tokens
	tokens.Observe(usage.Anthropic("not json"))
	pt, ct, cached, cc := tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens
	if pt != 0 || ct != 0 || cached != 0 || cc != 0 {
		t.Errorf("expected (0, 0, 0, 0), got (%d, %d, %d, %d)", pt, ct, cached, cc)
	}
}

// 非流式整体响应：无 type 字段，顶层 usage。归一化 total = 100 + 60 + 40 = 200。
func TestAnthropicTokenExtractor_NonStreamWholeBody(t *testing.T) {
	data := `{"id":"msg-1","type":"message","role":"assistant","usage":{"input_tokens":100,"output_tokens":20,"cache_read_input_tokens":60,"cache_creation_input_tokens":40}}`
	var tokens usage.Tokens
	tokens.Observe(usage.Anthropic(data))
	pt, ct, cached, cc := tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens
	if pt != 200 || ct != 20 || cached != 60 || cc != 40 {
		t.Errorf("expected (200, 20, 60, 40), got (%d, %d, %d, %d)", pt, ct, cached, cc)
	}
}

func TestResponsesTokenExtractor_CompletedEvent(t *testing.T) {
	data := `{"type":"response.completed","response":{"id":"resp_1","status":"completed","usage":{"input_tokens":30,"output_tokens":12,"total_tokens":42,"input_tokens_details":{"cached_tokens":8}}}}`
	var tokens usage.Tokens
	tokens.Observe(usage.Responses(data))
	in, out, cached, cc := tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens
	if in != 30 || out != 12 || cached != 8 || cc != 0 {
		t.Errorf("expected (30, 12, 8, 0), got (%d, %d, %d, %d)", in, out, cached, cc)
	}
}

func TestResponsesTokenExtractor_DeltaEvent(t *testing.T) {
	data := `{"type":"response.output_text.delta","response_id":"resp_1","delta":"hi"}`
	var tokens usage.Tokens
	tokens.Observe(usage.Responses(data))
	in, out, cached, cc := tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens
	if in != 0 || out != 0 || cached != 0 || cc != 0 {
		t.Errorf("expected (0, 0, 0, 0), got (%d, %d, %d, %d)", in, out, cached, cc)
	}
}

func TestResponsesTokenExtractor_InvalidJSON(t *testing.T) {
	var tokens usage.Tokens
	tokens.Observe(usage.Responses("not json"))
	in, out, cached, cc := tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens
	if in != 0 || out != 0 || cached != 0 || cc != 0 {
		t.Errorf("expected (0, 0, 0, 0), got (%d, %d, %d, %d)", in, out, cached, cc)
	}
}

func TestGeminiTokenExtractor_WithCachedContent(t *testing.T) {
	data := `{"usageMetadata":{"promptTokenCount":100,"candidatesTokenCount":20,"cachedContentTokenCount":60,"totalTokenCount":120}}`
	var tokens usage.Tokens
	tokens.Observe(usage.Gemini(data))
	in, out, cached, cc := tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens
	if in != 100 || out != 20 || cached != 60 || cc != 0 {
		t.Errorf("expected (100, 20, 60, 0), got (%d, %d, %d, %d)", in, out, cached, cc)
	}
}

func TestGeminiInteractions_TopLevelAndNestedSSE(t *testing.T) {
	t.Run("non-stream top-level usage combines tool_use and thought tokens", func(t *testing.T) {
		data := `{"id":"v1_1","status":"completed","usage":{"total_input_tokens":11,"total_tool_use_tokens":4,"total_output_tokens":90,"total_thought_tokens":245,"total_cached_tokens":6,"total_tokens":350}}`
		obs := usage.GeminiInteractions(data)
		if obs.IsZero() {
			t.Fatal("expected non-zero observation for top-level usage")
		}
		var tokens usage.Tokens
		tokens.Observe(obs)
		if tokens.InputTokens != 15 || tokens.OutputTokens != 335 || tokens.CachedTokens != 6 || tokens.CacheCreationTokens != 0 {
			t.Fatalf("expected (15, 335, 6, 0), got (%d, %d, %d, %d)", tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens)
		}
	})

	t.Run("nested SSE interaction.usage with zero output and thought only", func(t *testing.T) {
		data := `{"event_type":"interaction.completed","interaction":{"id":"v1_2","status":"incomplete","usage":{"total_input_tokens":20,"total_output_tokens":0,"total_thought_tokens":18,"total_cached_tokens":5}}}`
		obs := usage.GeminiInteractions(data)
		if obs.IsZero() {
			t.Fatal("expected non-zero observation for nested interaction.usage")
		}
		var tokens usage.Tokens
		tokens.Observe(obs)
		if tokens.InputTokens != 20 || tokens.OutputTokens != 18 || tokens.CachedTokens != 5 || tokens.CacheCreationTokens != 0 {
			t.Fatalf("expected (20, 18, 5, 0), got (%d, %d, %d, %d)", tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens)
		}
	})

	t.Run("top-level usage takes precedence over nested interaction.usage", func(t *testing.T) {
		data := `{"usage":{"total_input_tokens":10,"total_output_tokens":3},"interaction":{"usage":{"total_input_tokens":99,"total_output_tokens":99}}}`
		obs := usage.GeminiInteractions(data)
		if obs.IsZero() {
			t.Fatal("expected non-zero observation")
		}
		var tokens usage.Tokens
		tokens.Observe(obs)
		if tokens.InputTokens != 10 || tokens.OutputTokens != 3 {
			t.Fatalf("expected (10, 3), got (%d, %d)", tokens.InputTokens, tokens.OutputTokens)
		}
	})

	t.Run("partial total_tool_use_tokens only", func(t *testing.T) {
		data := `{"usage":{"total_tool_use_tokens":7}}`
		obs := usage.GeminiInteractions(data)
		if obs.IsZero() {
			t.Fatal("expected non-zero observation for tool_use only")
		}
		var tokens usage.Tokens
		tokens.Observe(obs)
		if tokens.InputTokens != 7 || tokens.OutputTokens != 0 || tokens.CachedTokens != 0 {
			t.Fatalf("expected (7, 0, 0), got (%d, %d, %d)", tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens)
		}
	})

	t.Run("partial total_thought_tokens only", func(t *testing.T) {
		data := `{"interaction":{"usage":{"total_thought_tokens":12}}}`
		obs := usage.GeminiInteractions(data)
		if obs.IsZero() {
			t.Fatal("expected non-zero observation for thought_tokens only")
		}
		var tokens usage.Tokens
		tokens.Observe(obs)
		if tokens.InputTokens != 0 || tokens.OutputTokens != 12 || tokens.CachedTokens != 0 {
			t.Fatalf("expected (0, 12, 0), got (%d, %d, %d)", tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens)
		}
	})

	t.Run("negative counts clamp to zero before summation", func(t *testing.T) {
		data := `{"usage":{"total_input_tokens":-3,"total_tool_use_tokens":5,"total_output_tokens":-2,"total_thought_tokens":9,"total_cached_tokens":-1}}`
		obs := usage.GeminiInteractions(data)
		if obs.IsZero() {
			t.Fatal("expected non-zero observation")
		}
		var tokens usage.Tokens
		tokens.Observe(obs)
		if tokens.InputTokens != 5 || tokens.OutputTokens != 9 || tokens.CachedTokens != 0 {
			t.Fatalf("expected (5, 9, 0), got (%d, %d, %d)", tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens)
		}
	})

	t.Run("zero or empty usage payload returns IsZero", func(t *testing.T) {
		for _, data := range []string{
			`{"event_type":"interaction.created","interaction":{"id":"v1_3","status":"in_progress"}}`,
			`{"usage":{}}`,
			`{"usage":{"total_tokens":50}}`,
		} {
			if obs := usage.GeminiInteractions(data); !obs.IsZero() {
				t.Fatalf("expected IsZero() == true for %s", data)
			}
		}
	})

	t.Run("explicit zero usage field is not IsZero", func(t *testing.T) {
		obs := usage.GeminiInteractions(`{"usage":{"total_input_tokens":0,"total_output_tokens":0}}`)
		if obs.IsZero() {
			t.Fatal("expected IsZero() == false when explicit zero fields are present")
		}
	})

	t.Run("invalid JSON returns IsZero", func(t *testing.T) {
		for _, data := range []string{"not-json", ""} {
			if obs := usage.GeminiInteractions(data); !obs.IsZero() {
				t.Fatalf("expected IsZero() == true for %q", data)
			}
		}
	})

	t.Run("zero placeholders in later frame do not overwrite previously observed values", func(t *testing.T) {
		var tokens usage.Tokens
		tokens.Observe(usage.GeminiInteractions(`{"event_type":"interaction.incomplete","interaction":{"usage":{"total_input_tokens":25,"total_output_tokens":10,"total_thought_tokens":5,"total_cached_tokens":8}}}`))
		tokens.Observe(usage.GeminiInteractions(`{"event_type":"interaction.completed","interaction":{"usage":{"total_input_tokens":0,"total_tool_use_tokens":0,"total_output_tokens":0,"total_thought_tokens":0,"total_cached_tokens":0}}}`))
		tokens.Observe(usage.GeminiInteractions(`{"event_type":"interaction.completed"}`))
		tokens.Observe(usage.GeminiInteractions("not-json"))
		if tokens.InputTokens != 25 || tokens.OutputTokens != 15 || tokens.CachedTokens != 8 || tokens.CacheCreationTokens != 0 {
			t.Fatalf("expected (25, 15, 8, 0), got (%d, %d, %d, %d)", tokens.InputTokens, tokens.OutputTokens, tokens.CachedTokens, tokens.CacheCreationTokens)
		}
	})
}
