package stream

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// SniffHTMLPreCommit detects HTML error pages returned instead of an SSE stream.
func SniffHTMLPreCommit(raw []byte) error {
	trimmed := bytes.TrimSpace(raw)
	if bytes.HasPrefix(trimmed, []byte("<!DOCTYPE")) ||
		bytes.HasPrefix(trimmed, []byte("<html")) ||
		bytes.HasPrefix(trimmed, []byte("<HTML")) {
		return fmt.Errorf("upstream returned HTML error response instead of SSE stream")
	}
	return nil
}

// SniffOpenAIJSONError detects plain JSON error payloads returned instead of an SSE stream.
func SniffOpenAIJSONError(raw []byte) error {
	trimmed := strings.TrimSpace(string(raw))
	if !strings.HasPrefix(trimmed, "{") {
		return nil
	}

	var errJSON struct {
		Error struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    any    `json:"code"`
		} `json:"error"`
		Message string `json:"message"`
	}
	if jsonErr := json.Unmarshal([]byte(trimmed), &errJSON); jsonErr == nil {
		errMsg := errJSON.Error.Message
		if errMsg == "" {
			errMsg = errJSON.Message
		}
		if errMsg == "" {
			errMsg = trimmed
		}
		return fmt.Errorf("upstream returned JSON error: %s", errMsg)
	}
	return fmt.Errorf("upstream stream returned JSON error body: %s", trimmed)
}

// SniffOpenAIEventError detects OpenAI-style {"error": ...} SSE payloads, including nested cause JSON.
func SniffOpenAIEventError(data string) error {
	if !strings.Contains(data, `"error"`) {
		return nil
	}

	cleanData := strings.TrimSpace(data)
	if strings.HasPrefix(cleanData, "data:") {
		cleanData = strings.TrimSpace(strings.TrimPrefix(cleanData, "data:"))
	}

	var errChunk struct {
		Error *struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    any    `json:"code"`
			Cause   string `json:"cause"`
		} `json:"error"`
	}
	if json.Unmarshal([]byte(cleanData), &errChunk) != nil || errChunk.Error == nil || (errChunk.Error.Message == "" && errChunk.Error.Type == "") {
		return nil
	}

	errMsg := errChunk.Error.Message
	if errChunk.Error.Cause != "" {
		var innerErr struct {
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal([]byte(errChunk.Error.Cause), &innerErr) == nil && innerErr.Error.Message != "" {
			errMsg = fmt.Sprintf("%s (cause: %s)", errMsg, innerErr.Error.Message)
		} else {
			errMsg = fmt.Sprintf("%s (cause: %s)", errMsg, errChunk.Error.Cause)
		}
	}
	return fmt.Errorf("upstream stream returned error event: %s", errMsg)
}

// ExtractOpenAIResponsesMeta extracts normalized response_id, response_model, and terminal completion status.
func ExtractOpenAIResponsesMeta(data string) (respID, model string, terminal bool) {
	cleanData := strings.TrimSpace(data)
	if strings.HasPrefix(cleanData, "data:") {
		cleanData = strings.TrimSpace(strings.TrimPrefix(cleanData, "data:"))
	}
	if cleanData == "" || cleanData == "[DONE]" {
		return "", "", false
	}

	var chunk struct {
		Type       string `json:"type"`
		ResponseID string `json:"response_id"`
		Model      string `json:"model"`
		Response   *struct {
			ID    string `json:"id"`
			Model string `json:"model"`
		} `json:"response"`
	}
	if json.Unmarshal([]byte(cleanData), &chunk) != nil {
		return "", "", false
	}

	respID = chunk.ResponseID
	if respID == "" && chunk.Response != nil {
		respID = chunk.Response.ID
	}
	if respID != "" {
		if strings.HasPrefix(respID, "chatcmpl-") {
			respID = strings.Replace(respID, "chatcmpl-", "resp_", 1)
		} else if !strings.HasPrefix(respID, "resp_") {
			respID = "resp_" + respID
		}
	}

	model = chunk.Model
	if model == "" && chunk.Response != nil {
		model = chunk.Response.Model
	}

	terminal = chunk.Type == "response.done" || chunk.Type == "response.completed"
	return respID, model, terminal
}

// IsAnthropicMessageStop reports whether SSE data is an Anthropic message_stop event payload.
func IsAnthropicMessageStop(data string) bool {
	data = strings.TrimSpace(data)
	if data == "" || data == "[DONE]" {
		return false
	}
	if !strings.Contains(data, "message_stop") {
		return false
	}
	var ev struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal([]byte(data), &ev); err != nil {
		return false
	}
	return ev.Type == "message_stop"
}

// ContentLength extracts incremental output text length for stream-abort usage estimation.
func ContentLength(protocol string, data string) int {
	if data == "" || data == "[DONE]" {
		return 0
	}
	switch protocol {
	case "anthropic":
		var payload struct {
			Delta *struct {
				Text     string `json:"text"`
				Thinking string `json:"thinking"`
			} `json:"delta"`
		}
		if err := json.Unmarshal([]byte(data), &payload); err == nil && payload.Delta != nil {
			return len(payload.Delta.Text) + len(payload.Delta.Thinking)
		}
	case "gemini":
		var payload struct {
			Candidates []struct {
				Content struct {
					Parts []struct {
						Text string `json:"text"`
					} `json:"parts"`
				} `json:"content"`
			} `json:"candidates"`
			EventType string `json:"event_type"`
			Delta     *struct {
				Type    string `json:"type"`
				Text    string `json:"text"`
				Thought string `json:"thought"`
			} `json:"delta"`
		}
		if err := json.Unmarshal([]byte(data), &payload); err == nil {
			total := 0
			for _, c := range payload.Candidates {
				for _, p := range c.Content.Parts {
					total += len(p.Text)
				}
			}
			if total > 0 {
				return total
			}
			if payload.Delta != nil {
				return len(payload.Delta.Text) + len(payload.Delta.Thought)
			}
		}
	default: // OpenAI Chat Completions and native Responses
		var payload struct {
			Choices []struct {
				Delta struct {
					Content          string `json:"content"`
					ReasoningContent string `json:"reasoning_content"`
					Reasoning        string `json:"reasoning"`
					Thinking         string `json:"thinking"`
				} `json:"delta"`
			} `json:"choices"`
			Delta json.RawMessage `json:"delta"`
		}
		if err := json.Unmarshal([]byte(data), &payload); err == nil {
			if len(payload.Choices) > 0 {
				d := payload.Choices[0].Delta
				reasoning := d.ReasoningContent
				if reasoning == "" {
					reasoning = d.Reasoning
				}
				if reasoning == "" {
					reasoning = d.Thinking
				}
				return len(d.Content) + len(reasoning)
			}
			if len(payload.Delta) > 0 && payload.Delta[0] == '"' {
				var text string
				if json.Unmarshal(payload.Delta, &text) == nil {
					return len(text)
				}
			}
		}
	}
	return 0
}
