package providers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/upstream"
)

func TestOpenAIResponses_Translation_NonStream(t *testing.T) {
	// 1. 模拟上游只提供 /chat/completions
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}

		body, _ := io.ReadAll(r.Body)
		var req map[string]interface{}
		if err := json.Unmarshal(body, &req); err != nil {
			t.Errorf("failed to unmarshal request: %v", err)
		}

		// 验证参数翻译
		messages, ok := req["messages"].([]interface{})
		if !ok || len(messages) != 2 {
			t.Fatalf("expected messages length 2, got %v", req["messages"])
		}

		firstMsg, _ := messages[0].(map[string]interface{})
		if firstMsg["role"] != "system" || firstMsg["content"] != "You are a helpful assistant." {
			t.Errorf("expected system message, got %v", firstMsg)
		}

		secondMsg, _ := messages[1].(map[string]interface{})
		if secondMsg["role"] != "user" || secondMsg["content"] != "Hello unicorn!" {
			t.Errorf("expected user message, got %v", secondMsg)
		}

		// max_output_tokens 应映射为 max_completion_tokens
		if _, ok := req["max_output_tokens"]; ok {
			t.Error("max_output_tokens should be deleted")
		}
		maxComp, ok := req["max_completion_tokens"].(float64)
		if !ok || maxComp != 200 {
			t.Errorf("expected max_completion_tokens=200, got %v", req["max_completion_tokens"])
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{
			"id": "chatcmpl-response123",
			"object": "chat.completion",
			"created": 1741476542,
			"model": "gpt-5.4",
			"choices": [
				{
					"index": 0,
					"message": {
						"role": "assistant",
						"content": "This is a unicorn story."
					},
					"finish_reason": "stop"
				}
			],
			"usage": {
				"prompt_tokens": 15,
				"completion_tokens": 10,
				"total_tokens": 25
			}
		}`))
	}))
	defer server.Close()

	// 2. 该 Endpoint 不支持 responses 能力（只有 chat_completion 从而触发翻译降级）
	ep := &core.Endpoint{
		ID:           "ep-translation",
		Provider:     "openai",
		Model:        "gpt-5.4",
		RequestTypes: []core.RequestType{core.RequestTypeChatCompletion},
	}
	p := NewOpenAIProvider("test-openai", server.URL, "test-key", []string{"gpt-5.4"})

	reqBody := `{
		"model": "gpt-5.4",
		"instructions": "You are a helpful assistant.",
		"input": "Hello unicorn!",
		"max_output_tokens": 200
	}`

	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(reqBody))
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)

	gctx.RequestType = core.RequestTypeResponses
	gctx.RawBody = []byte(reqBody)
	gctx.Model = "gpt-5.4"
	gctx.SelectedEndpoint = ep

	invoker := &openaiResponsesInvoker{}
	err := invoker.Invoke(gctx, p)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	// 3. 验证返回数据结构是否为符合要求的 responses 格式
	var resp map[string]interface{}
	if err := json.Unmarshal(gctx.UpstreamBody, &resp); err != nil {
		t.Fatalf("failed to unmarshal responses result: %v", err)
	}

	if resp["id"] != "resp_response123" {
		t.Errorf("expected id=resp_response123, got %v", resp["id"])
	}
	if resp["object"] != "response" {
		t.Errorf("expected object=response, got %v", resp["object"])
	}
	if resp["status"] != "completed" {
		t.Errorf("expected status=completed, got %v", resp["status"])
	}

	outputList, ok := resp["output"].([]interface{})
	if !ok || len(outputList) != 1 {
		t.Fatalf("expected output list size 1, got %v", resp["output"])
	}

	firstOutput, _ := outputList[0].(map[string]interface{})
	if firstOutput["id"] != "msg_response123" {
		t.Errorf("expected output id=msg_response123, got %v", firstOutput["id"])
	}
	if firstOutput["type"] != "message" {
		t.Errorf("expected output type=message, got %v", firstOutput["type"])
	}

	contentList, _ := firstOutput["content"].([]interface{})
	if len(contentList) != 1 {
		t.Fatalf("expected output content size 1, got %v", firstOutput["content"])
	}
	contentItem, _ := contentList[0].(map[string]interface{})
	if contentItem["type"] != "output_text" || contentItem["text"] != "This is a unicorn story." {
		t.Errorf("unexpected content block: %v", contentItem)
	}

	usage, _ := resp["usage"].(map[string]interface{})
	if usage["input_tokens"].(float64) != 15 || usage["output_tokens"].(float64) != 10 {
		t.Errorf("unexpected usage metrics: %v", usage)
	}
}

func TestOpenAIResponses_Translation_Stream(t *testing.T) {
	// 1. 模拟上游流式返回
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.WriteHeader(http.StatusOK)

		chunks := []string{
			`data: {"id":"chatcmpl-stream123","object":"chat.completion.chunk","created":1741290958,"model":"gpt-5.4","choices":[{"index":0,"delta":{"role":"assistant","content":"Hi"},"finish_reason":null}], "usage":{"prompt_tokens":37,"completion_tokens":0}}`,
			`data: {"id":"chatcmpl-stream123","object":"chat.completion.chunk","created":1741290958,"model":"gpt-5.4","choices":[{"index":0,"delta":{"content":" there!"},"finish_reason":null}], "usage":{"prompt_tokens":37,"completion_tokens":2}}`,
			`data: {"id":"chatcmpl-stream123","object":"chat.completion.chunk","created":1741290958,"model":"gpt-5.4","choices":[{"index":0,"delta":{},"finish_reason":"stop"}], "usage":{"prompt_tokens":37,"completion_tokens":5}}`,
			`data: [DONE]`,
		}

		for _, chunk := range chunks {
			_, _ = w.Write([]byte(chunk + "\n\n"))
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
		}
	}))
	defer server.Close()

	// 2. 模拟不支持 responses 能力的端点
	ep := &core.Endpoint{
		ID:           "ep-translation-stream",
		Provider:     "openai",
		Model:        "gpt-5.4",
		RequestTypes: []core.RequestType{core.RequestTypeChatCompletion},
	}
	p := NewOpenAIProvider("test-openai", server.URL, "test-key", []string{"gpt-5.4"})

	reqBody := `{
		"model": "gpt-5.4",
		"instructions": "You are a helpful assistant.",
		"input": "Hello!",
		"stream": true
	}`

	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(reqBody))
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)

	gctx.RequestType = core.RequestTypeResponses
	gctx.RawBody = []byte(reqBody)
	gctx.Model = "gpt-5.4"
	gctx.IsStream = true
	gctx.SelectedEndpoint = ep

	invoker := &openaiResponsesInvoker{}
	err := invoker.Invoke(gctx, p)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	respBody := w.Body.String()

	// 3. 验证 8 大核心事件序列
	expectedEvents := []string{
		`event: response.created`,
		`"type":"response.created"`,
		`"id":"resp_stream123"`,
		`event: response.in_progress`,
		`event: response.output_item.added`,
		`"id":"msg_stream123"`,
		`event: response.content_part.added`,
		`event: response.output_text.delta`,
		`"delta":"Hi"`,
		`"delta":" there!"`,
		`event: response.output_text.done`,
		`"text":"Hi there!"`,
		`event: response.content_part.done`,
		`event: response.output_item.done`,
		`event: response.done`,
		`"type":"response.done"`,
		`event: response.completed`,
		`"type":"response.completed"`,
		`"input_tokens":37`,
		`"output_tokens":5`,
		`data: [DONE]`,
	}

	for _, expected := range expectedEvents {
		if !strings.Contains(respBody, expected) {
			t.Errorf("expected response stream to contain %q, but got:\n%s", expected, respBody)
		}
	}

	// 验证计费信息是否被正确更新
	if gctx.InputTokens != 37 {
		t.Errorf("expected PromptTokens=37, got %d", gctx.InputTokens)
	}
	if gctx.OutputTokens != 5 {
		t.Errorf("expected CompletionTokens=5, got %d", gctx.OutputTokens)
	}
	if gctx.TransmittedChars != 9 {
		t.Errorf("expected TransmittedChars=9, got %d", gctx.TransmittedChars)
	}
}

func TestOpenAIResponses_Translation_WithNamespaceAndFiltering(t *testing.T) {
	// 1. 模拟上游只提供 /chat/completions
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}

		body, _ := io.ReadAll(r.Body)
		var req map[string]interface{}
		if err := json.Unmarshal(body, &req); err != nil {
			t.Errorf("failed to unmarshal request: %v", err)
		}

		// 验证 messages 是否被正确映射且保留元数据
		messages, ok := req["messages"].([]interface{})
		if !ok || len(messages) != 3 {
			t.Fatalf("expected messages length 3, got %v", req["messages"])
		}
		msg2, _ := messages[1].(map[string]interface{})
		if msg2["role"] != "assistant" {
			t.Errorf("expected msg2 role assistant, got %v", msg2["role"])
		}
		if msg2["tool_calls"] == nil {
			t.Error("expected msg2 to contain tool_calls")
		}
		msg3, _ := messages[2].(map[string]interface{})
		if msg3["role"] != "tool" {
			t.Errorf("expected msg3 role tool, got %v", msg3["role"])
		}
		if msg3["name"] != "js" {
			t.Errorf("expected msg3 name js, got %v", msg3["name"])
		}
		if msg3["tool_call_id"] != "call_1" {
			t.Errorf("expected msg3 tool_call_id call_1, got %v", msg3["tool_call_id"])
		}

		// 验证 tools 是否被正确处理
		tools, ok := req["tools"].([]interface{})
		if !ok || len(tools) != 3 {
			t.Fatalf("expected tools length 3, got %v", req["tools"])
		}

		// 收集解析后的工具名称，验证 namespace 工具会清洗为 pattern-safe 限定名
		// (点号 -> 下划线)，以兼容严格上游 (DeepSeek/Qwen) 的 ^[a-zA-Z0-9_-]+$ 校验。
		toolNames := make(map[string]bool)
		for _, tVal := range tools {
			toolMap, ok := tVal.(map[string]interface{})
			if !ok {
				t.Fatalf("expected tool to be a map")
			}
			if toolMap["type"] != "function" {
				t.Errorf("expected tool type=function, got %v", toolMap["type"])
			}
			fnMap, ok := toolMap["function"].(map[string]interface{})
			if !ok {
				t.Fatalf("expected nested function field")
			}
			toolNames[fnMap["name"].(string)] = true
		}

		if !toolNames["mcp__node_repl_js"] {
			t.Error("expected tool 'mcp__node_repl_js' (sanitized from mcp__node_repl.js) to be present")
		}
		if !toolNames["apply_patch"] {
			t.Error("expected tool 'apply_patch' to be present")
		}
		if !toolNames["view_image"] {
			t.Error("expected tool 'view_image' to be present")
		}
		if toolNames["tool_search"] {
			t.Error("tool_search should have been filtered out")
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{
			"id": "chatcmpl-responseToolsNew",
			"object": "chat.completion",
			"created": 1741476542,
			"model": "gpt-5.4",
			"choices": [
				{
					"index": 0,
					"message": {
						"role": "assistant",
						"content": "Executed successfully with complex tools."
					},
					"finish_reason": "stop"
				}
			],
			"usage": {
				"prompt_tokens": 60,
				"completion_tokens": 15,
				"total_tokens": 75
			}
		}`))
	}))
	defer server.Close()

	ep := &core.Endpoint{
		ID:           "ep-translation-tools-complex",
		Provider:     "openai",
		Model:        "gpt-5.4",
		RequestTypes: []core.RequestType{core.RequestTypeChatCompletion},
	}
	p := NewOpenAIProvider("test-openai-tools-complex", server.URL, "test-key", []string{"gpt-5.4"})

	// 使用包含 namespace, tool_search, custom type(apply_patch) 和平铺 function 的复杂请求体
	reqBody := `{
		"model": "gpt-5.4",
		"input": [
			{
				"role": "user",
				"content": "Run some complex tasks"
			},
			{
				"role": "assistant",
				"content": "Running task...",
				"tool_calls": [
					{
						"id": "call_1",
						"type": "function",
						"function": {
							"name": "js",
							"arguments": "{\"code\":\"console.log(1)\"}"
						}
					}
				]
			},
			{
				"role": "tool",
				"name": "js",
				"tool_call_id": "call_1",
				"content": "1"
			}
		],
		"tools": [
			{
				"name": "mcp__node_repl",
				"type": "namespace",
				"tools": [
					{
						"type": "function",
						"name": "js",
						"description": "Run JavaScript in persistent Node kernel",
						"strict": false,
						"parameters": {
							"type": "object"
						}
					}
				]
			},
			{
				"type": "tool_search",
				"query": "find some tool"
			},
			{
				"name": "apply_patch",
				"type": "custom",
				"description": "Apply code patch",
				"parameters": {
					"type": "object"
				}
			},
			{
				"type": "function",
				"name": "view_image",
				"description": "View an image",
				"strict": false,
				"parameters": {
					"type": "object"
				}
			}
		]
	}`

	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(reqBody))
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)

	gctx.RequestType = core.RequestTypeResponses
	gctx.RawBody = []byte(reqBody)
	gctx.Model = "gpt-5.4"
	gctx.SelectedEndpoint = ep

	invoker := &openaiResponsesInvoker{}
	err := invoker.Invoke(gctx, p)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	var resp map[string]interface{}
	if err := json.Unmarshal(gctx.UpstreamBody, &resp); err != nil {
		t.Fatalf("failed to unmarshal responses result: %v", err)
	}

	if resp["id"] != "resp_responseToolsNew" {
		t.Errorf("expected id=resp_responseToolsNew, got %v", resp["id"])
	}
}

func TestOpenAIResponses_Native_StripsToolSearchDescription(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/responses" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		var req map[string]interface{}
		if err := json.Unmarshal(body, &req); err != nil {
			t.Fatalf("failed to unmarshal request: %v", err)
		}
		tools, ok := req["tools"].([]interface{})
		if !ok || len(tools) != 2 {
			t.Fatalf("expected tools length 2, got %v", req["tools"])
		}
		var toolSearch map[string]interface{}
		for _, item := range tools {
			tool, ok := item.(map[string]interface{})
			if !ok {
				t.Fatalf("expected tool to be a map")
			}
			if tool["type"] == "tool_search" {
				toolSearch = tool
			}
		}
		if toolSearch == nil {
			t.Fatal("expected tool_search to be forwarded alongside namespace")
		}
		if _, exists := toolSearch["description"]; exists {
			t.Errorf("tool_search.description must be stripped, got %v", toolSearch)
		}
		if toolSearch["execution"] != "server" {
			t.Errorf("expected execution=server to be preserved, got %v", toolSearch["execution"])
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"resp_toolSearch","object":"response","output":[]}`))
	}))
	defer server.Close()

	ep := &core.Endpoint{
		ID:           "ep-native-tool-search",
		Provider:     "openai",
		Model:        "gpt-6",
		RequestTypes: []core.RequestType{core.RequestTypeResponses},
	}
	p := NewOpenAIProvider("test-openai-tool-search", server.URL, "test-key", []string{"gpt-6"})
	reqBody := `{
			"model": "gpt-6",
			"input": "hi",
			"tools": [
				{
					"type": "namespace",
					"name": "codex",
					"tools": [{"type": "function", "name": "shell", "parameters": {"type": "object"}}]
				},
				{
					"type": "tool_search",
					"description": "Search deferred tools",
					"execution": "server"
				}
			]
		}`
	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(reqBody))
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)
	gctx.RequestType = core.RequestTypeResponses
	gctx.RawBody = []byte(reqBody)
	gctx.Model = "gpt-6"
	gctx.SelectedEndpoint = ep

	if err := (&openaiResponsesInvoker{}).Invoke(gctx, p); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
}

func TestOpenAIResponses_Native_WithNamespaceAndFiltering(t *testing.T) {
	// 1. 模拟原生支持 /responses 的上游
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/responses" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}

		body, _ := io.ReadAll(r.Body)
		var req map[string]interface{}
		if err := json.Unmarshal(body, &req); err != nil {
			t.Errorf("failed to unmarshal request: %v", err)
		}

		// 验证 input 是否被规范清洗标准化为标准的 OpenAI 协议格式
		inputList, ok := req["input"].([]interface{})
		if !ok || len(inputList) != 2 {
			t.Fatalf("expected input list size 2, got %v", req["input"])
		}
		item0, ok := inputList[0].(map[string]interface{})
		if !ok {
			t.Fatalf("expected item0 to be map")
		}
		if item0["role"] != "developer" {
			t.Errorf("expected role=developer, got %v", item0["role"])
		}
		content0, ok := item0["content"].([]interface{})
		if !ok || len(content0) != 1 {
			t.Fatalf("expected content0 list size 1, got %v", item0["content"])
		}
		c0, ok := content0[0].(map[string]interface{})
		if !ok {
			t.Fatalf("expected content block to be map")
		}
		if c0["type"] != "input_text" {
			t.Errorf("expected content type to be input_text, got %v", c0["type"])
		}

		// 验证 tools 是否被正确清洗并转发
		tools, ok := req["tools"].([]interface{})
		if !ok || len(tools) != 5 {
			t.Fatalf("expected tools length 5, got %v", req["tools"])
		}

		toolTypes := make(map[string]string)
		toolNames := make(map[string]bool)

		hasNamespace := false
		hasWebSearch := false
		for _, tVal := range tools {
			toolMap, ok := tVal.(map[string]interface{})
			if !ok {
				t.Fatalf("expected tool to be a map")
			}
			tType, _ := toolMap["type"].(string)
			if tType == "web_search" {
				hasWebSearch = true
				// 标准字段应保留
				if toolMap["search_context_size"] != "high" {
					t.Errorf("expected web_search to keep standard field search_context_size, got: %v", toolMap)
				}
				// 纯透传下所有字段原样保留
				if toolMap["external_web_access"] != false {
					t.Errorf("expected web_search field external_web_access to be preserved, got: %v", toolMap)
				}
			} else if tType == "namespace" {
				hasNamespace = true
				if toolMap["name"] != "mcp__node_repl" {
					t.Errorf("expected namespace name mcp__node_repl, got %v", toolMap["name"])
				}
				subTools, ok := toolMap["tools"].([]interface{})
				if !ok || len(subTools) != 1 {
					t.Fatalf("expected 1 subtool inside namespace, got %v", toolMap["tools"])
				}
				sub0 := subTools[0].(map[string]interface{})
				if sub0["name"] != "js" {
					t.Errorf("expected subtool js, got %v", sub0["name"])
				}
			} else {
				name, _ := toolMap["name"].(string)
				toolNames[name] = true
				toolTypes[name] = tType
			}
		}

		if !hasNamespace {
			t.Error("expected namespace tool to be preserved")
		}
		if !toolNames["apply_patch"] {
			t.Error("expected tool 'apply_patch' to be present")
		}
		if !toolNames["view_image"] {
			t.Error("expected tool 'view_image' to be present")
		}
		if !toolNames["mcp__node_repl"] {
			t.Error("expected tool 'mcp__node_repl' to be present")
		}
		if !hasWebSearch {
			t.Error("expected tool 'web_search' to be present")
		}
		if toolTypes["mcp__node_repl"] != "mcp" {
			t.Error("expected 'mcp__node_repl' tool type to be mcp")
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{
			"id": "resp_nativeToolsOk",
			"object": "response",
			"created": 1741476542,
			"model": "gpt-5.4",
			"output": [
				{
					"id": "msg_ok",
					"object": "response.output",
					"type": "message",
					"status": "completed",
					"role": "assistant",
					"content": [
						{
							"type": "text",
							"text": "Native execution with cleaned tools."
						}
					]
				}
			]
		}`))
	}))
	defer server.Close()

	ep := &core.Endpoint{
		ID:           "ep-native-tools-complex",
		Provider:     "openai",
		Model:        "gpt-5.4",
		RequestTypes: []core.RequestType{core.RequestTypeResponses},
	}
	p := NewOpenAIProvider("test-openai-native-complex", server.URL, "test-key", []string{"gpt-5.4"})

	reqBody := `{
		"model": "gpt-5.4",
		"input": [
			{
				"role": "developer",
				"content": [
					{
						"type": "input_text",
						"text": "System prompt"
					}
				],
				"type": "input_text"
			},
			{
				"role": "user",
				"content": "Run some complex tasks natively"
			}
		],
		"tools": [
			{
				"name": "mcp__node_repl",
				"type": "namespace",
				"tools": [
					{
						"type": "function",
						"name": "js",
						"description": "Run JavaScript in persistent Node kernel",
						"strict": false,
						"parameters": {
							"type": "object"
						}
					}
				]
			},
			{
				"type": "mcp",
				"name": "mcp__node_repl",
				"mcp": {
					"server": "node_repl"
				}
			},
			{
				"name": "apply_patch",
				"type": "custom",
				"description": "Apply code patch",
				"parameters": {
					"type": "object"
				}
			},
			{
				"type": "function",
				"name": "view_image",
				"function": {
					"description": "View an image",
					"strict": false,
					"parameters": {
						"type": "object"
					}
				}
			},
			{
				"type": "web_search",
				"search_context_size": "high",
				"external_web_access": false
			}
		]
	}`

	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(reqBody))
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)

	gctx.RequestType = core.RequestTypeResponses
	gctx.RawBody = []byte(reqBody)
	gctx.Model = "gpt-5.4"
	gctx.SelectedEndpoint = ep

	invoker := &openaiResponsesInvoker{}
	err := invoker.Invoke(gctx, p)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	var resp map[string]interface{}
	if err := json.Unmarshal(gctx.UpstreamBody, &resp); err != nil {
		t.Fatalf("failed to unmarshal responses result: %v", err)
	}

	if resp["id"] != "resp_nativeToolsOk" {
		t.Errorf("expected id=resp_nativeToolsOk, got %v", resp["id"])
	}
}

func TestOpenAIResponses_Translation_ToolCalls_NonStream(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{
			"id": "chatcmpl-toolCallNonStream",
			"object": "chat.completion",
			"created": 1741476542,
			"model": "gpt-5.4",
			"choices": [
				{
					"index": 0,
					"message": {
						"role": "assistant",
						"content": null,
						"tool_calls": [
							{
								"id": "call_abc123",
								"type": "function",
								"function": {
									"name": "js",
									"arguments": "{\"code\":\"console.log(1)\"}"
								}
							}
						]
					},
					"finish_reason": "tool_calls"
				}
			],
			"usage": {
				"prompt_tokens": 10,
				"completion_tokens": 20,
				"total_tokens": 30
			}
		}`))
	}))
	defer server.Close()

	ep := &core.Endpoint{
		ID:           "ep-translation-toolcalls",
		Provider:     "openai",
		Model:        "gpt-5.4",
		RequestTypes: []core.RequestType{core.RequestTypeChatCompletion},
	}
	p := NewOpenAIProvider("test-openai-toolcalls", server.URL, "test-key", []string{"gpt-5.4"})

	reqBody := `{"model": "gpt-5.4", "input": "Run JS"}`
	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(reqBody))
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)

	gctx.RequestType = core.RequestTypeResponses
	gctx.RawBody = []byte(reqBody)
	gctx.Model = "gpt-5.4"
	gctx.SelectedEndpoint = ep

	invoker := &openaiResponsesInvoker{}
	err := invoker.Invoke(gctx, p)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	var resp map[string]interface{}
	if err := json.Unmarshal(gctx.UpstreamBody, &resp); err != nil {
		t.Fatalf("failed to unmarshal responses result: %v", err)
	}

	outputList, ok := resp["output"].([]interface{})
	if !ok || len(outputList) != 1 {
		t.Fatalf("expected output size 1, got %v", resp["output"])
	}

	item, _ := outputList[0].(map[string]interface{})
	if item["type"] != "function_call" || item["id"] != "fc_abc123" || item["call_id"] != "call_abc123" || item["name"] != "js" {
		t.Errorf("unexpected output item structure: %v", item)
	}
	if item["arguments"] != "{\"code\":\"console.log(1)\"}" {
		t.Errorf("unexpected arguments: %v", item["arguments"])
	}
}

func TestOpenAIResponses_Translation_WithComplexInput(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var oaiReq struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&oaiReq); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		// 验证收到的 messages
		if len(oaiReq.Messages) != 3 {
			http.Error(w, fmt.Sprintf("expected 3 messages, got %d", len(oaiReq.Messages)), http.StatusBadRequest)
			return
		}
		if oaiReq.Messages[0].Role != "system" || oaiReq.Messages[0].Content != "System prompt" {
			http.Error(w, "invalid msg 0", http.StatusBadRequest)
			return
		}
		if oaiReq.Messages[1].Role != "system" || oaiReq.Messages[1].Content != "Developer prompt" {
			http.Error(w, "invalid msg 1", http.StatusBadRequest)
			return
		}
		if oaiReq.Messages[2].Role != "user" || oaiReq.Messages[2].Content != "User question" {
			http.Error(w, "invalid msg 2", http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{
			"id": "chatcmpl-complexTest",
			"object": "chat.completion",
			"created": 1677649400,
			"model": "gpt-5.4",
			"choices": [
				{
					"index": 0,
					"message": {
						"role": "assistant",
						"content": "Replied"
					},
					"finish_reason": "stop"
				}
			],
			"usage": {
				"prompt_tokens": 10,
				"completion_tokens": 5,
				"total_tokens": 15
			}
		}`))
	}))
	defer server.Close()

	ep := &core.Endpoint{
		ID:           "ep-complex-input",
		Provider:     "openai",
		Model:        "gpt-5.4",
		RequestTypes: []core.RequestType{core.RequestTypeChatCompletion},
	}
	p := NewOpenAIProvider("test-complex-input", server.URL, "test-key", []string{"gpt-5.4"})

	reqBody := `{
		"model": "gpt-5.4",
		"instructions": "System prompt",
		"input": [
			{
				"role": "developer",
				"content": [
					{
						"type": "input_text",
						"text": "Developer prompt"
					}
				]
			},
			{
				"role": "user",
				"content": [
					{
						"type": "input_text",
						"text": "User question"
					}
				]
			}
		]
	}`

	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(reqBody))
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)

	gctx.RequestType = core.RequestTypeResponses
	gctx.RawBody = []byte(reqBody)
	gctx.Model = "gpt-5.4"
	gctx.IsStream = false
	gctx.SelectedEndpoint = ep

	invoker := &openaiResponsesInvoker{}
	err := invoker.Invoke(gctx, p)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if w.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d. Body: %s", w.Code, w.Body.String())
	}
}

func TestOpenAIResponses_Translation_ToolCalls_Stream_ClientCancelAfterFinish(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest("POST", "/v1/responses", nil).WithContext(ctx)
	cancel()

	stream := strings.Join([]string{
		`data: {"id":"gen-client-cancel","object":"chat.completion.chunk","model":"gpt-5.6-sol","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_abc123","type":"function","function":{"name":"exec_command","arguments":""}}]},"finish_reason":null}]}`,
		`data: {"id":"gen-client-cancel","object":"chat.completion.chunk","model":"gpt-5.6-sol","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"cmd\":\"ls\"}"}}]},"finish_reason":null}]}`,
		`data: {"id":"gen-client-cancel","object":"chat.completion.chunk","model":"gpt-5.6-sol","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`,
	}, "\n\n") + "\n\n"

	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)
	gctx.RequestType = core.RequestTypeResponses
	gctx.Model = "gpt-5.6-sol"
	gctx.IsStream = true

	resp := &http.Response{Body: &readOnceErrorCloser{data: []byte(stream), err: context.Canceled}}
	err := relayResponsesStream(gctx, upstream.NewResponse(resp, nil, nil), nil)
	if !errors.Is(err, core.ErrClientDisconnected) {
		t.Fatalf("expected client disconnect before response.completed is delivered, got %v", err)
	}
	if gctx.Delivery.Completed {
		t.Fatal("Delivery.Completed must remain false when client cancels before response.completed")
	}
	if strings.Contains(w.Body.String(), `event: response.completed`) {
		t.Fatalf("incomplete stream must not emit response.completed:\n%s", w.Body.String())
	}
}

func TestOpenAIResponses_Translation_ToolCalls_Stream_ClientCancelBeforeFinishIsClassified(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest("POST", "/v1/responses", nil).WithContext(ctx)
	cancel()

	stream := `data: {"id":"gen-client-cancel","object":"chat.completion.chunk","model":"gpt-5.6-sol","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_abc123","type":"function","function":{"name":"apply_patch","arguments":"{\"patch\":"}}]},"finish_reason":null}]}` + "\n\n"
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)
	gctx.RequestType = core.RequestTypeResponses
	gctx.Model = "gpt-5.6-sol"
	gctx.IsStream = true

	resp := &http.Response{Body: &readOnceErrorCloser{data: []byte(stream), err: context.Canceled}}
	err := relayResponsesStream(gctx, upstream.NewResponse(resp, nil, nil), nil)
	if !errors.Is(err, core.ErrClientDisconnected) {
		t.Fatalf("expected client disconnect classification, got %v", err)
	}
	if !strings.Contains(w.Body.String(), `event: response.output_item.added`) || gctx.Delivery.ResponseID != "resp_gen-client-cancel" {
		t.Fatalf("cancel fixture must actually translate before cancellation: %s / %+v", w.Body.String(), gctx.Delivery)
	}
	if gctx.Delivery.Completed {
		t.Fatalf("cancel before finish marked completion: %+v", gctx.Delivery)
	}
	if strings.Contains(w.Body.String(), `event: response.completed`) {
		t.Fatalf("incomplete stream must not be finalized as completed:\n%s", w.Body.String())
	}
}

func TestOpenAIResponses_Translation_ToolCalls_Stream_UpstreamErrorAfterFinishStillFatal(t *testing.T) {
	req := httptest.NewRequest("POST", "/v1/responses", nil)
	stream := `data: {"id":"gen-upstream-error","object":"chat.completion.chunk","model":"gpt-5.6-sol","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}` + "\n\n"
	upstreamErr := errors.New("upstream socket reset")
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)
	gctx.RequestType = core.RequestTypeResponses
	gctx.Model = "gpt-5.6-sol"
	gctx.IsStream = true

	resp := &http.Response{Body: &readOnceErrorCloser{data: []byte(stream), err: upstreamErr}}
	err := relayResponsesStream(gctx, upstream.NewResponse(resp, nil, nil), nil)
	if !errors.Is(err, upstreamErr) {
		t.Fatalf("expected genuine upstream read error to remain fatal, got %v", err)
	}
	if !strings.Contains(w.Body.String(), "event: response.created") || gctx.Delivery.ResponseID != "resp_gen-upstream-error" {
		t.Fatalf("finish fixture must be parsed before read error: %s / %+v", w.Body.String(), gctx.Delivery)
	}
	if strings.Contains(w.Body.String(), "event: response.completed") || gctx.Delivery.Completed {
		t.Fatalf("generic read error must not finalize: %s / %+v", w.Body.String(), gctx.Delivery)
	}
}

func TestHandleResponsesStream_BatchPrescanBeforeHeaders(t *testing.T) {
	text := `data: {"id":"chatcmpl-batch","choices":[{"delta":{"content":"Hi"}}]}`
	finish := `data: {"choices":[{"delta":{},"finish_reason":"stop"}]}`
	failure := `data: {"error":{"message":"outer","type":"system_error","cause":"{\"error\":{\"message\":\"inner\"}}"}}`
	for _, tc := range []struct {
		name   string
		frames []string
		fatal  bool
	}{
		{"text-error-finish", []string{text, failure, finish}, true},
		{"text-finish-error", []string{text, finish, failure}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			gctx := core.AcquireContext(w, httptest.NewRequest("POST", "/v1/responses", nil))
			defer core.ReleaseContext(gctx)
			ttftStopped := 0
			gctx.RegisterTTFTimer(func() { ttftStopped++ })
			body := &readOnceErrorCloser{data: []byte(strings.Join(tc.frames, "\n\n") + "\n\n"), err: io.EOF}
			err := relayResponsesStream(gctx, upstream.NewResponse(&http.Response{Body: body}, nil, nil), nil)
			if tc.fatal {
				if err == nil || !strings.Contains(err.Error(), "outer (cause: inner)") {
					t.Fatalf("fatal error = %v", err)
				}
				if w.Body.Len() != 0 || w.Header().Get("Content-Type") != "" || ttftStopped != 0 || gctx.TTFT != 0 {
					t.Fatalf("fatal batch committed before rejecting: body=%q content-type=%q ttftStopped=%d ttft=%v", w.Body.String(), w.Header().Get("Content-Type"), ttftStopped, gctx.TTFT)
				}
				if gctx.Delivery.Committed || gctx.Delivery.Completed || len(gctx.Tags) != 0 {
					t.Fatalf("fatal batch mutated delivery/tags: delivery=%+v tags=%v", gctx.Delivery, gctx.Tags)
				}
			} else {
				if err != nil || !w.Flushed || ttftStopped != 1 || w.Header().Get("Content-Type") != "text/event-stream" || !gctx.Delivery.Completed {
					t.Fatalf("finish-before-error = %v / %s / %+v", err, w.Body.String(), gctx.Delivery)
				}
				if strings.Contains(w.Body.String(), "outer") {
					t.Fatal("ignored error leaked downstream")
				}
			}
		})
	}
}

func TestHandleResponsesStream_RawErrorEmptyAndDoneOnly(t *testing.T) {
	for _, tc := range []struct {
		name, body, err string
		headers         bool
	}{
		{"raw-json", `{"error":{"message":"raw fail"}}`, "upstream returned JSON error: raw fail", false},
		{"raw-malformed", `{"error":`, "upstream stream returned JSON error body", false},
		{"empty", "", "upstream stream closed before sending any data", false},
		{"done-only", "data: [DONE]\n\n", "upstream stream closed before sending any data", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			gctx := core.AcquireContext(w, httptest.NewRequest("POST", "/v1/responses", nil))
			defer core.ReleaseContext(gctx)
			err := relayResponsesStream(gctx, upstream.NewResponse(&http.Response{Body: io.NopCloser(strings.NewReader(tc.body))}, nil, nil), nil)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("error = %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if (w.Header().Get("Content-Type") == "text/event-stream") != tc.headers || w.Body.Len() != 0 || gctx.Delivery.Completed {
				t.Fatalf("empty/done-only/raw behavior = %s / %v / %+v", w.Body.String(), w.Header(), gctx.Delivery)
			}
		})
	}
}

func TestHandleResponsesStream_FragmentationAndCallerLatestUsage(t *testing.T) {
	frame := `data: {"id":"chatcmpl-fragment","model":"upstream","choices":[{"delta":{"content":"你好"},"finish_reason":"stop"}],"usage":{"prompt_tokens":7,"completion_tokens":3,"prompt_tokens_details":{"cached_tokens":2}}}` + "\r\n\r\n"
	for _, tc := range []struct {
		name, middle string
		output       int
	}{
		{"done-only", "", 5},
		{"no-usage-tail", "data: {\"choices\":[]}\n\n", 5},
		{"output-only-tail", "data: {\"choices\":[],\"usage\":{\"completion_tokens\":6}}\n\n", 6},
		{"zero-usage-tail", "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":0,\"completion_tokens\":0}}\n\n", 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &chatResponsesFragments{parts: []string{frame[:12], frame[12 : len(frame)-3], frame[len(frame)-3:], tc.middle + "data: [DONE]\n\n"}}
			w := &chatResponsesUsageWriter{ResponseRecorder: httptest.NewRecorder()}
			gctx := core.AcquireContext(w, httptest.NewRequest("POST", "/v1/responses", nil))
			defer core.ReleaseContext(gctx)
			w.gctx = gctx
			gctx.Model = "fallback"
			gctx.CacheCreationTokens = 4
			ttftStopped := 0
			gctx.RegisterTTFTimer(func() { ttftStopped++ })
			if err := relayResponsesStream(gctx, upstream.NewResponse(&http.Response{Body: body}, nil, nil), nil); err != nil {
				t.Fatal(err)
			}
			if !body.closed || !w.Flushed || ttftStopped != 1 || gctx.TTFT <= 0 {
				t.Fatalf("close/flush/TTFT = %v / %v / %d / %v", body.closed, w.Flushed, ttftStopped, gctx.TTFT)
			}
			if gctx.InputTokens != 11 || gctx.OutputTokens != tc.output || gctx.CachedTokens != 2 || gctx.CacheCreationTokens != 4 || gctx.TransmittedChars != 6 {
				t.Fatalf("latest usage/bytes = %+v", gctx)
			}
			if gctx.Delivery.ResponseID != "resp_fragment" || gctx.Delivery.ResponseModel != "upstream" || !gctx.Delivery.Completed {
				t.Fatalf("delivery = %+v", gctx.Delivery)
			}
			assertChatResponsesTerminalUsage(t, w.Body.String(), 11, tc.output)
			if strings.Count(w.Body.String(), "data: [DONE]\n\n") != 1 {
				t.Fatal("DONE must follow both terminal events exactly once")
			}
		})
	}
}

func assertChatResponsesTerminalUsage(t *testing.T, body string, input, output int) {
	t.Helper()
	counts := make(map[string]int)
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "data: {") {
			continue
		}
		var event struct {
			Type     string `json:"type"`
			Response struct {
				Usage struct {
					Input  int `json:"input_tokens"`
					Output int `json:"output_tokens"`
					Total  int `json:"total_tokens"`
				} `json:"usage"`
			} `json:"response"`
		}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &event); err != nil {
			t.Fatal(err)
		}
		if event.Type == "response.done" || event.Type == "response.completed" {
			counts[event.Type]++
			if event.Response.Usage.Input != input || event.Response.Usage.Output != output || event.Response.Usage.Total != input+output {
				t.Fatalf("%s actual usage = %+v", event.Type, event.Response.Usage)
			}
		}
	}
	if counts["response.done"] != 1 || counts["response.completed"] != 1 {
		t.Fatalf("terminal event counts = %v", counts)
	}
}

type chatResponsesFragments struct {
	parts  []string
	closed bool
}

func (r *chatResponsesFragments) Read(p []byte) (int, error) {
	if len(r.parts) == 0 {
		return 0, io.EOF
	}
	part := r.parts[0]
	r.parts = r.parts[1:]
	return copy(p, part), nil
}
func (r *chatResponsesFragments) Close() error { r.closed = true; return nil }

type chatResponsesUsageWriter struct {
	*httptest.ResponseRecorder
	gctx *core.GatewayContext
}

func (w *chatResponsesUsageWriter) Write(data []byte) (int, error) {
	n, err := w.ResponseRecorder.Write(data)
	if err == nil && strings.HasPrefix(string(data), "event: response.output_text.delta\n") {
		w.gctx.InputTokens = 11
		w.gctx.OutputTokens = 5
	}
	return n, err
}

func TestHandleResponsesStream_WriteFailureCountsOnlySentDeltas(t *testing.T) {
	writeErr := errors.New("client write failed")
	for _, tc := range []struct {
		fail string
		want int
	}{
		{"response.reasoning_summary_text.delta", 0},
		{"response.output_text.delta", 6},
		{"response.completed", 9},
	} {
		t.Run(tc.fail, func(t *testing.T) {
			w := &chatResponsesFailWriter{ResponseRecorder: httptest.NewRecorder(), failEvent: tc.fail, err: writeErr}
			gctx := core.AcquireContext(w, httptest.NewRequest("POST", "/v1/responses", nil))
			defer core.ReleaseContext(gctx)
			gctx.Model = "test"
			frame := `data: {"id":"chatcmpl-write","choices":[{"delta":{"reasoning_content":"思考","content":"答"},"finish_reason":"stop"}]}` + "\n\n"
			err := relayResponsesStream(gctx, upstream.NewResponse(&http.Response{Body: io.NopCloser(strings.NewReader(frame))}, nil, nil), nil)
			if !errors.Is(err, core.ErrClientDisconnected) || !errors.Is(err, writeErr) {
				t.Fatalf("write error = %v", err)
			}
			if gctx.TransmittedChars != tc.want {
				t.Fatalf("transmitted bytes = %d, want %d", gctx.TransmittedChars, tc.want)
			}
			if gctx.Delivery.Completed || strings.Contains(w.Body.String(), "data: [DONE]") {
				t.Fatalf("failed terminal write must not mark completion: %+v / %s", gctx.Delivery, w.Body.String())
			}
		})
	}
}

type chatResponsesFailWriter struct {
	*httptest.ResponseRecorder
	failEvent string
	err       error
}

func (w *chatResponsesFailWriter) Write(data []byte) (int, error) {
	if strings.HasPrefix(string(data), "event: "+w.failEvent+"\n") {
		return 0, w.err
	}
	return w.ResponseRecorder.Write(data)
}

type readOnceErrorCloser struct {
	data []byte
	err  error
	done bool
}

func (r *readOnceErrorCloser) Read(p []byte) (int, error) {
	if r.done {
		return 0, r.err
	}
	r.done = true
	return copy(p, r.data), r.err
}

func (r *readOnceErrorCloser) Close() error { return nil }

// TestOpenAIResponses_Translation_ToolCalls_Stream_TrailingErrorSwallowed reproduces
// the JoyCode gen- pool failure: aggregated backends emit tool_calls deltas, then
// finish_reason, then an empty assistant delta followed by a spurious SSE error
// event without [DONE]. The turn is already complete, so the gateway must swallow
// the trailing error and finalize the Responses stream normally.
func TestOpenAIResponses_Translation_ToolCalls_Stream_TrailingErrorSwallowed(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)

		chunks := []string{
			`data: {"id":"gen-1787412458-hhxKEVwY","object":"chat.completion.chunk","created":1741290958,"model":"kimi-k3","provider":"Modal","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_abc123","type":"function","function":{"name":"exec_command","arguments":""}}]},"finish_reason":null}]}`,
			`data: {"id":"gen-1787412458-hhxKEVwY","object":"chat.completion.chunk","created":1741290958,"model":"kimi-k3","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"cmd\":\"ls\"}"}}]},"finish_reason":null}]}`,
			`data: {"id":"gen-1787412458-hhxKEVwY","object":"chat.completion.chunk","created":1741290958,"model":"kimi-k3","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`,
			`data: {"id":"gen-1787412458-hhxKEVwY","object":"chat.completion.chunk","created":1741290958,"model":"kimi-k3","choices":[{"index":0,"delta":{"role":"assistant","content":""}}]}`,
			`data: {"error":{"message":"模型服务返回异常信息，无法处理","type":"system_error"}}`,
		}

		for _, chunk := range chunks {
			_, _ = w.Write([]byte(chunk + "\n\n"))
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
		}
	}))
	defer server.Close()

	ep := &core.Endpoint{
		ID:           "ep-gen-trailing-error",
		Provider:     "openai",
		Model:        "kimi-k3",
		RequestTypes: []core.RequestType{core.RequestTypeChatCompletion},
	}
	p := NewOpenAIProvider("test-openai-gen-trailing-error", server.URL, "test-key", []string{"kimi-k3"})

	reqBody := `{"model": "kimi-k3", "input": "List files", "stream": true}`
	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(reqBody))
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)

	gctx.RequestType = core.RequestTypeResponses
	gctx.RawBody = []byte(reqBody)
	gctx.Model = "kimi-k3"
	gctx.IsStream = true
	gctx.SelectedEndpoint = ep

	invoker := &openaiResponsesInvoker{}
	err := invoker.Invoke(gctx, p)
	if err != nil {
		t.Fatalf("expected trailing error after finish_reason to be swallowed, got %v", err)
	}

	respBody := w.Body.String()

	expectedEvents := []string{
		`event: response.created`,
		`event: response.output_item.added`,
		`"type":"function_call"`,
		`"name":"exec_command"`,
		`event: response.function_call.arguments.done`,
		`"arguments":"{\"cmd\":\"ls\"}"`,
		`event: response.output_item.done`,
		`"status":"completed"`,
		`event: response.done`,
		`event: response.completed`,
		`data: [DONE]`,
	}
	for _, expected := range expectedEvents {
		if !strings.Contains(respBody, expected) {
			t.Errorf("expected response stream to contain %q, but got:\n%s", expected, respBody)
		}
	}

	if strings.Contains(respBody, `"status":"failed"`) || strings.Contains(respBody, "模型服务返回异常信息") {
		t.Errorf("swallowed upstream error must not leak into client stream:\n%s", respBody)
	}
}

// TestOpenAIResponses_Translation_ToolCalls_Stream_ErrorBeforeFinishStillFatal guards
// the regression direction: an SSE error event arriving BEFORE finish_reason means the
// turn is genuinely incomplete and must keep failing as before.
func TestOpenAIResponses_Translation_ToolCalls_Stream_ErrorBeforeFinishStillFatal(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)

		chunks := []string{
			`data: {"id":"gen-1787412499-abcd1234","object":"chat.completion.chunk","created":1741290958,"model":"kimi-k3","provider":"Phala","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_def456","type":"function","function":{"name":"exec_command","arguments":""}}]},"finish_reason":null}]}`,
			`data: {"error":{"message":"模型服务返回异常信息，无法处理","type":"system_error"}}`,
		}

		for _, chunk := range chunks {
			_, _ = w.Write([]byte(chunk + "\n\n"))
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
		}
	}))
	defer server.Close()

	ep := &core.Endpoint{
		ID:           "ep-gen-error-before-finish",
		Provider:     "openai",
		Model:        "kimi-k3",
		RequestTypes: []core.RequestType{core.RequestTypeChatCompletion},
	}
	p := NewOpenAIProvider("test-openai-gen-error-before-finish", server.URL, "test-key", []string{"kimi-k3"})

	reqBody := `{"model": "kimi-k3", "input": "List files", "stream": true}`
	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(reqBody))
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)

	gctx.RequestType = core.RequestTypeResponses
	gctx.RawBody = []byte(reqBody)
	gctx.Model = "kimi-k3"
	gctx.IsStream = true
	gctx.SelectedEndpoint = ep

	invoker := &openaiResponsesInvoker{}
	err := invoker.Invoke(gctx, p)
	if err == nil {
		t.Fatalf("expected error before finish_reason to remain fatal, got nil")
	}
	if !strings.Contains(err.Error(), "upstream stream returned error event") {
		t.Errorf("expected upstream error event to surface, got: %v", err)
	}
}

// TestOpenAIResponses_Translation_Text_Stream_TrailingErrorAfterStopSwallowed verifies
// the same swallowing for plain-text turns ending with finish_reason:"stop", and that
// benign frames after finish_reason (e.g. a usage-only chunk) still flow through.
func TestOpenAIResponses_Translation_Text_Stream_TrailingErrorAfterStopSwallowed(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)

		chunks := []string{
			`data: {"id":"chatcmpl-9f2a1b","object":"chat.completion.chunk","created":1741290958,"model":"kimi-k3","choices":[{"index":0,"delta":{"role":"assistant","content":"你好，世界"},"finish_reason":null}]}`,
			`data: {"id":"chatcmpl-9f2a1b","object":"chat.completion.chunk","created":1741290958,"model":"kimi-k3","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`,
			`data: {"id":"chatcmpl-9f2a1b","object":"chat.completion.chunk","created":1741290958,"model":"kimi-k3","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}`,
			`data: {"error":{"message":"模型服务返回异常信息，无法处理","type":"system_error"}}`,
		}

		for _, chunk := range chunks {
			_, _ = w.Write([]byte(chunk + "\n\n"))
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
		}
	}))
	defer server.Close()

	ep := &core.Endpoint{
		ID:           "ep-text-trailing-error",
		Provider:     "openai",
		Model:        "kimi-k3",
		RequestTypes: []core.RequestType{core.RequestTypeChatCompletion},
	}
	p := NewOpenAIProvider("test-openai-text-trailing-error", server.URL, "test-key", []string{"kimi-k3"})

	reqBody := `{"model": "kimi-k3", "input": "Say hello", "stream": true}`
	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(reqBody))
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)

	gctx.RequestType = core.RequestTypeResponses
	gctx.RawBody = []byte(reqBody)
	gctx.Model = "kimi-k3"
	gctx.IsStream = true
	gctx.SelectedEndpoint = ep

	invoker := &openaiResponsesInvoker{}
	err := invoker.Invoke(gctx, p)
	if err != nil {
		t.Fatalf("expected trailing error after finish_reason=stop to be swallowed, got %v", err)
	}

	respBody := w.Body.String()
	assertChatResponsesTerminalUsage(t, respBody, 10, 4)
	if gctx.InputTokens != 10 || gctx.OutputTokens != 4 || gctx.TransmittedChars != 15 || !gctx.Delivery.Completed {
		t.Fatalf("late usage/unicode bytes/delivery = %d/%d/%d/%+v", gctx.InputTokens, gctx.OutputTokens, gctx.TransmittedChars, gctx.Delivery)
	}
	for _, expected := range []string{
		`"text":"你好，世界"`,
		`event: response.completed`,
		`data: [DONE]`,
	} {
		if !strings.Contains(respBody, expected) {
			t.Errorf("expected response stream to contain %q, but got:\n%s", expected, respBody)
		}
	}
}

func TestTranslateResponsesNonStreamResponse_WithCachedTokens(t *testing.T) {
	gctx := &core.GatewayContext{
		Model:        "gpt-4",
		UpstreamBody: []byte(`{"id":"chatcmpl-1","model":"gpt-4","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":5,"prompt_tokens_details":{"cached_tokens":40}}}`),
	}
	if err := translateResponsesNonStreamResponse(gctx, nil); err != nil {
		t.Fatalf("translateResponsesNonStreamResponse failed: %v", err)
	}
	if gctx.InputTokens != 100 || gctx.OutputTokens != 5 || gctx.CachedTokens != 40 {
		t.Fatalf("got (%d, %d, %d), want (100, 5, 40)", gctx.InputTokens, gctx.OutputTokens, gctx.CachedTokens)
	}
}
