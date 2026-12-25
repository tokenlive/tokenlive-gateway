package providers

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/stream"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/upstream"
)

func TestJoyCodeReasoningHistoryPresence(t *testing.T) {
	for _, tc := range []struct {
		name, params, history string
		wantInjected          bool
	}{
		{"missing", ``, ``, false},
		{"null", ``, `,"reasoning_content":null`, false},
		{"false", ``, `,"reasoning_content":false`, true},
		{"empty", ``, `,"reasoning_content":""`, true},
		{"effort", `"reasoning_effort":"high",`, ``, true},
		{"none", `"reasoning_effort":"none",`, ``, false},
		{"thinking", `"thinking":{"type":"adaptive"},`, ``, true},
		{"disabled", `"thinking":{"type":"disabled"},`, ``, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte(`{` + tc.params + `"messages":[{"role":"tool"` + tc.history + `},{"role":"assistant"},{"role":"assistant","reasoning_content":null},{"role":"assistant","reasoning_content":false},{"role":"assistant","reasoning_content":""},{"role":"user"}]}`)
			// Isolate intent from the preservation matrix: only the tool supplies history intent.
			var payload map[string]interface{}
			if err := json.Unmarshal(raw, &payload); err != nil {
				t.Fatal(err)
			}
			messages := payload["messages"].([]interface{})
			intentBody, _ := json.Marshal(map[string]interface{}{"messages": messages[:2], "reasoning_effort": payload["reasoning_effort"], "thinking": payload["thinking"]})
			var intent map[string]interface{}
			if err := json.Unmarshal(injectJoyCodePayload(intentBody), &intent); err != nil {
				t.Fatal(err)
			}
			assistant := intent["messages"].([]interface{})[1].(map[string]interface{})
			if rc, exists := assistant["reasoning_content"]; exists != tc.wantInjected || (exists && rc != "") {
				t.Fatalf("injected assistant = %v", assistant)
			}
			var normalized map[string]interface{}
			if err := json.Unmarshal(injectJoyCodePayload(raw), &normalized); err != nil {
				t.Fatal(err)
			}
			got := normalized["messages"].([]interface{})
			for _, i := range []int{0, 2, 3, 4, 5} {
				before, _ := json.Marshal(messages[i])
				after, _ := json.Marshal(got[i])
				if string(before) != string(after) {
					t.Fatalf("history message %d changed: %s -> %s", i, before, after)
				}
			}
		})
	}
}

func TestJoyCodeReasoningInjectionKeepsRawBodyOwnership(t *testing.T) {
	for _, tc := range []struct {
		name, model, raw, response string
		requestType                core.RequestType
		wantWriteback              bool
	}{
		{"chat local", "m", `{"model":"m","reasoning_effort":"high","messages":[{"role":"assistant","content":"answer"}]}`, `{"choices":[{"message":{"content":"ok"}}]}`, core.RequestTypeChatCompletion, false},
		{"native messages local", "claude-test", `{"model":"claude-test","thinking":{"type":"enabled","budget_tokens":1024},"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":[{"type":"thinking","thinking":"old"},{"type":"redacted_thinking","data":"blob"},{"type":"text","text":"answer"}]}]}`, `{"id":"msg_1","content":[{"type":"text","text":"ok"}]}`, core.RequestTypeMessages, false},
		{"anthropic responses writeback", "claude-test", `{"model":"claude-test","reasoning":{"effort":"high"},"input":"hi"}`, `{"id":"msg_1","content":[{"type":"text","text":"ok"}]}`, core.RequestTypeResponses, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var received map[string]interface{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tc.response)
			}))
			defer server.Close()
			p := NewJoyCodeProvider("joycode", server.URL, "key", nil)
			gctx := core.AcquireContext(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.raw)))
			defer core.ReleaseContext(gctx)
			gctx.RequestType, gctx.Model, gctx.RawBody = tc.requestType, tc.model, []byte(tc.raw)
			if err := p.Invoke(gctx); err != nil {
				t.Fatal(err)
			}
			if received["client"] != "JoyCodeIDE" {
				t.Fatalf("outgoing payload = %v", received)
			}
			if !tc.wantWriteback && string(gctx.RawBody) != tc.raw {
				t.Fatalf("local adaptation wrote back RawBody: %s", gctx.RawBody)
			}
			if tc.wantWriteback {
				var written map[string]interface{}
				if err := json.Unmarshal(gctx.RawBody, &written); err != nil {
					t.Fatal(err)
				}
				body, _ := json.Marshal(received)
				writeback, _ := json.Marshal(written)
				if string(body) != string(writeback) {
					t.Fatalf("Responses writeback = %s, outgoing = %s", writeback, body)
				}
			}
			if tc.requestType == core.RequestTypeChatCompletion {
				if received["messages"].([]interface{})[0].(map[string]interface{})["reasoning_content"] != "" {
					t.Fatalf("missing assistant reasoning = %v", received)
				}
			} else if received["thinking"].(map[string]interface{})["type"] != "adaptive" {
				t.Fatalf("provider thinking adaptation = %v", received)
			}
			if tc.requestType == core.RequestTypeMessages {
				blocks := received["messages"].([]interface{})[1].(map[string]interface{})["content"].([]interface{})
				if len(blocks) != 2 || blocks[0].(map[string]interface{})["type"] != "redacted_thinking" {
					t.Fatalf("cleaning must retain redacted thinking: %v", blocks)
				}
			}
		})
	}
}

func TestJoyCodeResponses_ChatOnlyEndpointUsesChatTranslation(t *testing.T) {
	var received map[string]interface{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"chatcmpl-1","model":"Kimi-K2.6","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1}}`)
	}))
	defer server.Close()
	p := NewJoyCodeProvider("joycode", server.URL, "key", nil)
	reqBody := `{"model":"Kimi-K2.6","input":"hello"}`
	gctx := core.AcquireContext(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(reqBody)))
	defer core.ReleaseContext(gctx)
	gctx.RequestType, gctx.RawBody, gctx.Model = core.RequestTypeResponses, []byte(reqBody), "Kimi-K2.6"
	gctx.SelectedEndpoint = &core.Endpoint{RequestTypes: []core.RequestType{core.RequestTypeChatCompletion}}
	if err := (&joycodeResponsesInvoker{}).Invoke(gctx, p); err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	if _, ok := received["messages"]; !ok {
		t.Fatalf("chat-only endpoint did not receive messages: %v", received)
	}
	if _, ok := received["input"]; ok {
		t.Fatalf("chat-only endpoint received Responses input: %v", received)
	}
	clientResponse, ok := gctx.Response.(map[string]interface{})
	if !ok || clientResponse["object"] != "response" {
		t.Fatalf("client response = %v", gctx.Response)
	}
}

func TestJoyCodeResponses_ChatOnlyEndpointStreamsTranslatedCompletion(t *testing.T) {
	var received map[string]interface{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/saas/openai/v2/chat/completions" {
			t.Errorf("upstream path = %q", r.URL.Path)
		}
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: "+`{"id":"chatcmpl-joy-stream","model":"Kimi-K2.6","choices":[{"delta":{"content":"ok"}}]}`+"\n\n")
		_, _ = io.WriteString(w, "data: "+`{"choices":[{"delta":{},"finish_reason":"stop"}]}`+"\n\n")
		_, _ = io.WriteString(w, "data: "+`{"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":3}}`+"\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer server.Close()

	p := NewJoyCodeProvider("joycode", server.URL, "key", nil)
	reqBody := `{"model":"Kimi-K2.6","input":"hello","stream":true}`
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(reqBody)))
	defer core.ReleaseContext(gctx)
	gctx.RequestType, gctx.RawBody, gctx.Model, gctx.IsStream = core.RequestTypeResponses, []byte(reqBody), "Kimi-K2.6", true
	gctx.SelectedEndpoint = &core.Endpoint{RequestTypes: []core.RequestType{core.RequestTypeChatCompletion}}

	if err := (&joycodeResponsesInvoker{}).Invoke(gctx, p); err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	if _, ok := received["messages"]; !ok {
		t.Fatalf("chat-only endpoint did not receive messages: %v", received)
	}
	if _, ok := received["input"]; ok {
		t.Fatalf("chat-only endpoint received Responses input: %v", received)
	}
	if w.Header().Get("Content-Type") != "text/event-stream" || !w.Flushed {
		t.Fatalf("stream headers/flush = (%q, %v)", w.Header().Get("Content-Type"), w.Flushed)
	}
	if strings.Count(w.Body.String(), "event: response.completed\n") != 1 || !strings.HasSuffix(w.Body.String(), "data: [DONE]\n\n") {
		t.Fatalf("missing stream completion: %s", w.Body.String())
	}
	if !gctx.Delivery.Completed || gctx.Delivery.ResponseID != "resp_joy-stream" {
		t.Fatalf("stream delivery = %+v", gctx.Delivery)
	}
	if gctx.InputTokens != 7 || gctx.OutputTokens != 3 {
		t.Fatalf("tail usage = (%d, %d)", gctx.InputTokens, gctx.OutputTokens)
	}
}

func TestJoyCodeResponses_NativeEndpointKeepsResponsesBody(t *testing.T) {
	var received map[string]interface{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"resp_1","object":"response","status":"completed","model":"native","output":[],"usage":{"input_tokens":1,"output_tokens":0,"total_tokens":1}}`)
	}))
	defer server.Close()
	p := NewJoyCodeProvider("joycode", server.URL, "key", nil)
	reqBody := `{"model":"native","input":"hello"}`
	gctx := core.AcquireContext(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(reqBody)))
	defer core.ReleaseContext(gctx)
	gctx.RequestType, gctx.RawBody, gctx.Model = core.RequestTypeResponses, []byte(reqBody), "native"
	gctx.SelectedEndpoint = &core.Endpoint{RequestTypes: []core.RequestType{core.RequestTypeResponses}}
	if err := (&joycodeResponsesInvoker{}).Invoke(gctx, p); err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	if _, ok := received["input"]; !ok {
		t.Fatalf("native endpoint did not receive input payload: %v", received)
	}
	if !strings.Contains(string(gctx.UpstreamBody), `"object":"response"`) {
		t.Fatalf("native response was not preserved: %s", gctx.UpstreamBody)
	}
	if gctx.InputTokens != 1 || gctx.OutputTokens != 0 {
		t.Fatalf("native usage = (%d, %d)", gctx.InputTokens, gctx.OutputTokens)
	}
}

func TestJoyCode_EffectiveAPIKeyAndPayloadClient(t *testing.T) {
	var receivedHeader http.Header
	var receivedBody map[string]interface{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedHeader = r.Header.Clone()
		_ = json.NewDecoder(r.Body).Decode(&receivedBody)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"resp_2","object":"response","status":"completed","model":"native","output":[]}`)
	}))
	defer server.Close()

	p := NewJoyCodeProvider("joycode", server.URL, "provider-default-key", nil)
	reqBody := `{"model":"native","input":"hello"}`
	gctx := core.AcquireContext(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(reqBody)))
	defer core.ReleaseContext(gctx)
	gctx.RequestType, gctx.RawBody, gctx.Model = core.RequestTypeResponses, []byte(reqBody), "native"
	gctx.SelectedEndpoint = &core.Endpoint{
		RequestTypes: []core.RequestType{core.RequestTypeResponses},
		APIKey:       "endpoint-override-key",
	}

	if err := (&joycodeResponsesInvoker{}).Invoke(gctx, p); err != nil {
		t.Fatalf("Invoke: %v", err)
	}

	if ptKey := receivedHeader.Get("ptKey"); ptKey != "endpoint-override-key" {
		t.Errorf("expected ptKey to be endpoint-override-key, got %q", ptKey)
	}
	if clientHeader := receivedHeader.Get("client"); clientHeader != "JoyCodeIDE" {
		t.Errorf("expected client header to be JoyCodeIDE, got %q", clientHeader)
	}
	if verHeader := receivedHeader.Get("clientVersion"); verHeader != "3.8.61" {
		t.Errorf("expected clientVersion header to be 3.8.61, got %q", verHeader)
	}

	if bodyClient, _ := receivedBody["client"].(string); bodyClient != "JoyCodeIDE" {
		t.Errorf("expected body client to be JoyCodeIDE, got %q", bodyClient)
	}
	if bodyVer, _ := receivedBody["clientVersion"].(string); bodyVer != "3.8.61" {
		t.Errorf("expected body clientVersion to be 3.8.61, got %q", bodyVer)
	}
}

func TestJoyCodeResponses_NativeStreamUnwrapsDoubleWrappedSSE(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		frames := []string{
			"data: event: response.created",
			`data: data: {"type":"response.created","response":{"id":"resp_1","object":"response","status":"in_progress"}}`,
			"data: event: response.output_text.delta",
			`data: data: {"type":"response.output_text.delta","delta":"hi"}`,
			"data: event: response.completed",
			`data: data: {"type":"response.completed","response":{"id":"resp_1","object":"response","status":"completed","usage":{"input_tokens":3,"output_tokens":2}}}`,
		}
		for _, f := range frames {
			_, _ = fmt.Fprintf(w, "%s\n\n", f)
		}
	}))
	defer server.Close()

	p := NewJoyCodeProvider("joycode", server.URL, "key", nil)
	reqBody := `{"model":"native","input":"hello","stream":true}`
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(reqBody)))
	defer core.ReleaseContext(gctx)
	gctx.RequestType, gctx.RawBody, gctx.Model, gctx.IsStream = core.RequestTypeResponses, []byte(reqBody), "native", true
	gctx.SelectedEndpoint = &core.Endpoint{RequestTypes: []core.RequestType{core.RequestTypeResponses}}

	if err := (&joycodeResponsesInvoker{}).Invoke(gctx, p); err != nil {
		t.Fatalf("Invoke: %v", err)
	}

	body := w.Body.String()
	if strings.Contains(body, "data: event:") || strings.Contains(body, "data: data:") {
		t.Fatalf("double-wrapped SSE leaked to client: %s", body)
	}
	if !strings.Contains(body, "event: response.created\ndata: {\"type\":\"response.created\"") {
		t.Fatalf("event/data not paired into one block: %s", body)
	}
	if !strings.Contains(body, "event: response.completed") {
		t.Fatalf("missing completion event: %s", body)
	}
	if !gctx.Delivery.Completed {
		t.Fatalf("Delivery.Completed not set: %+v", gctx.Delivery)
	}
	if gctx.InputTokens != 3 || gctx.OutputTokens != 2 {
		t.Fatalf("usage = (%d, %d)", gctx.InputTokens, gctx.OutputTokens)
	}
}

func TestJoycodeResponsesUnwrapReader(t *testing.T) {
	input := "data: event: response.created\n\n" +
		`data: data: {"type":"response.created"}` + "\n\n" +
		"data: event: response.done\n" + // 无配对 data 的孤立 event 行
		"data: event: response.completed\n\n" +
		`data: data: {"type":"response.completed"}` // 结尾无换行
	r := newJoycodeResponsesUnwrapReader(io.NopCloser(strings.NewReader(input)))
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	got := string(out)
	want := "event: response.created\n" +
		`data: {"type":"response.created"}` + "\n\n" +
		"event: response.done\n\n" +
		"event: response.completed\n" +
		`data: {"type":"response.completed"}` + "\n\n"
	if got != want {
		t.Fatalf("unwrap mismatch:\ngot:  %q\nwant: %q", got, want)
	}
		if err := r.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}

	func TestJoycodeResponsesUnwrapReader_PassthroughStandardSSE(t *testing.T) {
		input := "event: message_start\n" +
			`data: {"type":"message_start"}` + "\n\n" +
			`data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"ok"}}` + "\n\n" +
			`data: {"type":"message_stop"}` + "\n\n"
		r := newJoycodeResponsesUnwrapReader(io.NopCloser(strings.NewReader(input)))
		out, err := io.ReadAll(r)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if got := string(out); got != input {
			t.Fatalf("standard SSE must pass through unchanged:\ngot:  %q\nwant: %q", got, input)
		}
	}

	func TestJoyCodeResponses_ClaudeNonStreamUsesMessagesToResponses(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"msg_2","type":"message","role":"assistant","model":"claude-test","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":1}}`)
	}))
	defer server.Close()
	p := NewJoyCodeProvider("joycode", server.URL, "key", nil)
	reqBody := `{"model":"claude-test","input":"hello"}`
	gctx := core.AcquireContext(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(reqBody)))
	defer core.ReleaseContext(gctx)
	gctx.RequestType, gctx.RawBody, gctx.Model = core.RequestTypeResponses, []byte(reqBody), "claude-test"
	gctx.SelectedEndpoint = &core.Endpoint{RequestTypes: []core.RequestType{core.RequestTypeMessages}}
	if err := (&joycodeResponsesInvoker{}).Invoke(gctx, p); err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	response, ok := gctx.Response.(map[string]interface{})
	if !ok || response["object"] != "response" {
		t.Fatalf("response = %v", gctx.Response)
	}
	if gctx.InputTokens != 3 || gctx.OutputTokens != 1 {
		t.Fatalf("usage = (%d, %d)", gctx.InputTokens, gctx.OutputTokens)
	}
}

func TestJoyCodeResponses_ClaudeStreamUsesMessagesToResponses(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var received map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if _, ok := received["messages"]; !ok {
			http.Error(w, "missing messages", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		frames := []string{
			`{"type":"message_start","message":{"id":"msg_1","usage":{"input_tokens":2}}}`,
			`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
			`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"ok"}}`,
			`{"type":"content_block_stop","index":0}`,
			`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}`,
			`{"type":"message_stop"}`,
		}
		for _, frame := range frames {
			_, _ = fmt.Fprintf(w, "data: %s\n\n", frame)
		}
	}))
	defer server.Close()

	p := NewJoyCodeProvider("joycode", server.URL, "key", nil)
	reqBody := `{"model":"claude-test","input":"hello","stream":true}`
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(reqBody)))
	defer core.ReleaseContext(gctx)
	gctx.RequestType, gctx.RawBody, gctx.Model, gctx.IsStream = core.RequestTypeResponses, []byte(reqBody), "claude-test", true
	gctx.SelectedEndpoint = &core.Endpoint{RequestTypes: []core.RequestType{core.RequestTypeMessages}}

	if err := (&joycodeResponsesInvoker{}).Invoke(gctx, p); err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	body := w.Body.String()
	if !strings.Contains(body, "event: response.output_text.delta") || !strings.Contains(body, `"delta":"ok"`) {
		t.Fatalf("missing Responses text events: %s", body)
	}
	if strings.Contains(body, `"object":"chat.completion.chunk"`) {
		t.Fatalf("Claude Responses leaked Chat events: %s", body)
	}
		if !strings.Contains(body, "event: response.completed") {
			t.Fatalf("missing Responses completion: %s", body)
		}
	}

	func TestJoyCodeResponses_ClaudeStreamUnwrapsDoubleWrappedSSE(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			frames := []string{
				`{"type":"message_start","message":{"id":"msg_1","usage":{"input_tokens":2}}}`,
				`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
				`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"ok"}}`,
				`{"type":"content_block_stop","index":0}`,
				`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}`,
				`{"type":"message_stop"}`,
			}
			for _, frame := range frames {
				_, _ = fmt.Fprintf(w, "data: event: message\n\ndata: data: %s\n\n", frame)
			}
		}))
		defer server.Close()

		p := NewJoyCodeProvider("joycode", server.URL, "key", nil)
		reqBody := `{"model":"claude-test","input":"hello","stream":true}`
		w := httptest.NewRecorder()
		gctx := core.AcquireContext(w, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(reqBody)))
		defer core.ReleaseContext(gctx)
		gctx.RequestType, gctx.RawBody, gctx.Model, gctx.IsStream = core.RequestTypeResponses, []byte(reqBody), "claude-test", true
		gctx.SelectedEndpoint = &core.Endpoint{RequestTypes: []core.RequestType{core.RequestTypeMessages}}

		if err := (&joycodeResponsesInvoker{}).Invoke(gctx, p); err != nil {
			t.Fatalf("Invoke: %v", err)
		}
		body := w.Body.String()
		if strings.Contains(body, "data: event:") || strings.Contains(body, "data: data:") {
			t.Fatalf("double-wrapped SSE leaked to client: %s", body)
		}
		if !strings.Contains(body, "event: response.output_text.delta") || !strings.Contains(body, `"delta":"ok"`) {
			t.Fatalf("missing Responses text events: %s", body)
		}
		if !strings.Contains(body, "event: response.completed") {
			t.Fatalf("missing Responses completion: %s", body)
		}
		if !gctx.Delivery.Completed {
			t.Fatalf("Delivery.Completed not set: %+v", gctx.Delivery)
		}
	}

	func TestJoyCodeResponses_SelectsFunctionIDFromEndpointCapability(t *testing.T) {
	tests := []struct {
		name         string
		requestTypes []core.RequestType
		upstreamBody string
		want         string
	}{
		{
			name:         "chat fallback",
			requestTypes: []core.RequestType{core.RequestTypeChatCompletion},
			upstreamBody: `{"id":"chatcmpl-1","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`,
			want:         "chat_completions",
		},
		{
			name:         "native responses",
			requestTypes: []core.RequestType{core.RequestTypeResponses},
			upstreamBody: `{"id":"resp_1","object":"response","status":"completed","output":[]}`,
			want:         "responses_completions",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got string
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got = r.URL.Query().Get("functionId")
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tt.upstreamBody)
			}))
			defer server.Close()
			t.Setenv("JOYCODE_APPID", "app")
			t.Setenv("JOYCODE_SIGN_KEY", "secret")

			p := NewJoyCodeProvider("joycode", server.URL, "key", nil)
			p.client = server.Client()
			reqBody := `{"model":"m","input":"hello"}`
			gctx := core.AcquireContext(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(reqBody)))
			defer core.ReleaseContext(gctx)
			gctx.RequestType, gctx.RawBody, gctx.Model = core.RequestTypeResponses, []byte(reqBody), "m"
			gctx.SelectedEndpoint = &core.Endpoint{RequestTypes: tt.requestTypes}
			if err := (&joycodeResponsesInvoker{}).Invoke(gctx, p); err != nil {
				t.Fatalf("Invoke: %v", err)
			}
			if got != tt.want {
				t.Fatalf("functionId = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestJoyCode_TranslateOpenAIToAnthropic 测试 OpenAI 到 Anthropic 的请求体翻译，包括连续 tool 消息的合并
func TestJoyCode_TranslateOpenAIToAnthropic(t *testing.T) {
	oaiReq := map[string]interface{}{
		"messages": []interface{}{
			map[string]interface{}{"role": "system", "content": "System system."},
			map[string]interface{}{"role": "user", "content": "Hello!"},
			map[string]interface{}{"role": "assistant", "content": "Hi there!", "tool_calls": []interface{}{
				map[string]interface{}{
					"id":   "call_1",
					"type": "function",
					"function": map[string]interface{}{
						"name":      "get_weather",
						"arguments": `{"city":"Beijing"}`,
					},
				},
			}},
			map[string]interface{}{"role": "tool", "tool_call_id": "call_1", "content": "Sunny 25C"},
			map[string]interface{}{"role": "tool", "tool_call_id": "call_2", "content": "Windy 3级"},
		},
		"tools": []interface{}{
			map[string]interface{}{
				"type": "function",
				"function": map[string]interface{}{
					"name":        "get_weather",
					"description": "Get weather info",
					"parameters":  map[string]interface{}{"type": "object"},
				},
			},
		},
		"max_tokens":  2000.0,
		"temperature": 0.7,
	}

	rawBytes, err := json.Marshal(oaiReq)
	if err != nil {
		t.Fatalf("marshal oaiReq failed: %v", err)
	}

	anthropicBytes, err := translateOpenAIToAnthropic(rawBytes, "claude-3-5-sonnet")
	if err != nil {
		t.Fatalf("translateOpenAIToAnthropic failed: %v", err)
	}

	var aReq map[string]interface{}
	if err := json.Unmarshal(anthropicBytes, &aReq); err != nil {
		t.Fatalf("unmarshal anthropicBytes failed: %v", err)
	}

	// 1. 校验 Model
	if aReq["model"] != "claude-3-5-sonnet" {
		t.Errorf("expected model claude-3-5-sonnet, got %v", aReq["model"])
	}

	// 2. 校验 System
	if aReq["system"] != "System system." {
		t.Errorf("expected system System system., got %v", aReq["system"])
	}

	// 3. 校验 Messages
	msgs, ok := aReq["messages"].([]interface{})
	if !ok {
		t.Fatalf("messages is not array")
	}

	// OpenAI 消息被提取了 system 剩余 4 条：user, assistant (含 tool_calls), tool_1, tool_2
	// 在翻译中：
	// - user: -> role user (1条)
	// - assistant: -> role assistant (1条)
	// - tool_1, tool_2: -> 连续的 tool_result 块被合并为一条 user 消息！
	// 所以总 messages 数应该为 3 条！
	if len(msgs) != 3 {
		t.Fatalf("expected messages length 3, got %d", len(msgs))
	}

	// 验证 assistant 里面的 tool_use 转换
	assistantMsg := msgs[1].(map[string]interface{})
	if assistantMsg["role"] != "assistant" {
		t.Errorf("expected role assistant, got %v", assistantMsg["role"])
	}
	contentArr := assistantMsg["content"].([]interface{})
	if len(contentArr) != 2 {
		t.Fatalf("expected assistant content blocks size 2 (text + tool_use), got %d", len(contentArr))
	}
	toolUseBlock := contentArr[1].(map[string]interface{})
	if toolUseBlock["type"] != "tool_use" || toolUseBlock["id"] != "call_1" || toolUseBlock["name"] != "get_weather" {
		t.Errorf("invalid tool_use block conversion: %+v", toolUseBlock)
	}

	// 验证连续 tool_result 的合并
	mergedUserMsg := msgs[2].(map[string]interface{})
	if mergedUserMsg["role"] != "user" {
		t.Errorf("expected role user for merged tool results, got %v", mergedUserMsg["role"])
	}
	toolResultsArr := mergedUserMsg["content"].([]interface{})
	if len(toolResultsArr) != 2 {
		t.Fatalf("expected 2 tool_result blocks in merged user content, got %d", len(toolResultsArr))
	}
	tr1 := toolResultsArr[0].(map[string]interface{})
	tr2 := toolResultsArr[1].(map[string]interface{})
	if tr1["type"] != "tool_result" || tr1["tool_use_id"] != "call_1" || tr1["content"] != "Sunny 25C" {
		t.Errorf("invalid tool_result 1 conversion: %+v", tr1)
	}
	if tr2["type"] != "tool_result" || tr2["tool_use_id"] != "call_2" || tr2["content"] != "Windy 3级" {
		t.Errorf("invalid tool_result 2 conversion: %+v", tr2)
	}
}

// TestJoyCode_TranslateAnthropicToOpenAINonStream 测试 Anthropic 非流式响应翻译回 OpenAI
func TestJoyCode_TranslateAnthropicToOpenAINonStream(t *testing.T) {
	anthropicResp := map[string]interface{}{
		"id":    "msg_123",
		"type":  "message",
		"role":  "assistant",
		"model": "claude-3-5-sonnet",
		"content": []interface{}{
			map[string]interface{}{"type": "text", "text": "Hello, world!"},
		},
		"stop_reason": "end_turn",
		"usage": map[string]interface{}{
			"input_tokens":  15.0,
			"output_tokens": 8.0,
		},
	}

	rawBytes, err := json.Marshal(anthropicResp)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}

	openaiBytes, err := translateAnthropicToOpenAINonStream(rawBytes, "claude-3-5-sonnet")
	if err != nil {
		t.Fatalf("translate failed: %v", err)
	}

	var oResp map[string]interface{}
	if err := json.Unmarshal(openaiBytes, &oResp); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}

	if oResp["id"] != "msg_123" {
		t.Errorf("expected id msg_123, got %v", oResp["id"])
	}
	choices := oResp["choices"].([]interface{})
	if len(choices) != 1 {
		t.Fatalf("expected choices size 1, got %d", len(choices))
	}
	firstChoice := choices[0].(map[string]interface{})
	msg := firstChoice["message"].(map[string]interface{})
	if msg["content"] != "Hello, world!" {
		t.Errorf("expected content Hello, world!, got %v", msg["content"])
	}

	usage := oResp["usage"].(map[string]interface{})
	if usage["prompt_tokens"].(float64) != 15.0 || usage["completion_tokens"].(float64) != 8.0 || usage["total_tokens"].(float64) != 23.0 {
		t.Errorf("invalid usage stats: %+v", usage)
	}
}

// TestJoyCode_HandleAnthropicStreamToOpenAI 测试流式翻译 (Anthropic -> OpenAI SSE)，含 text/thinking
func TestJoyCode_HandleAnthropicStreamToOpenAI(t *testing.T) {
	sseContent := "data: {\"type\": \"message_start\", \"message\": {\"id\": \"msg_001\", \"usage\": {\"input_tokens\": 10}}}\n\n" +
		"data: {\"type\": \"content_block_delta\", \"index\": 0, \"delta\": {\"type\": \"thinking_delta\", \"thinking\": \"Let me think.\"}}\n\n" +
		"data: {\"type\": \"content_block_delta\", \"index\": 0, \"delta\": {\"type\": \"text_delta\", \"text\": \"Answer is 42.\"}}\n\n" +
		"data: {\"type\": \"message_delta\", \"delta\": {\"stop_reason\": \"end_turn\"}, \"usage\": {\"output_tokens\": 20}}\n\n" +
		"data: {\"type\": \"message_stop\"}\n\n"

	respBody := io.NopCloser(strings.NewReader(sseContent))
	httpResp := &http.Response{Body: respBody}

	recorder := httptest.NewRecorder()
	gctx := &core.GatewayContext{
		Ctx:            context.Background(),
		ResponseWriter: recorder,
		Model:          "claude-3-5-sonnet",
		IsStream:       true,
	}

	if err := stream.RelayTranslated(gctx, upstream.NewResponse(httpResp, nil, nil), newMessagesToChatCodec(gctx.Model)); err != nil {
		t.Fatalf("handleAnthropicStreamToOpenAI failed: %v", err)
	}

	openaiEvents, hasDone := parseSSEOpenAIEvents(t, recorder.Body.String())

	if gctx.InputTokens != 10 {
		t.Errorf("expected InputTokens 10, got %d", gctx.InputTokens)
	}
	if gctx.OutputTokens != 20 {
		t.Errorf("expected OutputTokens 20, got %d", gctx.OutputTokens)
	}
	if len(openaiEvents) != 3 {
		t.Fatalf("expected 3 OpenAI events translated, got %d: %+v", len(openaiEvents), openaiEvents)
	}

	ev1Delta := openaiEvents[0]["choices"].([]interface{})[0].(map[string]interface{})["delta"].(map[string]interface{})
	if ev1Delta["reasoning_content"] != "Let me think." {
		t.Errorf("expected reasoning_content, got %v", ev1Delta["reasoning_content"])
	}
	ev2Delta := openaiEvents[1]["choices"].([]interface{})[0].(map[string]interface{})["delta"].(map[string]interface{})
	if ev2Delta["content"] != "Answer is 42." {
		t.Errorf("expected content, got %v", ev2Delta["content"])
	}
	ev3Choice := openaiEvents[2]["choices"].([]interface{})[0].(map[string]interface{})
	if ev3Choice["finish_reason"] != "stop" {
		t.Errorf("expected finish_reason stop, got %v", ev3Choice["finish_reason"])
	}
	if !hasDone {
		t.Errorf("expected stream to end with [DONE]")
	}
}

// TestJoyCode_HandleAnthropicStreamToOpenAI_Tools 验证 tool_use 流翻译为 OpenAI tool_calls
func TestJoyCode_HandleAnthropicStreamToOpenAI_Tools(t *testing.T) {
	sseContent := "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_tool\",\"usage\":{\"input_tokens\":5}}}\n\n" +
		"data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"get_weather\",\"input\":{}}}\n\n" +
		"data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"city\\\":\"}}\n\n" +
		"data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"\\\"BJ\\\"}\"}}\n\n" +
		"data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":8}}\n\n" +
		"data: {\"type\":\"message_stop\"}\n\n"

	recorder := httptest.NewRecorder()
	gctx := &core.GatewayContext{
		Ctx:            context.Background(),
		ResponseWriter: recorder,
		Model:          "claude-3-5-sonnet",
		IsStream:       true,
	}
	if err := stream.RelayTranslated(gctx, upstream.NewResponse(&http.Response{Body: io.NopCloser(strings.NewReader(sseContent))}, nil, nil), newMessagesToChatCodec(gctx.Model)); err != nil {
		t.Fatalf("stream tools: %v", err)
	}

	events, hasDone := parseSSEOpenAIEvents(t, recorder.Body.String())
	if !hasDone {
		t.Fatal("expected [DONE]")
	}
	if len(events) < 4 {
		t.Fatalf("expected >=4 events, got %d: %+v", len(events), events)
	}

	// first: tool start
	d0 := events[0]["choices"].([]interface{})[0].(map[string]interface{})["delta"].(map[string]interface{})
	tc := d0["tool_calls"].([]interface{})[0].(map[string]interface{})
	if tc["id"] != "toolu_1" {
		t.Errorf("id = %v", tc["id"])
	}
	if tc["function"].(map[string]interface{})["name"] != "get_weather" {
		t.Errorf("name = %v", tc["function"])
	}

	// finish
	last := events[len(events)-1]["choices"].([]interface{})[0].(map[string]interface{})
	if last["finish_reason"] != "tool_calls" {
		t.Errorf("finish_reason = %v", last["finish_reason"])
	}
	if gctx.OutputTokens != 8 {
		t.Errorf("OutputTokens = %d", gctx.OutputTokens)
	}
}

func parseSSEOpenAIEvents(t *testing.T, body string) (events []map[string]interface{}, hasDone bool) {
	t.Helper()
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if line == "data: [DONE]" {
			hasDone = true
			continue
		}
		if strings.HasPrefix(line, "data:") {
			dataStr := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			var val map[string]interface{}
			if err := json.Unmarshal([]byte(dataStr), &val); err == nil {
				events = append(events, val)
			}
		}
	}
	return events, hasDone
}

func TestJoyCode_SignGatewayURL(t *testing.T) {
	// 1. Missing environment variables should return an error
	t.Setenv("JOYCODE_APPID", "")
	t.Setenv("JOYCODE_SIGN_KEY", "")
	_, err := signJoyCodeGatewayURL("https://joycode-api-saas.jd.com", "chat_completions")
	if err == nil {
		t.Fatal("expected error when JOYCODE_APPID and JOYCODE_SIGN_KEY are missing")
	}

	// 2. Setting environment variables should succeed and return a signed URL
	t.Setenv("JOYCODE_APPID", "joycode_ide")
	t.Setenv("JOYCODE_SIGN_KEY", "0691a3f0b37b4a85aeb63ad0fc7db3ed")

	urlStr, err := signJoyCodeGatewayURL("https://joycode-api-saas.jd.com", "chat_completions")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !strings.Contains(urlStr, "appid=joycode_ide") {
		t.Errorf("expected URL to contain appid=joycode_ide, got: %s", urlStr)
	}
	if !strings.Contains(urlStr, "sign=") {
		t.Errorf("expected URL to contain sign, got: %s", urlStr)
	}
}

func TestJoyCodeMessages_ProbeNonStream(t *testing.T) {
	p := &JoyCodeProvider{
		name:    "test-joycode",
		baseURL: "http://localhost:1234",
		apiKey:  "test-key",
	}

	reqBody := `{"model": "claude-3-5-sonnet", "messages": [{"role": "user", "content": "."}], "max_tokens": 1}`
	req := httptest.NewRequest("POST", "/v1/messages", strings.NewReader(reqBody))
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)

	gctx.RequestType = core.RequestTypeMessages
	gctx.RawBody = []byte(reqBody)
	gctx.Model = "claude-3-5-sonnet"
	gctx.IsStream = false

	invoker := &joycodeMessagesInvoker{}
	err := invoker.Invoke(gctx, p)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	var resp map[string]interface{}
	if err := json.Unmarshal(gctx.UpstreamBody, &resp); err != nil {
		t.Fatalf("failed to unmarshal probe response: %v", err)
	}
	if resp["type"] != "message" || resp["model"] != "claude-3-5-sonnet" {
		t.Errorf("unexpected probe response: %v", resp)
	}
}

func TestJoyCodeMessages_ProbeStream(t *testing.T) {
	p := &JoyCodeProvider{
		name:    "test-joycode",
		baseURL: "http://localhost:1234",
		apiKey:  "test-key",
	}

	reqBody := `{"model": "claude-3-5-sonnet", "messages": [{"role": "user", "content": "."}], "max_tokens": 1, "stream": true}`
	req := httptest.NewRequest("POST", "/v1/messages", strings.NewReader(reqBody))
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)

	gctx.RequestType = core.RequestTypeMessages
	gctx.RawBody = []byte(reqBody)
	gctx.Model = "claude-3-5-sonnet"
	gctx.IsStream = true

	invoker := &joycodeMessagesInvoker{}
	err := invoker.Invoke(gctx, p)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	body := w.Body.String()
	if !strings.Contains(body, "event: message_start") || !strings.Contains(body, "event: message_stop") {
		t.Errorf("expected stream events, got %s", body)
	}
}

func TestJoyCode_CleanThinkingInHistory(t *testing.T) {
	reqBody := `{
		"model": "claude-3-5-sonnet",
		"messages": [
			{
				"role": "user",
				"content": "Hello!"
			},
			{
				"role": "assistant",
				"content": [
					{
						"type": "thinking",
						"thinking": "Thinking process...",
						"signature": "some_sig"
					},
					{
						"type": "text",
						"text": "Hello, how can I help you?"
					}
				]
			}
		]
	}`

	cleaned := cleanThinkingInHistory([]byte(reqBody))

	var m map[string]interface{}
	if err := json.Unmarshal(cleaned, &m); err != nil {
		t.Fatalf("failed to unmarshal cleaned body: %v", err)
	}

	msgs := m["messages"].([]interface{})
	assistantMsg := msgs[1].(map[string]interface{})
	contentArr := assistantMsg["content"].([]interface{})

	if len(contentArr) != 1 {
		t.Fatalf("expected content block size 1, got %d", len(contentArr))
	}

	block := contentArr[0].(map[string]interface{})
	if block["type"] != "text" || block["text"] != "Hello, how can I help you?" {
		t.Errorf("unexpected content block left: %+v", block)
	}
}

func TestJoyCodeMessages_NativeAnthropicCleansToolSchema(t *testing.T) {
	var received map[string]interface{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.Path, "/api/saas/anthropic/v1/messages") {
			t.Errorf("expected anthropic endpoint path, got: %s", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &received)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg_1","type":"message","role":"assistant","model":"claude-3-5-sonnet-v2","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":2}}`))
	}))
	defer server.Close()

	p := &JoyCodeProvider{
		name:    "test-joycode",
		baseURL: server.URL,
		apiKey:  "test-key",
		client:  server.Client(),
	}

	reqBody := `{
		"model": "claude-3-5-sonnet-v2",
		"messages": [{"role": "user", "content": "hi"}],
		"max_tokens": 100,
		"tools": [{
			"name": "get_weather",
			"description": "w",
			"input_schema": {"$schema": "http://json-schema.org/draft-07/schema#", "type": "object", "properties": {}, "required": null}
		}]
	}`
	req := httptest.NewRequest("POST", "/v1/messages", strings.NewReader(reqBody))
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)

	gctx.RequestType = core.RequestTypeMessages
	gctx.RawBody = []byte(reqBody)
	gctx.Model = "claude-3-5-sonnet-v2"

	invoker := &joycodeMessagesInvoker{}
	if err := invoker.Invoke(gctx, p); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	tools, ok := received["tools"].([]interface{})
	if !ok || len(tools) == 0 {
		t.Fatalf("expected tools forwarded, got %v", received["tools"])
	}
	schema := tools[0].(map[string]interface{})["input_schema"].(map[string]interface{})
	if _, exists := schema["$schema"]; exists {
		t.Error("expected $schema to be stripped from tool input_schema")
	}
	req0, ok := schema["required"].([]interface{})
	if !ok {
		t.Fatalf("expected required to be normalized to array, got %T (%v)", schema["required"], schema["required"])
	}
	if len(req0) != 0 {
		t.Errorf("expected empty required array, got %v", req0)
	}
}

func TestJoyCodeMessages_GLM5_NonAnthropicModelStream(t *testing.T) {
	// Mock upstream JoyCode OpenAI endpoint
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.Path, "/api/saas/openai/v2/chat/completions") {
			t.Errorf("expected OpenAI endpoint path, got: %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("data: {\"id\":\"chatcmpl-glm\",\"model\":\"glm-5.1\",\"choices\":[{\"delta\":{\"reasoning_content\":\"Thinking GLM5...\"}}]}\n\n"))
		_, _ = w.Write([]byte("data: {\"id\":\"chatcmpl-glm\",\"model\":\"glm-5.1\",\"choices\":[{\"delta\":{\"content\":\"Hello from GLM5.1\"}}]}\n\n"))
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer server.Close()

	p := &JoyCodeProvider{
		name:    "test-joycode",
		baseURL: server.URL,
		apiKey:  "test-key",
		client:  server.Client(),
	}

	reqBody := `{"model": "glm-5.1", "messages": [{"role": "user", "content": "Hi"}], "max_tokens": 100, "stream": true}`
	req := httptest.NewRequest("POST", "/v1/messages", strings.NewReader(reqBody))
	w := httptest.NewRecorder()
	gctx := core.AcquireContext(w, req)
	defer core.ReleaseContext(gctx)

	gctx.RequestType = core.RequestTypeMessages
	gctx.RawBody = []byte(reqBody)
	gctx.Model = "glm-5.1"
	gctx.IsStream = true

	invoker := &joycodeMessagesInvoker{}
	err := invoker.Invoke(gctx, p)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	out := w.Body.String()
	if !strings.Contains(out, "event: message_start") {
		t.Errorf("expected message_start event, got: %s", out)
	}
	if !strings.Contains(out, "Thinking GLM5...") {
		t.Errorf("expected thinking content, got: %s", out)
	}
	if !strings.Contains(out, "Hello from GLM5.1") {
		t.Errorf("expected text content, got: %s", out)
	}
	if !strings.Contains(out, "event: message_stop") {
		t.Errorf("expected message_stop event, got: %s", out)
	}
}

func TestJoyCode_HandleAnthropicStreamToOpenAI_CacheZeroInputAndDelta(t *testing.T) {
	t.Run("all_cached_zero_uncached_input", func(t *testing.T) {
		sseContent := "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_c1\",\"usage\":{\"input_tokens\":0,\"cache_read_input_tokens\":1000}}}\n\n" +
			"data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n" +
			"data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":20}}\n\n" +
			"data: {\"type\":\"message_stop\"}\n\n"

		rec := httptest.NewRecorder()
		gctx := &core.GatewayContext{Ctx: context.Background(), ResponseWriter: rec, Model: "claude-3-5-sonnet", IsStream: true}
		if err := stream.RelayTranslated(gctx, upstream.NewResponse(&http.Response{Body: io.NopCloser(strings.NewReader(sseContent))}, nil, nil), newMessagesToChatCodec(gctx.Model)); err != nil {
			t.Fatalf("handleAnthropicStreamToOpenAI failed: %v", err)
		}
		if gctx.InputTokens != 1000 || gctx.CachedTokens != 1000 || gctx.OutputTokens != 20 {
			t.Fatalf("got (%d, %d, %d), want (1000, 1000, 20)", gctx.InputTokens, gctx.CachedTokens, gctx.OutputTokens)
		}
	})

	t.Run("delta_updates_input_preserving_start_cache", func(t *testing.T) {
		sseContent := "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_c2\",\"usage\":{\"input_tokens\":10,\"cache_read_input_tokens\":100,\"cache_creation_input_tokens\":50}}}\n\n" +
			"data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n" +
			"data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"input_tokens\":20,\"output_tokens\":7}}\n\n" +
			"data: {\"type\":\"message_stop\"}\n\n"

		rec := httptest.NewRecorder()
		gctx := &core.GatewayContext{Ctx: context.Background(), ResponseWriter: rec, Model: "claude-3-5-sonnet", IsStream: true}
		if err := stream.RelayTranslated(gctx, upstream.NewResponse(&http.Response{Body: io.NopCloser(strings.NewReader(sseContent))}, nil, nil), newMessagesToChatCodec(gctx.Model)); err != nil {
			t.Fatalf("handleAnthropicStreamToOpenAI failed: %v", err)
		}
		if gctx.InputTokens != 170 || gctx.CachedTokens != 100 || gctx.CacheCreationTokens != 50 || gctx.OutputTokens != 7 {
			t.Fatalf("got (%d, %d, %d, %d), want (170, 100, 50, 7)", gctx.InputTokens, gctx.CachedTokens, gctx.CacheCreationTokens, gctx.OutputTokens)
		}
	})
}
