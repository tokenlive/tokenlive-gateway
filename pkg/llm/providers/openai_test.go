package providers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/stream"
	"github.com/tokenlive/tokenlive-gateway/pkg/llm/upstream"
	"github.com/tokenlive/tokenlive-gateway/pkg/usage"
)

func TestOpenAIProvider_ChatCompletion_NonStream(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("unexpected auth header: %s", r.Header.Get("Authorization"))
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"id":      "chatcmpl-123",
			"object":  "chat.completion",
			"choices": []interface{}{},
			"usage": map[string]interface{}{
				"prompt_tokens":     10,
				"completion_tokens": 20,
				"total_tokens":      30,
			},
		})
	}))
	defer server.Close()

	p := NewOpenAIProvider("openai", server.URL, "test-key", nil)
	gctx := &core.GatewayContext{
		Ctx:         context.Background(),
		RequestType: core.RequestTypeChatCompletion,
		RawBody:     []byte(`{"model":"gpt-4","messages":[{"role":"user","content":"hi"}]}`),
		IsStream:    false,
	}

	err := p.Invoke(gctx)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if gctx.InputTokens != 10 {
		t.Errorf("expected prompt_tokens=10, got %d", gctx.InputTokens)
	}
	if gctx.OutputTokens != 20 {
		t.Errorf("expected completion_tokens=20, got %d", gctx.OutputTokens)
	}
}

func TestOpenAIProvider_ImageGeneration_NonStream(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/images/generations" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("unexpected auth header: %s", r.Header.Get("Authorization"))
		}

		var payload map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Fatalf("decode request body: %v", err)
		}
		if payload["model"] != "grok-imagine-image-2.0" {
			t.Fatalf("unexpected model: %v", payload["model"])
		}
		if payload["prompt"] != "a cat on the moon" {
			t.Fatalf("unexpected prompt: %v", payload["prompt"])
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"created": 123,
			"data": []map[string]string{
				{"url": "https://example.com/generated.png"},
			},
		})
	}))
	defer server.Close()

	p := NewOpenAIProvider("xai", server.URL, "test-key", nil)
	gctx := &core.GatewayContext{
		Ctx:         context.Background(),
		RequestType: core.RequestTypeImageGeneration,
		RawBody:     []byte(`{"model":"grok-imagine-image-2.0","prompt":"a cat on the moon","response_format":"url"}`),
	}

	if err := p.Invoke(gctx); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	response, ok := gctx.Response.(map[string]interface{})
	if !ok {
		t.Fatalf("unexpected response type: %T", gctx.Response)
	}
	data, ok := response["data"].([]interface{})
	if !ok || len(data) != 1 {
		t.Fatalf("unexpected image data: %#v", response["data"])
	}
}

func TestOpenAIProviderRequestTypesIncludesImageGeneration(t *testing.T) {
	p := NewOpenAIProvider("xai", "https://api.x.ai/v1", "test-key", nil)
	for _, requestType := range p.RequestTypes() {
		if requestType == core.RequestTypeImageGeneration {
			return
		}
	}
	t.Fatal("OpenAI provider does not advertise image_generation")
}

func TestOpenAIProvider_ChatCompletion_Stream(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)

		chunks := []string{
			"data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"delta\":{\"content\":\"Hello\"}}]}\n\n",
			"data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"delta\":{\"content\":\" world\"}}]}\n\n",
			"data: {\"id\":\"chatcmpl-1\",\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2}}\n\n",
			"data: [DONE]\n\n",
		}
		for _, chunk := range chunks {
			_, _ = w.Write([]byte(chunk))
			flusher.Flush()
		}
	}))
	defer server.Close()

	p := NewOpenAIProvider("openai", server.URL, "test-key", nil)

	rec := httptest.NewRecorder()
	gctx := &core.GatewayContext{
		Ctx:            context.Background(),
		RequestType:    core.RequestTypeChatCompletion,
		RawBody:        []byte(`{"model":"gpt-4","messages":[{"role":"user","content":"hi"}],"stream":true}`),
		IsStream:       true,
		ResponseWriter: rec,
		StartTime:      time.Now().Add(-100 * time.Millisecond),
	}

	err := p.Invoke(gctx)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if gctx.InputTokens != 5 {
		t.Errorf("expected prompt_tokens=5, got %d", gctx.InputTokens)
	}
	if gctx.OutputTokens != 2 {
		t.Errorf("expected completion_tokens=2, got %d", gctx.OutputTokens)
	}
	if gctx.TTFT <= 0 {
		t.Error("expected TTFT > 0 for stream")
	}
}

func TestHandleOpenAIStream_SplitErrorFrameIsNotForwarded(t *testing.T) {
	const upstreamError = `{"error":{"cause":"","code":504,"message":"模型返回异常，无具体用量信息","status":"INVALID_RESPONSE"},"requestId":"repro-request","result":null}`

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
		`{"model":"kimi-k3","messages":[],"stream":true}`,
	))
	gctx := core.AcquireContext(rec, req)
	defer core.ReleaseContext(gctx)
	gctx.RequestType = core.RequestTypeChatCompletion
	gctx.Model = "kimi-k3"
	gctx.IsStream = true
	gctx.StartTime = time.Now()

	resp := &http.Response{
		Body: &chunkedStreamReadCloser{chunks: [][]byte{
			[]byte("data: " + upstreamError + "\n"),
			[]byte("\n"),
		}},
	}

	err := stream.RelayPassthrough(gctx, upstream.NewResponse(resp, nil, nil))
	if err == nil || !strings.Contains(err.Error(), "upstream stream returned error event") {
		t.Fatalf("expected detected upstream error, got %v", err)
	}
	if gctx.TTFT != 0 {
		t.Fatalf("error frame must be intercepted before starting the client stream, got TTFT %s", gctx.TTFT)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("error frame must not be forwarded to the client, got %q", rec.Body.String())
	}
}

func TestHandleOpenAIStream_CROnlyErrorFrameIsNotForwarded(t *testing.T) {
	const upstreamError = `{"error":{"message":"upstream failed","type":"upstream_error"}}`

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	gctx := core.AcquireContext(rec, req)
	defer core.ReleaseContext(gctx)
	gctx.RequestType = core.RequestTypeChatCompletion
	gctx.IsStream = true
	gctx.StartTime = time.Now()

	resp := &http.Response{
		Body: &chunkedStreamReadCloser{chunks: [][]byte{
			[]byte("data: " + upstreamError + "\r"),
			[]byte("\r"),
		}},
	}

	err := stream.RelayPassthrough(gctx, upstream.NewResponse(resp, nil, nil))
	if err == nil || !strings.Contains(err.Error(), "upstream stream returned error event") {
		t.Fatalf("expected detected upstream error, got %v", err)
	}
	if gctx.TTFT != 0 || rec.Body.Len() != 0 {
		t.Fatalf("CR-only error frame leaked: TTFT=%s body=%q", gctx.TTFT, rec.Body.String())
	}
}

func TestHandleOpenAIStream_RejectsWholeBatchBeforeUsageObservation(t *testing.T) {
	const accepted = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2,\"input_tokens\":5,\"output_tokens\":2}}\n\n"
	const rejected = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_rejected\",\"model\":\"upstream\"}}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"content\":\"must not count\"}}]}\n\n" +
		"data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":100,\"output_tokens\":20}},\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":20,\"input_tokens\":100,\"output_tokens\":20}}\n\n" +
		"data: {\"error\":{\"message\":\"batch failed\",\"type\":\"upstream_error\"}}\n\n"
	for _, requestType := range []core.RequestType{core.RequestTypeChatCompletion, core.RequestTypeResponses} {
		for _, priorBatch := range []bool{false, true} {
			t.Run(string(requestType)+"/prior="+strconv.FormatBool(priorBatch), func(t *testing.T) {
				rec := httptest.NewRecorder()
				g := core.AcquireContext(rec, httptest.NewRequest(http.MethodPost, "/", nil))
				defer core.ReleaseContext(g)
				g.RequestType, g.IsStream = requestType, true
				stopped := 0
				g.RegisterTTFTimer(func() { stopped++ })
				chunks := [][]byte{[]byte(rejected)}
				var wantUsage usage.Tokens
				wantBody, wantChars, wantStopped := "", 0, 0
				if priorBatch {
					chunks = append([][]byte{[]byte(accepted)}, chunks...)
					wantBody, wantChars, wantStopped = accepted, 2, 1
					wantUsage = usage.Tokens{InputTokens: 5, OutputTokens: 2}
				}
				err := stream.RelayPassthrough(g, upstream.NewResponse(&http.Response{Body: &chunkedStreamReadCloser{chunks: chunks}}, nil, nil))
				if err == nil || !strings.Contains(err.Error(), "batch failed") {
					t.Fatalf("expected batch rejection, got %v", err)
				}
				if rec.Body.String() != wantBody || g.Usage() != wantUsage || g.TransmittedChars != wantChars || stopped != wantStopped || (g.TTFT > 0) != priorBatch {
					t.Fatalf("rejected batch leaked: body=%q usage=%+v chars=%d timers=%d TTFT=%v", rec.Body.String(), g.Usage(), g.TransmittedChars, stopped, g.TTFT)
				}
				if g.Delivery.ResponseID != "" || g.Delivery.ResponseModel != "" || g.Delivery.Completed {
					t.Fatalf("rejected batch polluted Delivery state: %+v", g.Delivery)
				}
			})
		}
	}
}

func TestHandleOpenAIStream_CommentOnlyBatchIsForwarded(t *testing.T) {
	const body = ": keepalive\r\nid: opaque\r\n\r\n"
	rec := httptest.NewRecorder()
	g := core.AcquireContext(rec, httptest.NewRequest(http.MethodPost, "/", nil))
	defer core.ReleaseContext(g)
	if err := stream.RelayPassthrough(g, upstream.NewResponse(&http.Response{Body: io.NopCloser(strings.NewReader(body))}, nil, nil)); err != nil {
		t.Fatal(err)
	}
	if rec.Body.String() != body || !rec.Flushed || g.TTFT <= 0 || g.Usage() != (usage.Tokens{}) {
		t.Fatalf("comment-only batch changed: body=%q flushed=%v TTFT=%v usage=%+v", rec.Body.String(), rec.Flushed, g.TTFT, g.Usage())
	}
}

func TestHandleOpenAIStream_RawJSONErrorIsNotForwarded(t *testing.T) {
	for _, suffix := range []string{"", "\n\n"} {
		rec := httptest.NewRecorder()
		g := core.AcquireContext(rec, httptest.NewRequest(http.MethodPost, "/", nil))
		body := `{"error":{"message":"raw failure"}}` + suffix
		err := stream.RelayPassthrough(g, upstream.NewResponse(&http.Response{Body: io.NopCloser(strings.NewReader(body))}, nil, nil))
		if err == nil || !strings.Contains(err.Error(), "upstream returned JSON error: raw failure") {
			t.Fatalf("raw error = %v", err)
		}
		if rec.Body.Len() != 0 || rec.Header().Get("Content-Type") != "" || g.TTFT != 0 || g.Usage() != (usage.Tokens{}) {
			t.Fatalf("raw error started response: body=%q headers=%v TTFT=%v usage=%+v", rec.Body.String(), rec.Header(), g.TTFT, g.Usage())
		}
		core.ReleaseContext(g)
	}
}

func TestHandleOpenAIStream_SplitNormalFramesAreForwardedUnchanged(t *testing.T) {
	const firstFrame = "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"delta\":{\"content\":\"Hello\"}}]}\r\n\r\n"
	const usageFrame = "data: {\"id\":\"chatcmpl-1\",\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2}}\n\n"
	const doneFrame = "data: [DONE]\n\n"

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	gctx := core.AcquireContext(rec, req)
	defer core.ReleaseContext(gctx)
	gctx.RequestType = core.RequestTypeChatCompletion
	gctx.Model = "gpt-4"
	gctx.IsStream = true
	gctx.StartTime = time.Now()

	resp := &http.Response{
		Body: &chunkedStreamReadCloser{chunks: [][]byte{
			[]byte(strings.TrimSuffix(firstFrame, "\r\n")),
			[]byte("\r\n"),
			[]byte(usageFrame + doneFrame),
		}},
	}

	if err := stream.RelayPassthrough(gctx, upstream.NewResponse(resp, nil, nil)); err != nil {
		t.Fatalf("expected normal split stream to succeed, got %v", err)
	}
	if got, want := rec.Body.String(), firstFrame+usageFrame+doneFrame; got != want {
		t.Fatalf("stream bytes changed:\nwant %q\ngot  %q", want, got)
	}
	if gctx.TTFT <= 0 {
		t.Fatal("expected normal stream to record TTFT")
	}
	if gctx.InputTokens != 5 || gctx.OutputTokens != 2 {
		t.Fatalf("expected usage 5/2, got %d/%d", gctx.InputTokens, gctx.OutputTokens)
	}
}

func TestHandleOpenAIStream_ClientDisconnectIsClassified(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil).WithContext(ctx)
	cancel()

	rec := httptest.NewRecorder()
	gctx := core.AcquireContext(rec, req)
	defer core.ReleaseContext(gctx)
	gctx.RequestType = core.RequestTypeResponses
	gctx.Model = "gpt-5.6-sol"
	gctx.IsStream = true
	gctx.StartTime = time.Now()

	resp := &http.Response{
		Body: &readOnceErrorCloser{
			data: []byte("event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n"),
			err:  context.Canceled,
		},
	}

	err := stream.RelayPassthrough(gctx, upstream.NewResponse(resp, nil, nil))
	if !errors.Is(err, core.ErrClientDisconnected) {
		t.Fatalf("expected client disconnect classification, got %v", err)
	}
}

func TestHandleOpenAIStream_ClientDisconnectAfterCompletedEventSucceeds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil).WithContext(ctx)
	cancel()

	rec := httptest.NewRecorder()
	gctx := core.AcquireContext(rec, req)
	defer core.ReleaseContext(gctx)
	gctx.RequestType = core.RequestTypeResponses
	gctx.Model = "gpt-5.6-sol"
	gctx.IsStream = true
	gctx.StartTime = time.Now()

	const completedFrame = "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-1\",\"status\":\"completed\",\"usage\":{\"input_tokens\":15,\"output_tokens\":11}}}\n\n"
	resp := &http.Response{
		Body: &readOnceErrorCloser{
			data: []byte(completedFrame),
			err:  context.Canceled,
		},
	}

	if err := stream.RelayPassthrough(gctx, upstream.NewResponse(resp, nil, nil)); err != nil {
		t.Fatalf("completed response followed by client cancellation must succeed, got %v", err)
	}
	if !gctx.Delivery.Completed {
		t.Fatal("expected Delivery.Completed=true")
	}
	if gctx.InputTokens != 15 || gctx.OutputTokens != 11 {
		t.Fatalf("expected usage 15/11, got %d/%d", gctx.InputTokens, gctx.OutputTokens)
	}
}

func TestHandleOpenAIStream_UpstreamCancellationRemainsFailure(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	rec := httptest.NewRecorder()
	gctx := core.AcquireContext(rec, req)
	defer core.ReleaseContext(gctx)
	gctx.RequestType = core.RequestTypeResponses
	gctx.Model = "gpt-5.6-sol"
	gctx.IsStream = true
	gctx.StartTime = time.Now()

	resp := &http.Response{
		Body: &readOnceErrorCloser{
			data: []byte("event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n"),
			err:  context.Canceled,
		},
	}

	err := stream.RelayPassthrough(gctx, upstream.NewResponse(resp, nil, nil))
	if err == nil {
		t.Fatal("expected upstream cancellation to remain an error")
	}
	if errors.Is(err, core.ErrClientDisconnected) {
		t.Fatalf("upstream cancellation must not be classified as client disconnect: %v", err)
	}
}

func TestHandleOpenAIStream_TruncatedCompletionAtEOFStaysIncomplete(t *testing.T) {
	const createdFrame = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-1\",\"model\":\"gpt-4\"}}\n\n"
	const truncatedCompletedFrame = "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-1\",\"status\":\"completed\",\"usage\":{\"input_tokens\":100,\"output_tokens\":20}}}\n"

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	gctx := core.AcquireContext(rec, req)
	defer core.ReleaseContext(gctx)
	gctx.RequestType = core.RequestTypeResponses
	gctx.Model = "gpt-4"
	gctx.IsStream = true
	gctx.StartTime = time.Now()

	resp := &http.Response{
		Body: &chunkedStreamReadCloser{chunks: [][]byte{
			[]byte(createdFrame),
			[]byte(truncatedCompletedFrame),
		}},
	}

	err := stream.RelayPassthrough(gctx, upstream.NewResponse(resp, nil, nil))
	if err == nil || !strings.Contains(err.Error(), "incomplete SSE frame") {
		t.Fatalf("expected incomplete SSE frame error, got %v", err)
	}
	if got := rec.Body.String(); got != createdFrame {
		t.Fatalf("truncated frame must not be forwarded:\nwant %q\ngot  %q", createdFrame, got)
	}
	if gctx.Delivery.Completed {
		t.Fatal("truncated response.completed must not mark the response complete")
	}
	if gctx.Usage() != (usage.Tokens{}) {
		t.Fatalf("truncated tail must not update usage: %+v", gctx.Usage())
	}
}

func TestHandleOpenAIStream_OversizedFrameIsRejectedBeforeForwarding(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	gctx := core.AcquireContext(rec, req)
	defer core.ReleaseContext(gctx)
	gctx.RequestType = core.RequestTypeChatCompletion
	gctx.Model = "gpt-4"
	gctx.IsStream = true
	gctx.StartTime = time.Now()

	resp := &http.Response{
		Body: io.NopCloser(strings.NewReader("data: " + strings.Repeat("x", (1<<20)+1))),
	}

	err := stream.RelayPassthrough(gctx, upstream.NewResponse(resp, nil, nil))
	if err == nil || !strings.Contains(err.Error(), "SSE frame exceeds") {
		t.Fatalf("expected oversized SSE frame error, got %v", err)
	}
	if gctx.TTFT != 0 {
		t.Fatalf("oversized frame must be rejected before starting the client stream, got TTFT %s", gctx.TTFT)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("oversized frame must not be forwarded, got %d bytes", rec.Body.Len())
	}
}

type chunkedStreamReadCloser struct {
	chunks [][]byte
	index  int
}

func (r *chunkedStreamReadCloser) Read(p []byte) (int, error) {
	if r.index >= len(r.chunks) {
		return 0, io.EOF
	}
	n := copy(p, r.chunks[r.index])
	r.index++
	return n, nil
}

func (r *chunkedStreamReadCloser) Close() error { return nil }

func TestOpenAIProvider_Embedding(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/embeddings" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"object": "list",
			"data":   []interface{}{},
			"usage": map[string]interface{}{
				"prompt_tokens": 8,
				"total_tokens":  8,
			},
		})
	}))
	defer server.Close()

	p := NewOpenAIProvider("openai", server.URL, "test-key", nil)
	gctx := &core.GatewayContext{
		Ctx:         context.Background(),
		RequestType: core.RequestTypeEmbedding,
		RawBody:     []byte(`{"model":"text-embedding-3-small","input":"hello"}`),
		IsStream:    false,
	}

	err := p.Invoke(gctx)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if gctx.InputTokens != 8 {
		t.Errorf("expected prompt_tokens=8, got %d", gctx.InputTokens)
	}
}

func TestOpenAIProvider_UpstreamError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte(`{"error":{"message":"server error","type":"server_error"}}`))
	}))
	defer server.Close()

	p := NewOpenAIProvider("openai", server.URL, "test-key", nil)
	gctx := &core.GatewayContext{
		Ctx:         context.Background(),
		RequestType: core.RequestTypeChatCompletion,
		RawBody:     []byte(`{"model":"gpt-4","messages":[]}`),
		IsStream:    false,
	}

	err := p.Invoke(gctx)
	if err == nil {
		t.Fatal("expected error for upstream 500")
	}
	if gctx.UpstreamResponse == nil || gctx.UpstreamResponse.StatusCode != 500 {
		t.Error("expected UpstreamResponse with status 500")
	}
}

func TestOpenAIProvider_RequestTypes(t *testing.T) {
	p := NewOpenAIProvider("openai", "", "", nil)
	caps := p.RequestTypes()
	if len(caps) != 5 {
		t.Fatalf("expected 5 requestTypes, got %d", len(caps))
	}
}

func TestOpenAIProvider_HealthCheck(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	p := NewOpenAIProvider("openai", server.URL, "test-key", nil)
	err := p.HealthCheck(context.Background())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
}

func TestOpenAIProvider_HealthCheck_Fail(t *testing.T) {
	p := NewOpenAIProvider("openai", "http://localhost:1", "test-key", nil)
	err := p.HealthCheck(context.Background())
	if err == nil {
		t.Fatal("expected error for unreachable server")
	}
}

func TestOpenAIProvider_CustomHeaders(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Custom-Auth") != "custom-value" {
			t.Errorf("expected custom header X-Custom-Auth: custom-value, got %s", r.Header.Get("X-Custom-Auth"))
		}
		if r.Header.Get("Authorization") != "override-bearer" {
			t.Errorf("expected overridden Authorization: override-bearer, got %s", r.Header.Get("Authorization"))
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"id":      "chatcmpl-123",
			"object":  "chat.completion",
			"choices": []interface{}{},
			"usage":   map[string]interface{}{},
		})
	}))
	defer server.Close()

	p := NewOpenAIProvider("openai", server.URL, "test-key", nil)
	gctx := &core.GatewayContext{
		Ctx:         context.Background(),
		RequestType: core.RequestTypeChatCompletion,
		RawBody:     []byte(`{"model":"gpt-4","messages":[{"role":"user","content":"hi"}]}`),
		IsStream:    false,
		SelectedEndpoint: &core.Endpoint{
			Headers: map[string]string{
				"X-Custom-Auth": "custom-value",
				"Authorization": "override-bearer",
			},
		},
	}

	err := p.Invoke(gctx)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
}

func TestEnsureStreamUsage_InjectsWhenMissing(t *testing.T) {
	body := []byte(`{"model":"gpt-4","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	result := ensureStreamUsage(body)

	var m map[string]interface{}
	if err := json.Unmarshal(result, &m); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	opts, ok := m["stream_options"].(map[string]interface{})
	if !ok {
		t.Fatal("expected stream_options to be present")
	}
	if opts["include_usage"] != true {
		t.Fatalf("expected include_usage=true, got %v", opts["include_usage"])
	}
}

func TestEnsureStreamUsage_PreservesExisting(t *testing.T) {
	body := []byte(`{"model":"gpt-4","stream":true,"stream_options":{"include_usage":true,"other":1}}`)
	result := ensureStreamUsage(body)

	var m map[string]interface{}
	if err := json.Unmarshal(result, &m); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	opts := m["stream_options"].(map[string]interface{})
	if opts["include_usage"] != true {
		t.Fatal("expected include_usage to remain true")
	}
	if opts["other"] != float64(1) {
		t.Fatal("expected other field to be preserved")
	}
}

func TestEnsureStreamUsage_SetsWhenFalse(t *testing.T) {
	body := []byte(`{"model":"gpt-4","stream":true,"stream_options":{"include_usage":false}}`)
	result := ensureStreamUsage(body)

	var m map[string]interface{}
	if err := json.Unmarshal(result, &m); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	opts := m["stream_options"].(map[string]interface{})
	if opts["include_usage"] != true {
		t.Fatalf("expected include_usage to be overwritten to true, got %v", opts["include_usage"])
	}
}

func TestEnsureStreamUsage_ReturnsOriginalOnInvalidJSON(t *testing.T) {
	body := []byte(`not json`)
	result := ensureStreamUsage(body)
	if string(result) != string(body) {
		t.Fatal("expected original body on invalid JSON")
	}
}

func TestOpenAIProvider_NativeResponses_NonStreamUsage(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/responses" {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"resp_1","object":"response","status":"completed","usage":{"input_tokens":30,"output_tokens":12,"total_tokens":42,"input_tokens_details":{"cached_tokens":8}}}`))
	}))
	defer server.Close()

	p := NewOpenAIProvider("openai", server.URL, "test-key", []string{"gpt-5"})
	gctx := &core.GatewayContext{
		Ctx:         context.Background(),
		RequestType: core.RequestTypeResponses,
		Model:       "gpt-5",
		RawBody:     []byte(`{"model":"gpt-5","input":"hi"}`),
		IsStream:    false,
		SelectedEndpoint: &core.Endpoint{
			RequestTypes: []core.RequestType{core.RequestTypeResponses},
		},
	}

	if err := p.Invoke(gctx); err != nil {
		t.Fatalf("Invoke failed: %v", err)
	}
	if gctx.InputTokens != 30 || gctx.OutputTokens != 12 || gctx.CachedTokens != 8 {
		t.Fatalf("got (%d, %d, %d), want (30, 12, 8)", gctx.InputTokens, gctx.OutputTokens, gctx.CachedTokens)
	}
}
