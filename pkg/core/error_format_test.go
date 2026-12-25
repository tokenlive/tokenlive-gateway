package core

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tokenlive/tokenlive-gateway/pkg/policy"
	"go.uber.org/zap"
)

func TestHTTPStatusCodeAndBypassDegrade(t *testing.T) {
	tests := []struct {
		name         string
		err          error
		wantStatus   int
		wantBypass   bool
		wantRetryable *bool
	}{
		{"nil error", nil, http.StatusOK, false, nil},
		{"direct client disconnect", ErrClientDisconnected, StatusClientClosedRequest, false, nil},
		{"wrapped client disconnect", fmt.Errorf("read: %w", ErrClientDisconnected), StatusClientClosedRequest, false, nil},
		{"client error 400", NewClientError(http.StatusBadRequest, "bad"), http.StatusBadRequest, true, boolPtr(false)},
		{"client error 401", NewClientError(http.StatusUnauthorized, "unauth"), http.StatusUnauthorized, true, boolPtr(false)},
		{"client error 403", NewClientError(http.StatusForbidden, "forbidden"), http.StatusForbidden, true, boolPtr(false)},
		{"client error 413", NewClientError(http.StatusRequestEntityTooLarge, "too large"), http.StatusRequestEntityTooLarge, true, boolPtr(false)},
		{"client error 429", NewClientError(http.StatusTooManyRequests, "limited"), http.StatusTooManyRequests, true, boolPtr(false)},
		{"upstream error 502", NewUpstreamError(http.StatusBadGateway, []byte(`{"error":"bad gateway"}`), false), http.StatusBadGateway, false, boolPtr(true)},
		{"upstream error sensitive 429", NewUpstreamError(http.StatusTooManyRequests, []byte("secret"), true), http.StatusTooManyRequests, false, boolPtr(true)},
		{"gateway error 503", NewGatewayError(http.StatusServiceUnavailable, "unavailable"), http.StatusServiceUnavailable, false, boolPtr(true)},
		{"interaction error 404", NewInteractionHTTPError(http.StatusNotFound, "interaction not found"), http.StatusNotFound, true, boolPtr(false)},
		{"interaction error 503", NewInteractionHTTPError(http.StatusServiceUnavailable, "interaction store unavailable"), http.StatusServiceUnavailable, true, boolPtr(false)},
		{"chat dialect error", ChatDialectError("store=true unsupported"), http.StatusBadRequest, true, boolPtr(false)},
		{"no available endpoint", fmt.Errorf("%w for model: gpt-4", ErrNoAvailableEndpoint), http.StatusServiceUnavailable, false, nil},
		{"fatal no available endpoint", ErrFatalNoAvailableEndpoint, http.StatusServiceUnavailable, false, nil},
		{"legacy Code() error", &testHTTPError{code: http.StatusUnauthorized, message: "unauthorized"}, http.StatusUnauthorized, false, nil},
		{"generic error", errors.New("something went wrong"), http.StatusInternalServerError, false, nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := HTTPStatusCode(tc.err); got != tc.wantStatus {
				t.Errorf("HTTPStatusCode() = %d, want %d", got, tc.wantStatus)
			}
			if got := ShouldBypassDegrade(tc.err); got != tc.wantBypass {
				t.Errorf("ShouldBypassDegrade() = %v, want %v", got, tc.wantBypass)
			}
			if tc.wantRetryable != nil {
				var r interface{ Retryable() bool }
				if !errors.As(tc.err, &r) {
					t.Fatalf("expected Retryable() method on %T", tc.err)
				}
				if got := r.Retryable(); got != *tc.wantRetryable {
					t.Errorf("Retryable() = %v, want %v", got, *tc.wantRetryable)
				}
			}
		})
	}
}

func TestGatewayError_UpstreamFormattingAndCopy(t *testing.T) {
	sensitive := NewUpstreamError(http.StatusTooManyRequests, []byte("secret"), true)
	if got := sensitive.Error(); got != "upstream error: status 429" {
		t.Fatalf("sensitive Error() = %q", got)
	}

	raw := NewUpstreamError(http.StatusBadGateway, []byte(`{"error":"bad"}`), false)
	if got := raw.Error(); got != `upstream error: status 502, body: {"error":"bad"}` {
		t.Fatalf("raw Error() = %q", got)
	}

	replaced := raw.WithUpstreamBody([]byte(`{"error":{"type":"rate_limit_error"}}`))
	if got := replaced.Error(); got != `upstream error: status 502, body: {"error":{"type":"rate_limit_error"}}` {
		t.Fatalf("replaced Error() = %q", got)
	}
	if got := raw.Error(); got != `upstream error: status 502, body: {"error":"bad"}` {
		t.Fatalf("original mutated: %q", got)
	}
}

func TestAnthropicErrorType(t *testing.T) {
	tests := []struct {
		code int
		want string
	}{
		{http.StatusBadRequest, "invalid_request_error"},
		{http.StatusUnauthorized, "authentication_error"},
		{http.StatusForbidden, "permission_error"},
		{http.StatusNotFound, "not_found_error"},
		{http.StatusRequestEntityTooLarge, "request_too_large"},
		{http.StatusTooManyRequests, "rate_limit_error"},
		{529, "overloaded_error"},
		{http.StatusServiceUnavailable, "api_error"},
		{http.StatusInternalServerError, "api_error"},
		{http.StatusBadGateway, "api_error"},
		{418, "invalid_request_error"},
		{600, "api_error"},
	}
	for _, tt := range tests {
		t.Run(http.StatusText(tt.code), func(t *testing.T) {
			if got := anthropicErrorType(tt.code); got != tt.want {
				t.Errorf("anthropicErrorType(%d) = %q, want %q", tt.code, got, tt.want)
			}
		})
	}
}

func TestGoogleRPCStatus(t *testing.T) {
	tests := []struct {
		code int
		want string
	}{
		{http.StatusBadRequest, "INVALID_ARGUMENT"},
		{http.StatusUnauthorized, "UNAUTHENTICATED"},
		{http.StatusForbidden, "PERMISSION_DENIED"},
		{http.StatusNotFound, "NOT_FOUND"},
		{http.StatusTooManyRequests, "RESOURCE_EXHAUSTED"},
		{http.StatusServiceUnavailable, "UNAVAILABLE"},
		{http.StatusInternalServerError, "INTERNAL"},
		{418, "INVALID_ARGUMENT"},
	}
	for _, tt := range tests {
		if got := googleRPCStatus(tt.code); got != tt.want {
			t.Errorf("googleRPCStatus(%d) = %q, want %q", tt.code, got, tt.want)
		}
	}
}

func TestEncodeErrorJSON_AllProtocols(t *testing.T) {
	tests := []struct {
		name string
		rt   RequestType
		code int
		err  error
		want string
	}{
		{
			name: "chat completion",
			rt:   RequestTypeChatCompletion,
			code: http.StatusInternalServerError,
			err:  errors.New("fail"),
			want: `{"error":{"message":"fail","type":"gateway_error","code":500}}`,
		},
		{
			name: "responses",
			rt:   RequestTypeResponses,
			code: http.StatusBadGateway,
			err:  errors.New("bad gateway"),
			want: `{"error":{"message":"bad gateway","type":"gateway_error","code":502}}`,
		},
		{
			name: "messages",
			rt:   RequestTypeMessages,
			code: http.StatusBadRequest,
			err:  errors.New("bad request"),
			want: `{"type":"error","error":{"type":"invalid_request_error","message":"bad request"}}`,
		},
		{
			name: "gemini generateContent",
			rt:   RequestTypeGeminiGenerateContent,
			code: http.StatusTooManyRequests,
			err:  errors.New("quota exceeded"),
			want: `{"error":{"code":429,"message":"quota exceeded","status":"RESOURCE_EXHAUSTED"}}`,
		},
		{
			name: "gemini interactions",
			rt:   RequestTypeGeminiInteractions,
			code: http.StatusNotFound,
			err:  errors.New("interaction not found"),
			want: `{"error":{"code":404,"message":"interaction not found","status":"NOT_FOUND"}}`,
		},
		{
			name: "unknown protocol defaults to openai",
			rt:   RequestType("unknown"),
			code: http.StatusNotFound,
			err:  errors.New("not found"),
			want: `{"error":{"message":"not found","type":"gateway_error","code":404}}`,
		},
		{
			name: "nil error emits empty message",
			rt:   RequestTypeGeminiGenerateContent,
			code: http.StatusInternalServerError,
			err:  nil,
			want: `{"error":{"code":500,"message":"","status":"INTERNAL"}}`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := EncodeErrorJSON(tc.rt, tc.code, tc.err)
			if err != nil {
				t.Fatalf("EncodeErrorJSON error: %v", err)
			}
			var gotObj, wantObj map[string]any
			if err := json.Unmarshal(data, &gotObj); err != nil {
				t.Fatalf("invalid JSON %q: %v", string(data), err)
			}
			if err := json.Unmarshal([]byte(tc.want), &wantObj); err != nil {
				t.Fatalf("invalid want JSON: %v", err)
			}
			gotCanon, _ := json.Marshal(gotObj)
			wantCanon, _ := json.Marshal(wantObj)
			if string(gotCanon) != string(wantCanon) {
				t.Errorf("got JSON %s, want %s", gotCanon, wantCanon)
			}
		})
	}
}

func TestFormatSSEError_ValidJSONAndAllProtocols(t *testing.T) {
	trickyErr := errors.New("bad\x1bquote\"slash\\line\nend")

	t.Run("chat completion", func(t *testing.T) {
		sse := FormatSSEError(RequestTypeChatCompletion, http.StatusInternalServerError, trickyErr, StreamErrorMeta{})
		if !strings.HasPrefix(sse, "data: ") || !strings.HasSuffix(sse, "\n\n") {
			t.Fatalf("unexpected SSE framing: %q", sse)
		}
		var payload struct {
			Error struct {
				Message string `json:"message"`
				Type    string `json:"type"`
			} `json:"error"`
		}
		data := strings.TrimSuffix(strings.TrimPrefix(sse, "data: "), "\n\n")
		if err := json.Unmarshal([]byte(data), &payload); err != nil {
			t.Fatalf("invalid RFC 8259 JSON %q: %v", data, err)
		}
		if payload.Error.Message != trickyErr.Error() || payload.Error.Type != "upstream_error" {
			t.Fatalf("unexpected payload: %+v", payload)
		}
	})

	t.Run("messages", func(t *testing.T) {
		sse := FormatSSEError(RequestTypeMessages, http.StatusTooManyRequests, trickyErr, StreamErrorMeta{})
		if !strings.HasPrefix(sse, "event: error\ndata: ") || !strings.HasSuffix(sse, "\n\n") {
			t.Fatalf("unexpected SSE framing: %q", sse)
		}
		var payload struct {
			Type  string `json:"type"`
			Error struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"error"`
		}
		data := strings.TrimSuffix(strings.TrimPrefix(sse, "event: error\ndata: "), "\n\n")
		if err := json.Unmarshal([]byte(data), &payload); err != nil {
			t.Fatalf("invalid RFC 8259 JSON %q: %v", data, err)
		}
		if payload.Type != "error" || payload.Error.Type != "upstream_error" || payload.Error.Message != trickyErr.Error() {
			t.Fatalf("unexpected payload: %+v", payload)
		}
	})

	t.Run("gemini generateContent", func(t *testing.T) {
		sse := FormatSSEError(RequestTypeGeminiGenerateContent, http.StatusServiceUnavailable, trickyErr, StreamErrorMeta{})
		if !strings.HasPrefix(sse, "data: ") || !strings.HasSuffix(sse, "\n\n") {
			t.Fatalf("unexpected SSE framing: %q", sse)
		}
		var payload struct {
			Error struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
				Status  string `json:"status"`
			} `json:"error"`
		}
		data := strings.TrimSuffix(strings.TrimPrefix(sse, "data: "), "\n\n")
		if err := json.Unmarshal([]byte(data), &payload); err != nil {
			t.Fatalf("invalid RFC 8259 JSON %q: %v", data, err)
		}
		if payload.Error.Code != http.StatusServiceUnavailable || payload.Error.Status != "UNAVAILABLE" || payload.Error.Message != trickyErr.Error() {
			t.Fatalf("unexpected payload: %+v", payload)
		}
	})

	t.Run("gemini interactions", func(t *testing.T) {
		sse := FormatSSEError(RequestTypeGeminiInteractions, http.StatusInternalServerError, trickyErr, StreamErrorMeta{})
		if !strings.HasPrefix(sse, "event: error\ndata: ") || !strings.HasSuffix(sse, "\n\n") {
			t.Fatalf("unexpected SSE framing: %q", sse)
		}
		var payload struct {
			EventType string `json:"event_type"`
			Error     struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
				Status  string `json:"status"`
			} `json:"error"`
		}
		data := strings.TrimSuffix(strings.TrimPrefix(sse, "event: error\ndata: "), "\n\n")
		if err := json.Unmarshal([]byte(data), &payload); err != nil {
			t.Fatalf("invalid RFC 8259 JSON %q: %v", data, err)
		}
		if payload.EventType != "error" || payload.Error.Code != http.StatusInternalServerError || payload.Error.Status != "INTERNAL" || payload.Error.Message != trickyErr.Error() {
			t.Fatalf("unexpected payload: %+v", payload)
		}
	})

	t.Run("responses explicit and fallback metadata", func(t *testing.T) {
		cases := []struct {
			name      string
			meta      StreamErrorMeta
			wantID    string
			wantModel string
		}{
			{"explicit", StreamErrorMeta{ResponseID: "resp_123", ResponseModel: "gpt-resp", FallbackModel: "gpt-req"}, "resp_123", "gpt-resp"},
			{"fallback", StreamErrorMeta{FallbackModel: "gpt-req"}, "resp_err_interrupted", "gpt-req"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				sse := FormatSSEError(RequestTypeResponses, http.StatusBadGateway, trickyErr, tc.meta)
				blocks := strings.Split(strings.TrimSuffix(sse, "\n\n"), "\n\n")
				if len(blocks) != 2 {
					t.Fatalf("expected 2 SSE blocks, got %d: %q", len(blocks), sse)
				}
				wantTypes := []string{"response.done", "response.completed"}
				for i, block := range blocks {
					lines := strings.Split(block, "\n")
					if len(lines) != 2 || lines[0] != "event: "+wantTypes[i] || !strings.HasPrefix(lines[1], "data: ") {
						t.Fatalf("unexpected block %d: %q", i, block)
					}
					var payload struct {
						Type     string `json:"type"`
						Response struct {
							ID     string `json:"id"`
							Object string `json:"object"`
							Status string `json:"status"`
							Model  string `json:"model"`
							Error  struct {
								Message string `json:"message"`
								Type    string `json:"type"`
							} `json:"error"`
						} `json:"response"`
					}
					data := strings.TrimPrefix(lines[1], "data: ")
					if err := json.Unmarshal([]byte(data), &payload); err != nil {
						t.Fatalf("invalid RFC 8259 JSON %q: %v", data, err)
					}
					if payload.Type != wantTypes[i] || payload.Response.ID != tc.wantID || payload.Response.Model != tc.wantModel || payload.Response.Status != "failed" || payload.Response.Object != "response" || payload.Response.Error.Message != trickyErr.Error() || payload.Response.Error.Type != "upstream_error" {
						t.Fatalf("unexpected responses SSE payload: %+v", payload)
					}
				}
			})
		}
	})
}

func TestWriteError_DegradeConfigBypassPolicy(t *testing.T) {
	engine := &Engine{logger: zap.NewNop()}
	degradePolicy := &policy.Policy{
		CircuitBreakPolicies: []*policy.CircuitBreakPolicy{
			{
				Name: "cb-test",
				DegradeConfig: &policy.DegradeConfig{
					ResponseCode: http.StatusServiceUnavailable,
					ResponseBody: `{"error":{"message":"degraded","type":"gateway_error","code":"service_unavailable"}}`,
				},
			},
		},
	}

	bypassCases := []struct {
		name     string
		err      error
		wantCode int
	}{
		{"client 400", NewClientError(http.StatusBadRequest, "bad input"), http.StatusBadRequest},
		{"client 401", NewClientError(http.StatusUnauthorized, "unauthorized"), http.StatusUnauthorized},
		{"client 403", NewClientError(http.StatusForbidden, "forbidden"), http.StatusForbidden},
		{"client 413", NewClientError(http.StatusRequestEntityTooLarge, "too large"), http.StatusRequestEntityTooLarge},
		{"client 429", NewClientError(http.StatusTooManyRequests, "rate limited"), http.StatusTooManyRequests},
		{"chat dialect", ChatDialectError("store=true unsupported"), http.StatusBadRequest},
		{"interaction 404", NewInteractionHTTPError(http.StatusNotFound, "interaction not found"), http.StatusNotFound},
	}

	for _, tc := range bypassCases {
		t.Run("bypass_"+tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			gctx := &GatewayContext{RequestType: RequestTypeChatCompletion, Policy: degradePolicy}
			engine.writeError(w, HTTPStatusCode(tc.err), tc.err, gctx)
			if w.Code != tc.wantCode {
				t.Fatalf("got status %d, want %d; body=%s", w.Code, tc.wantCode, w.Body.String())
			}
			if strings.Contains(w.Body.String(), "degraded") {
				t.Fatalf("client rejection was masked by degrade body: %s", w.Body.String())
			}
		})
	}

	degradeCases := []struct {
		name string
		err  error
	}{
		{"no available endpoint", ErrNoAvailableEndpoint},
		{"upstream 502", NewUpstreamError(http.StatusBadGateway, []byte("bad"), false)},
	}
	for _, tc := range degradeCases {
		t.Run("degrade_"+tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			gctx := &GatewayContext{RequestType: RequestTypeChatCompletion, Policy: degradePolicy}
			engine.writeError(w, HTTPStatusCode(tc.err), tc.err, gctx)
			if w.Code != http.StatusServiceUnavailable {
				t.Fatalf("got status %d, want 503; body=%s", w.Code, w.Body.String())
			}
			if !strings.Contains(w.Body.String(), "degraded") {
				t.Fatalf("expected degrade body, got %s", w.Body.String())
			}
		})
	}
}

func boolPtr(v bool) *bool { return &v }
