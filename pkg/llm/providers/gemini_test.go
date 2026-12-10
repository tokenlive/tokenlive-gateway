package providers

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
)

func TestGeminiProvider_GenerateContent_NonStream(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/models/gemini-2.5-flash:generateContent" {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		if r.URL.RawQuery != "" {
			t.Fatalf("unexpected query: %s", r.URL.RawQuery)
		}
		if r.Header.Get("x-goog-api-key") != "gemini-key" {
			t.Fatalf("unexpected x-goog-api-key: %s", r.Header.Get("x-goog-api-key"))
		}
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), `"contents"`) {
			t.Fatalf("expected native body passthrough, got %s", string(body))
		}

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"candidates":[{"content":{"parts":[{"text":"hello"}]}}],"usageMetadata":{"promptTokenCount":7,"candidatesTokenCount":11,"totalTokenCount":18}}`))
	}))
	defer server.Close()

	p := NewGeminiProvider("gemini", server.URL, "gemini-key", []string{"gemini-2.5-flash"})
	gctx := &core.GatewayContext{
		Ctx:         context.Background(),
		RequestType: core.RequestTypeGeminiGenerateContent,
		Model:       "gemini-2.5-flash",
		RawBody:     []byte(`{"contents":[{"parts":[{"text":"hi"}]}]}`),
		IsStream:    false,
		SelectedEndpoint: &core.Endpoint{
			UpstreamModel: "gemini-2.5-flash",
		},
	}

	if err := p.Invoke(gctx); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if gctx.InputTokens != 7 {
		t.Fatalf("InputTokens=%d, want 7", gctx.InputTokens)
	}
	if gctx.OutputTokens != 11 {
		t.Fatalf("OutputTokens=%d, want 11", gctx.OutputTokens)
	}
	if string(gctx.UpstreamBody) == "" {
		t.Fatal("expected upstream body passthrough to be recorded")
	}
	if gctx.Response != nil {
		t.Fatal("expected Response to stay nil for passthrough")
	}
}

func TestGeminiProvider_GenerateContent_Stream(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/models/gemini-2.5-flash:streamGenerateContent" {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		if r.URL.Query().Get("alt") != "sse" {
			t.Fatalf("expected alt=sse, got query %s", r.URL.RawQuery)
		}
		if r.Header.Get("x-goog-api-key") != "gemini-key" {
			t.Fatalf("unexpected x-goog-api-key: %s", r.Header.Get("x-goog-api-key"))
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		events := []string{
			"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hel\"}]}}]}\n\n",
			"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"lo\"}]}}],\"usageMetadata\":{\"promptTokenCount\":5,\"candidatesTokenCount\":2,\"totalTokenCount\":7}}\n\n",
		}
		for _, event := range events {
			_, _ = w.Write([]byte(event))
			flusher.Flush()
		}
	}))
	defer server.Close()

	p := NewGeminiProvider("gemini", server.URL, "gemini-key", []string{"gemini-2.5-flash"})
	rec := httptest.NewRecorder()
	gctx := &core.GatewayContext{
		Ctx:            context.Background(),
		RequestType:    core.RequestTypeGeminiGenerateContent,
		Model:          "gemini-2.5-flash",
		RawBody:        []byte(`{"contents":[{"parts":[{"text":"hi"}]}]}`),
		IsStream:       true,
		ResponseWriter: rec,
		StartTime:      time.Now().Add(-100 * time.Millisecond),
		SelectedEndpoint: &core.Endpoint{
			UpstreamModel: "gemini-2.5-flash",
		},
	}

	if err := p.Invoke(gctx); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if gctx.InputTokens != 5 {
		t.Fatalf("InputTokens=%d, want 5", gctx.InputTokens)
	}
	if gctx.OutputTokens != 2 {
		t.Fatalf("OutputTokens=%d, want 2", gctx.OutputTokens)
	}
	if !strings.Contains(rec.Body.String(), `"usageMetadata"`) {
		t.Fatalf("expected SSE passthrough body, got %s", rec.Body.String())
	}
	if gctx.TTFT <= 0 {
		t.Fatal("expected TTFT to be recorded")
	}
}

func TestGeminiProvider_RequestTypes(t *testing.T) {
	p := NewGeminiProvider("gemini", "", "", nil)
	caps := p.RequestTypes()
	want := []core.RequestType{
		core.RequestTypeGeminiGenerateContent,
		core.RequestTypeGeminiInteractions,
	}
	if !reflect.DeepEqual(caps, want) {
		t.Fatalf("RequestTypes() = %v, want %v", caps, want)
	}
}

func TestGeminiProvider_Interactions_AllOps(t *testing.T) {
	t.Run("create non-stream persists binding unless store=false", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			store       *bool
			wantPersist bool
		}{
			{name: "default store=nil persists", store: nil, wantPersist: true},
			{name: "store=false skips persistence", store: new(false), wantPersist: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				reqBody := `{"model":"gemini-2.5-flash","input":"hi"}`
				if tc.store != nil && !*tc.store {
					reqBody = `{"model":"gemini-2.5-flash","input":"hi","store":false}`
				}
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method != http.MethodPost {
						t.Fatalf("method = %s, want POST", r.Method)
					}
					if r.URL.Path != "/v1beta/interactions" {
						t.Fatalf("path = %s, want /v1beta/interactions", r.URL.Path)
					}
					if r.URL.RawQuery != "" {
						t.Fatalf("unexpected query: %s", r.URL.RawQuery)
					}
					if r.Header.Get("x-goog-api-key") != "gemini-key" {
						t.Fatalf("x-goog-api-key = %q", r.Header.Get("x-goog-api-key"))
					}
					gotBody, _ := io.ReadAll(r.Body)
					if string(gotBody) != reqBody {
						t.Fatalf("upstream body = %s, want %s", gotBody, reqBody)
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{
						"id":"v1_create_1",
						"status":"completed",
						"outputs":[{"type":"text","text":"ok"}],
						"usage":{"total_input_tokens":10,"total_tool_use_tokens":3,"total_output_tokens":7,"total_thought_tokens":4,"total_cached_tokens":2}
					}`))
				}))
				defer server.Close()

				p := NewGeminiProvider("gemini", server.URL+"/v1beta", "gemini-key", nil)
				var savedIDs []string
				gctx := &core.GatewayContext{
					Ctx:              context.Background(),
					RequestType:      core.RequestTypeGeminiInteractions,
					InteractionOp:    core.InteractionOpCreate,
					InteractionStore: tc.store,
					Model:            "gemini-2.5-flash",
					RawBody:          []byte(reqBody),
					Tags:             make(map[string]string),
					OnInteractionCreated: func(id string) {
						savedIDs = append(savedIDs, id)
					},
				}

				if err := p.Invoke(gctx); err != nil {
					t.Fatalf("Invoke: %v", err)
				}
				if gctx.InteractionID != "v1_create_1" {
					t.Fatalf("InteractionID = %q, want v1_create_1", gctx.InteractionID)
				}
				if gctx.Tags["interaction_id"] != "v1_create_1" {
					t.Fatalf("Tags[interaction_id] = %q, want v1_create_1", gctx.Tags["interaction_id"])
				}
				if gctx.Tags["interaction_status"] != "completed" {
					t.Fatalf("Tags[interaction_status] = %q, want completed", gctx.Tags["interaction_status"])
				}
				if gctx.Tags["interaction_terminal_sent"] != "true" {
					t.Fatalf("Tags[interaction_terminal_sent] = %q, want true", gctx.Tags["interaction_terminal_sent"])
				}
				if gctx.InputTokens != 13 || gctx.OutputTokens != 11 || gctx.CachedTokens != 2 {
					t.Fatalf("unexpected usage: in=%d out=%d cached=%d", gctx.InputTokens, gctx.OutputTokens, gctx.CachedTokens)
				}
				if tc.wantPersist {
					if !reflect.DeepEqual(savedIDs, []string{"v1_create_1"}) {
						t.Fatalf("savedIDs = %v, want [v1_create_1]", savedIDs)
					}
				} else if len(savedIDs) != 0 {
					t.Fatalf("expected OnInteractionCreated skipped when store=false, got %v", savedIDs)
				}
			})
		}
	})

	t.Run("get strips key/api_key/unknown query and path-escapes interaction_id", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				t.Fatalf("method = %s, want GET", r.Method)
			}
			if r.URL.EscapedPath() != "/v1beta/interactions/int%2F1" {
				t.Fatalf("escaped path = %s, want /v1beta/interactions/int%%2F1", r.URL.EscapedPath())
			}
			if r.URL.RawQuery != "include_input=true&last_event_id=e1&stream=false" {
				t.Fatalf("query = %q, want %q", r.URL.RawQuery, "include_input=true&last_event_id=e1&stream=false")
			}
			if r.Header.Get("x-goog-api-key") != "gemini-key" {
				t.Fatalf("x-goog-api-key = %q", r.Header.Get("x-goog-api-key"))
			}
			body, _ := io.ReadAll(r.Body)
			if len(body) != 0 {
				t.Fatalf("expected empty GET body, got %q", body)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"int/1","status":"completed","usage":{"total_input_tokens":8,"total_output_tokens":5}}`))
		}))
		defer server.Close()

		p := NewGeminiProvider("gemini", server.URL+"/v1beta", "gemini-key", nil)
		req := httptest.NewRequest(http.MethodGet, "/v1beta/interactions/int%2F1?key=secret-client&api_key=secret2&stream=false&last_event_id=e1&include_input=true&foo=bar", nil)
		gctx := &core.GatewayContext{
			Ctx:           context.Background(),
			Request:       req,
			RequestType:   core.RequestTypeGeminiInteractions,
			InteractionOp: core.InteractionOpGet,
			InteractionID: "int/1",
			Tags:          make(map[string]string),
			OnInteractionCreated: func(id string) {
				t.Fatalf("OnInteractionCreated must not run on get: %s", id)
			},
		}

		if err := p.Invoke(gctx); err != nil {
			t.Fatalf("Invoke: %v", err)
		}
		if gctx.InputTokens != 8 || gctx.OutputTokens != 5 {
			t.Fatalf("usage = (%d, %d), want (8, 5)", gctx.InputTokens, gctx.OutputTokens)
		}
		if gctx.Tags["interaction_status"] != "completed" {
			t.Fatalf("Tags[interaction_status] = %q, want completed", gctx.Tags["interaction_status"])
		}
		if gctx.Tags["interaction_terminal_sent"] != "true" {
			t.Fatalf("Tags[interaction_terminal_sent] = %q, want true", gctx.Tags["interaction_terminal_sent"])
		}
	})

	t.Run("cancel posts to escaped cancel path and records cancelled status and usage", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost {
				t.Fatalf("method = %s, want POST", r.Method)
			}
			if r.URL.EscapedPath() != "/v1beta/interactions/int%2F1/cancel" {
				t.Fatalf("escaped path = %s, want /v1beta/interactions/int%%2F1/cancel", r.URL.EscapedPath())
			}
			if r.Header.Get("x-goog-api-key") != "gemini-key" {
				t.Fatalf("x-goog-api-key = %q", r.Header.Get("x-goog-api-key"))
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"int/1","status":"cancelled","usage":{"total_input_tokens":6,"total_output_tokens":3,"total_thought_tokens":2}}`))
		}))
		defer server.Close()

		p := NewGeminiProvider("gemini", server.URL+"/v1beta", "gemini-key", nil)
		gctx := &core.GatewayContext{
			Ctx:           context.Background(),
			RequestType:   core.RequestTypeGeminiInteractions,
			InteractionOp: core.InteractionOpCancel,
			InteractionID: "int/1",
			Tags:          make(map[string]string),
		}

		if err := p.Invoke(gctx); err != nil {
			t.Fatalf("Invoke: %v", err)
		}
		if gctx.InputTokens != 6 || gctx.OutputTokens != 5 {
			t.Fatalf("usage = (%d, %d), want (6, 5)", gctx.InputTokens, gctx.OutputTokens)
		}
		if gctx.Tags["interaction_status"] != "cancelled" {
			t.Fatalf("Tags[interaction_status] = %q, want cancelled", gctx.Tags["interaction_status"])
		}
		if gctx.Tags["interaction_terminal_sent"] != "true" {
			t.Fatalf("Tags[interaction_terminal_sent] = %q, want true", gctx.Tags["interaction_terminal_sent"])
		}
	})

	t.Run("delete handles 200 empty body and 204 No Content cleanly", func(t *testing.T) {
		for _, status := range []int{http.StatusOK, http.StatusNoContent} {
			t.Run(http.StatusText(status), func(t *testing.T) {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method != http.MethodDelete {
						t.Fatalf("method = %s, want DELETE", r.Method)
					}
					if r.URL.EscapedPath() != "/v1beta/interactions/int%2F1" {
						t.Fatalf("escaped path = %s, want /v1beta/interactions/int%%2F1", r.URL.EscapedPath())
					}
					if r.Header.Get("x-goog-api-key") != "gemini-key" {
						t.Fatalf("x-goog-api-key = %q", r.Header.Get("x-goog-api-key"))
					}
					body, _ := io.ReadAll(r.Body)
					if len(body) != 0 {
						t.Fatalf("expected empty DELETE body, got %q", body)
					}
					w.WriteHeader(status)
				}))
				defer server.Close()

				p := NewGeminiProvider("gemini", server.URL+"/v1beta", "gemini-key", nil)
				gctx := &core.GatewayContext{
					Ctx:           context.Background(),
					RequestType:   core.RequestTypeGeminiInteractions,
					InteractionOp: core.InteractionOpDelete,
					InteractionID: "int/1",
					Tags:          make(map[string]string),
				}

				if err := p.Invoke(gctx); err != nil {
					t.Fatalf("Invoke(%d): %v", status, err)
				}
				if gctx.UpstreamResponse == nil || gctx.UpstreamResponse.StatusCode != status {
					t.Fatalf("UpstreamResponse status = %v, want %d", gctx.UpstreamResponse, status)
				}
				if len(gctx.UpstreamBody) != 0 {
					t.Fatalf("UpstreamBody = %q, want empty", gctx.UpstreamBody)
				}
			})
		}
	})
}

func TestGeminiProvider_Interactions_SSEObserver(t *testing.T) {
	t.Run("create stream persists immediately on frame 1 and observes delta, usage, and terminal tags", func(t *testing.T) {
		frame1Persisted := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/v1beta/interactions" {
				t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)

			// Frame 1: interaction.created
			_, _ = w.Write([]byte("event: interaction.created\ndata: {\"event_type\":\"interaction.created\",\"interaction\":{\"id\":\"int_stream_1\",\"status\":\"in_progress\"}}\n\n"))
			flusher.Flush()

			// Block remaining frames until OnInteractionCreated fires on frame 1!
			select {
			case <-frame1Persisted:
			case <-time.After(2 * time.Second):
				t.Error("timed out waiting for frame 1 OnInteractionCreated before EOF")
				return
			}

			// Remaining frames (also ensure repeated interaction.id does not fire OnInteractionCreated twice)
			frames := []string{
				"event: step.delta\ndata: {\"event_type\":\"step.delta\",\"delta\":{\"type\":\"text\",\"text\":\"Hello\"}}\n\n",
				"event: step.delta\ndata: {\"event_type\":\"step.delta\",\"delta\":{\"type\":\"thought_signature\",\"signature\":\"opaque\"}}\n\n",
				"event: interaction.completed\ndata: {\"event_type\":\"interaction.completed\",\"interaction\":{\"id\":\"int_stream_1\",\"status\":\"completed\",\"usage\":{\"total_input_tokens\":10,\"total_tool_use_tokens\":3,\"total_output_tokens\":7,\"total_thought_tokens\":4,\"total_cached_tokens\":2}}}\n\n",
				"data: [DONE]\n\n",
			}
			for _, f := range frames {
				_, _ = w.Write([]byte(f))
				flusher.Flush()
			}
		}))
		defer server.Close()

		p := NewGeminiProvider("gemini", server.URL+"/v1beta", "gemini-key", nil)
		rec := httptest.NewRecorder()
		var persistedIDs []string
		gctx := &core.GatewayContext{
			Ctx:            context.Background(),
			RequestType:    core.RequestTypeGeminiInteractions,
			InteractionOp:  core.InteractionOpCreate,
			Model:          "gemini-2.5-flash",
			RawBody:        []byte(`{"model":"gemini-2.5-flash","input":"hi","stream":true}`),
			IsStream:       true,
			ResponseWriter: rec,
			StartTime:      time.Now().Add(-100 * time.Millisecond),
			Tags:           make(map[string]string),
			SelectedEndpoint: &core.Endpoint{
				ProviderProtocol: "gemini",
				UpstreamModel:    "gemini-2.5-flash",
			},
			OnInteractionCreated: func(id string) {
				persistedIDs = append(persistedIDs, id)
				if len(persistedIDs) == 1 {
					close(frame1Persisted)
				}
			},
		}

		if err := p.Invoke(gctx); err != nil {
			t.Fatalf("Invoke: %v", err)
		}
		if !reflect.DeepEqual(persistedIDs, []string{"int_stream_1"}) {
			t.Fatalf("persistedIDs = %v, want [int_stream_1]", persistedIDs)
		}
		if gctx.InteractionID != "int_stream_1" {
			t.Fatalf("InteractionID = %q, want int_stream_1", gctx.InteractionID)
		}
		if gctx.Tags["interaction_id"] != "int_stream_1" {
			t.Fatalf("Tags[interaction_id] = %q, want int_stream_1", gctx.Tags["interaction_id"])
		}
		if gctx.Tags["interaction_terminal_sent"] != "true" {
			t.Fatalf("Tags[interaction_terminal_sent] = %q, want true", gctx.Tags["interaction_terminal_sent"])
		}
		if gctx.Tags["interaction_status"] != "completed" {
			t.Fatalf("Tags[interaction_status] = %q, want completed", gctx.Tags["interaction_status"])
		}
		if gctx.InputTokens != 13 {
			t.Fatalf("InputTokens = %d, want 13", gctx.InputTokens)
		}
		if gctx.OutputTokens != 11 {
			t.Fatalf("OutputTokens = %d, want 11", gctx.OutputTokens)
		}
		if gctx.CachedTokens != 2 {
			t.Fatalf("CachedTokens = %d, want 2", gctx.CachedTokens)
		}
		if gctx.TransmittedChars != 5 {
			t.Fatalf("TransmittedChars = %d, want 5", gctx.TransmittedChars)
		}
		if gctx.TTFT <= 0 {
			t.Fatal("expected TTFT > 0")
		}
		if !strings.Contains(rec.Body.String(), "interaction.completed") {
			t.Fatalf("unexpected passthrough stream body: %s", rec.Body.String())
		}
	})

	t.Run("SSE event header fallback marks terminal when JSON lacks event_type", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.EscapedPath() != "/v1beta/interactions/int_2" {
				t.Fatalf("unexpected request: %s %s", r.Method, r.URL.EscapedPath())
			}
			if r.URL.RawQuery != "last_event_id=evt_1&stream=true" {
				t.Fatalf("query = %q", r.URL.RawQuery)
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("event: interaction.failed\ndata: {\"interaction\":{\"id\":\"int_2\",\"status\":\"failed\"}}\n\n"))
		}))
		defer server.Close()

		p := NewGeminiProvider("gemini", server.URL+"/v1beta", "gemini-key", nil)
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/v1beta/interactions/int_2?key=secret&stream=true&last_event_id=evt_1", nil)
		gctx := &core.GatewayContext{
			Ctx:            context.Background(),
			Request:        req,
			RequestType:    core.RequestTypeGeminiInteractions,
			InteractionOp:  core.InteractionOpGet,
			InteractionID:  "int_2",
			IsStream:       true,
			ResponseWriter: rec,
			StartTime:      time.Now().Add(-50 * time.Millisecond),
			Tags:           make(map[string]string),
			OnInteractionCreated: func(id string) {
				t.Fatalf("OnInteractionCreated must not fire on get stream: %s", id)
			},
		}

		if err := p.Invoke(gctx); err != nil {
			t.Fatalf("Invoke: %v", err)
		}
		if gctx.Tags["interaction_terminal_sent"] != "true" {
			t.Fatalf("Tags[interaction_terminal_sent] = %q, want true", gctx.Tags["interaction_terminal_sent"])
		}
		if gctx.Tags["interaction_status"] != "failed" {
			t.Fatalf("Tags[interaction_status] = %q, want failed", gctx.Tags["interaction_status"])
		}
	})

	t.Run("interaction.status_update only marks terminal on terminal status", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)
			_, _ = w.Write([]byte("event: interaction.status_update\ndata: {\"event_type\":\"interaction.status_update\",\"interaction_id\":\"int_3\",\"status\":\"in_progress\"}\n\n"))
			flusher.Flush()
			_, _ = w.Write([]byte("event: interaction.status_update\ndata: {\"event_type\":\"interaction.status_update\",\"interaction_id\":\"int_3\",\"status\":\"cancelled\"}\n\n"))
			flusher.Flush()
		}))
		defer server.Close()

		p := NewGeminiProvider("gemini", server.URL+"/v1beta", "gemini-key", nil)
		rec := httptest.NewRecorder()
		gctx := &core.GatewayContext{
			Ctx:            context.Background(),
			RequestType:    core.RequestTypeGeminiInteractions,
			InteractionOp:  core.InteractionOpGet,
			InteractionID:  "int_3",
			IsStream:       true,
			ResponseWriter: rec,
			StartTime:      time.Now().Add(-50 * time.Millisecond),
			Tags:           make(map[string]string),
		}

		if err := p.Invoke(gctx); err != nil {
			t.Fatalf("Invoke: %v", err)
		}
		if gctx.Tags["interaction_terminal_sent"] != "true" {
			t.Fatalf("Tags[interaction_terminal_sent] = %q, want true", gctx.Tags["interaction_terminal_sent"])
		}
		if gctx.Tags["interaction_status"] != "cancelled" {
			t.Fatalf("Tags[interaction_status] = %q, want cancelled", gctx.Tags["interaction_status"])
		}
	})

	t.Run("create stream preserves first interaction id against subsequent step and event top-level ids", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)
			frames := []string{
				"event: interaction.created\ndata: {\"event_type\":\"interaction.created\",\"id\":\"evt_create_wrapper\",\"interaction\":{\"id\":\"int_1\",\"status\":\"in_progress\"}}\n\n",
				"event: step.start\ndata: {\"event_type\":\"step.start\",\"id\":\"evt_step_1\"}\n\n",
				"event: interaction.completed\ndata: {\"event_type\":\"interaction.completed\",\"id\":\"evt_final\",\"status\":\"completed\"}\n\n",
				"data: [DONE]\n\n",
			}
			for _, f := range frames {
				_, _ = w.Write([]byte(f))
				flusher.Flush()
			}
		}))
		defer server.Close()

		p := NewGeminiProvider("gemini", server.URL+"/v1beta", "gemini-key", nil)
		rec := httptest.NewRecorder()
		var persistedIDs []string
		gctx := &core.GatewayContext{
			Ctx:            context.Background(),
			RequestType:    core.RequestTypeGeminiInteractions,
			InteractionOp:  core.InteractionOpCreate,
			Model:          "gemini-2.5-flash",
			RawBody:        []byte(`{"model":"gemini-2.5-flash","input":"hi","stream":true}`),
			IsStream:       true,
			ResponseWriter: rec,
			StartTime:      time.Now().Add(-50 * time.Millisecond),
			Tags:           make(map[string]string),
			OnInteractionCreated: func(id string) {
				persistedIDs = append(persistedIDs, id)
			},
		}

		if err := p.Invoke(gctx); err != nil {
			t.Fatalf("Invoke: %v", err)
		}
		if !reflect.DeepEqual(persistedIDs, []string{"int_1"}) {
			t.Fatalf("persistedIDs = %v, want [int_1]", persistedIDs)
		}
		if gctx.InteractionID != "int_1" {
			t.Fatalf("InteractionID = %q, want int_1", gctx.InteractionID)
		}
		if gctx.Tags["interaction_id"] != "int_1" {
			t.Fatalf("Tags[interaction_id] = %q, want int_1", gctx.Tags["interaction_id"])
		}
		if gctx.Tags["interaction_terminal_sent"] != "true" {
			t.Fatalf("Tags[interaction_terminal_sent] = %q, want true", gctx.Tags["interaction_terminal_sent"])
		}
	})

	t.Run("create stream skips step top-level id before interaction.created and preserves interaction id", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)
			frames := []string{
				"event: step.start\ndata: {\"event_type\":\"step.start\",\"id\":\"evt_step_0\"}\n\n",
				"event: interaction.created\ndata: {\"event_type\":\"interaction.created\",\"id\":\"int_top_1\",\"status\":\"in_progress\"}\n\n",
				"event: interaction.completed\ndata: {\"event_type\":\"interaction.completed\",\"id\":\"evt_final\",\"status\":\"completed\"}\n\n",
			}
			for _, f := range frames {
				_, _ = w.Write([]byte(f))
				flusher.Flush()
			}
		}))
		defer server.Close()

		p := NewGeminiProvider("gemini", server.URL+"/v1beta", "gemini-key", nil)
		rec := httptest.NewRecorder()
		var persistedIDs []string
		gctx := &core.GatewayContext{
			Ctx:            context.Background(),
			RequestType:    core.RequestTypeGeminiInteractions,
			InteractionOp:  core.InteractionOpCreate,
			Model:          "gemini-2.5-flash",
			RawBody:        []byte(`{"model":"gemini-2.5-flash","input":"hi","stream":true}`),
			IsStream:       true,
			ResponseWriter: rec,
			StartTime:      time.Now().Add(-50 * time.Millisecond),
			Tags:           make(map[string]string),
			OnInteractionCreated: func(id string) {
				persistedIDs = append(persistedIDs, id)
			},
		}

		if err := p.Invoke(gctx); err != nil {
			t.Fatalf("Invoke: %v", err)
		}
		if !reflect.DeepEqual(persistedIDs, []string{"int_top_1"}) {
			t.Fatalf("persistedIDs = %v, want [int_top_1]", persistedIDs)
		}
		if gctx.InteractionID != "int_top_1" {
			t.Fatalf("InteractionID = %q, want int_top_1", gctx.InteractionID)
		}
		if gctx.Tags["interaction_id"] != "int_top_1" {
			t.Fatalf("Tags[interaction_id] = %q, want int_top_1", gctx.Tags["interaction_id"])
		}
	})

	t.Run("control GET and cancel preserve URL InteractionID against payload top-level id", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/v1beta/interactions/int_url":
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("event: step.start\ndata: {\"event_type\":\"step.start\",\"id\":\"evt_other\"}\n\nevent: interaction.completed\ndata: {\"event_type\":\"interaction.completed\",\"id\":\"evt_other_2\",\"status\":\"completed\"}\n\n"))
			case r.Method == http.MethodPost && r.URL.Path == "/v1beta/interactions/int_url/cancel":
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"id":"evt_other","status":"cancelled"}`))
			default:
				http.NotFound(w, r)
			}
		}))
		defer server.Close()

		p := NewGeminiProvider("gemini", server.URL+"/v1beta", "gemini-key", nil)

		rec := httptest.NewRecorder()
		getCtx := &core.GatewayContext{
			Ctx:            context.Background(),
			Request:        httptest.NewRequest(http.MethodGet, "/v1beta/interactions/int_url?stream=true", nil),
			RequestType:    core.RequestTypeGeminiInteractions,
			InteractionOp:  core.InteractionOpGet,
			InteractionID:  "int_url",
			IsStream:       true,
			ResponseWriter: rec,
			StartTime:      time.Now().Add(-50 * time.Millisecond),
			Tags:           make(map[string]string),
			OnInteractionCreated: func(id string) {
				t.Fatalf("OnInteractionCreated must not fire on GET: %s", id)
			},
		}
		if err := p.Invoke(getCtx); err != nil {
			t.Fatalf("GET Invoke: %v", err)
		}
		if getCtx.InteractionID != "int_url" {
			t.Fatalf("GET InteractionID = %q, want int_url", getCtx.InteractionID)
		}
		if getCtx.Tags["interaction_id"] != "int_url" {
			t.Fatalf("GET Tags[interaction_id] = %q, want int_url", getCtx.Tags["interaction_id"])
		}

		cancelCtx := &core.GatewayContext{
			Ctx:           context.Background(),
			RequestType:   core.RequestTypeGeminiInteractions,
			InteractionOp: core.InteractionOpCancel,
			InteractionID: "int_url",
			Tags:          make(map[string]string),
			OnInteractionCreated: func(id string) {
				t.Fatalf("OnInteractionCreated must not fire on cancel: %s", id)
			},
		}
		if err := p.Invoke(cancelCtx); err != nil {
			t.Fatalf("Cancel Invoke: %v", err)
		}
		if cancelCtx.InteractionID != "int_url" {
			t.Fatalf("Cancel InteractionID = %q, want int_url", cancelCtx.InteractionID)
		}
		if cancelCtx.Tags["interaction_id"] != "int_url" {
			t.Fatalf("Cancel Tags[interaction_id] = %q, want int_url", cancelCtx.Tags["interaction_id"])
		}
	})
}
