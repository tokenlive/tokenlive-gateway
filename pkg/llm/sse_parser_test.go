package llm

import (
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/usage"
)

func TestSSEParser_ParseSimpleEvent(t *testing.T) {
	p := NewSSEParser()
	events := p.Feed([]byte("data: {\"id\":\"chatcmpl-1\"}\n\n"))
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if events[0].Data != `{"id":"chatcmpl-1"}` {
		t.Errorf("unexpected data: %s", events[0].Data)
	}
}

func TestSSEParser_ParseMultipleEvents(t *testing.T) {
	p := NewSSEParser()
	input := "data: {\"a\":1}\n\ndata: {\"b\":2}\n\n"
	events := p.Feed([]byte(input))
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}
}

func TestSSEParser_MultiLineData(t *testing.T) {
	p := NewSSEParser()
	input := "data: line1\ndata: line2\n\n"
	events := p.Feed([]byte(input))
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	// Multi-line data concatenated with newline
	if events[0].Data != "line1\nline2" {
		t.Errorf("expected 'line1\\nline2', got '%s'", events[0].Data)
	}
}

func TestSSEParser_DoneSignal(t *testing.T) {
	p := NewSSEParser()
	events := p.Feed([]byte("data: [DONE]\n\n"))
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if !events[0].Done {
		t.Error("expected Done=true for [DONE] event")
	}
}

func TestSSEParser_PreservesProtocolPayloads(t *testing.T) {
	for _, data := range []string{
		`{"usage":{"prompt_tokens":10,"completion_tokens":20}}`,
		`{"type":"message_start","message":{"usage":{"input_tokens":100,"cache_read_input_tokens":40}}}`,
		`{"usageMetadata":{"promptTokenCount":100}}`,
		`{"usage":{"prompt_tokens":"invalid"}}`,
		"not JSON",
	} {
		events := NewSSEParser().Feed([]byte("data: " + data + "\n\n"))
		if len(events) != 1 || events[0].Data != data || events[0].Done {
			t.Fatalf("framing changed protocol payload %q: %+v", data, events)
		}
	}
}

func TestSSEParser_PartialData(t *testing.T) {
	p := NewSSEParser()
	// Feed data in chunks
	events1 := p.Feed([]byte("data: {\"id"))
	if len(events1) != 0 {
		t.Fatalf("expected 0 events from partial feed, got %d", len(events1))
	}
	events2 := p.Feed([]byte("\":\"1\"}\n\n"))
	if len(events2) != 1 {
		t.Fatalf("expected 1 event after completion, got %d", len(events2))
	}
}

func TestSSEParser_SkipEmptyLines(t *testing.T) {
	p := NewSSEParser()
	input := "\n\ndata: test\n\n\n\ndata: test2\n\n"
	events := p.Feed([]byte(input))
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}
}

func TestSSEParser_IgnoreNonDataFields(t *testing.T) {
	p := NewSSEParser()
	input := "event: message\nid: 123\ndata: payload\n\n"
	events := p.Feed([]byte(input))
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if events[0].Data != "payload" {
		t.Errorf("expected 'payload', got '%s'", events[0].Data)
	}
}

func TestSSEParser_CRLF(t *testing.T) {
	p := NewSSEParser()
	input := "data: {\"id\":\"chatcmpl-1\"}\r\n\r\n"
	events := p.Feed([]byte(input))
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if events[0].Data != `{"id":"chatcmpl-1"}` {
		t.Errorf("unexpected data: %s", events[0].Data)
	}

	// 测试跨包分块 CRLF
	p2 := NewSSEParser()
	e1 := p2.Feed([]byte("data: test\r"))
	if len(e1) != 0 {
		t.Fatalf("expected 0 events, got %d", len(e1))
	}
	e2 := p2.Feed([]byte("\n\r\n"))
	if len(e2) != 1 {
		t.Fatalf("expected 1 event, got %d", len(e2))
	}
	if e2[0].Data != "test" {
		t.Errorf("expected 'test', got '%s'", e2[0].Data)
	}
}

func TestSSEParser_CRLFPairSplitAcrossFeedsDoesNotEndEvent(t *testing.T) {
	p := NewSSEParser()

	events := p.Feed([]byte("data: one\r"))
	if len(events) != 0 {
		t.Fatalf("expected no event from partial CRLF line ending, got %d", len(events))
	}

	events = p.Feed([]byte("\ndata: two\r\n\r\n"))
	if len(events) != 1 {
		t.Fatalf("expected one multiline event, got %d: %#v", len(events), events)
	}
	if events[0].Data != "one\ntwo" {
		t.Fatalf("expected joined multiline data, got %q", events[0].Data)
	}
}

func TestSSEParser_PreservesWhitespaceAndIndentation(t *testing.T) {
	p := NewSSEParser()
	// Simulate code patch diff with leading indentation and empty lines
	input := "data:   def hello():\ndata:       print(\"world\")\ndata: \ndata: +    return True\n\n"
	events := p.Feed([]byte(input))
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	expected := "  def hello():\n      print(\"world\")\n\n+    return True"
	if events[0].Data != expected {
		t.Errorf("expected:\n%q\ngot:\n%q", expected, events[0].Data)
	}
}

func TestSSEParser_CapturesEventHeader(t *testing.T) {
	p := NewSSEParser()
	events := p.Feed([]byte("event: interaction.completed\ndata: {\"status\":\"completed\"}\n\n"))
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if events[0].Event != "interaction.completed" {
		t.Fatalf("Event = %q, want %q", events[0].Event, "interaction.completed")
	}
	if events[0].Data != `{"status":"completed"}` {
		t.Fatalf("Data = %q", events[0].Data)
	}
	if events[0].Done {
		t.Fatal("expected Done=false")
	}
}

func TestSSEInterceptWriter_WithEventObserver(t *testing.T) {
	rec := httptest.NewRecorder()
	gctx := &core.GatewayContext{
		Ctx:            t.Context(),
		ResponseWriter: rec,
		StartTime:      time.Now(),
		IsStream:       true,
		RequestType:    core.RequestTypeGeminiInteractions,
		SelectedEndpoint: &core.Endpoint{
			ProviderProtocol: "gemini",
		},
	}

	var observed []SSEEvent
	w := NewSSEInterceptWriter(gctx,
		WithTokenExtractor(usage.GeminiInteractions),
		WithEventObserver(func(ev SSEEvent) {
			observed = append(observed, ev)
		}),
	)

	chunk1 := "event: interaction.created\ndata: {\"event_type\":\"interaction.created\",\"interaction\":{\"id\":\"int_1\"}}\n\n"
	chunk2 := "event: step.delta\ndata: {\"event_type\":\"step.delta\",\"delta\":{\"type\":\"text\",\"text\":\"Hi\"}}\n\n"
	chunk3 := "data: [DONE]\n\n"

	for _, c := range []string{chunk1, chunk2, chunk3} {
		if _, err := w.Write([]byte(c)); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}

	want := []SSEEvent{
		{Event: "interaction.created", Data: `{"event_type":"interaction.created","interaction":{"id":"int_1"}}`},
		{Event: "step.delta", Data: `{"event_type":"step.delta","delta":{"type":"text","text":"Hi"}}`},
		{Data: "[DONE]", Done: true},
	}
	if !reflect.DeepEqual(observed, want) {
		t.Fatalf("observed events = %#v, want %#v", observed, want)
	}
}

func TestExtractContentLength_GeminiInteractionsStepDelta(t *testing.T) {
	if got := ExtractContentLength("gemini", `{"event_type":"step.delta","delta":{"type":"text","text":"Hello"}}`); got != 5 {
		t.Fatalf("step.delta text len = %d, want 5", got)
	}
	if got := ExtractContentLength("gemini", `{"event_type":"step.delta","delta":{"text":"World!"}}`); got != 6 {
		t.Fatalf("step.delta text without type len = %d, want 6", got)
	}
	if got := ExtractContentLength("gemini", `{"event_type":"step.delta","delta":{"type":"thought_signature","signature":"opaque"}}`); got != 0 {
		t.Fatalf("thought_signature without text len = %d, want 0", got)
	}
	if got := ExtractContentLength("gemini", `{"candidates":[{"content":{"parts":[{"text":"Hel"},{"text":"lo"}]}}]}`); got != 5 {
		t.Fatalf("legacy candidates len = %d, want 5", got)
	}
}
