package core

import (
	"testing"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/usage"
)

func TestEndpointSupportsRequestType_ProtocolAwareFallback(t *testing.T) {
	tests := []struct {
		name     string
		protocol string
		declared []RequestType
		request  RequestType
		want     bool
	}{
		{
			name:     "anthropic endpoint can serve messages even when model declares chat",
			protocol: string(ProtocolAnthropic),
			declared: []RequestType{
				RequestTypeChatCompletion,
			},
			request: RequestTypeMessages,
			want:    true,
		},
		{
			name:     "anthropic endpoint cannot serve chat completion without a chat invoker",
			protocol: string(ProtocolAnthropic),
			declared: []RequestType{
				RequestTypeChatCompletion,
			},
			request: RequestTypeChatCompletion,
			want:    false,
		},
		{
			name:     "openai endpoint can translate messages when model declares chat",
			protocol: string(ProtocolOpenAI),
			declared: []RequestType{
				RequestTypeChatCompletion,
			},
			request: RequestTypeMessages,
			want:    true,
		},
		{
			name:     "openai endpoint can serve image generation when declared",
			protocol: string(ProtocolOpenAI),
			declared: []RequestType{
				RequestTypeImageGeneration,
			},
			request: RequestTypeImageGeneration,
			want:    true,
		},
		{
			name:     "gemini endpoint can serve native generate content",
			protocol: string(ProtocolGemini),
			declared: []RequestType{
				RequestTypeGeminiGenerateContent,
			},
			request: RequestTypeGeminiGenerateContent,
			want:    true,
		},
		{
			name:     "gemini endpoint cannot serve chat completion before protocol conversion exists",
			protocol: string(ProtocolGemini),
			declared: []RequestType{
				RequestTypeGeminiGenerateContent,
			},
			request: RequestTypeChatCompletion,
			want:    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ep := &Endpoint{
				ProviderProtocol: tt.protocol,
				RequestTypes:     tt.declared,
			}
			if got := ep.SupportsRequestType(tt.request); got != tt.want {
				t.Fatalf("SupportsRequestType(%s) = %v, want %v", tt.request, got, tt.want)
			}
		})
	}
}

func TestGatewayContext_ObserveUsageSetsUsageObserved(t *testing.T) {
	gctx := &GatewayContext{InputTokens: 99}

	gctx.ObserveUsage(usage.GeminiInteractions(`{"status":"in_progress"}`))
	if gctx.UsageObserved {
		t.Fatal("expected UsageObserved == false for empty usage observation")
	}
	if gctx.InputTokens != 99 {
		t.Fatalf("expected InputTokens == 99 unchanged, got %d", gctx.InputTokens)
	}

	gctx.ObserveUsage(usage.GeminiInteractions("not-json"))
	if gctx.UsageObserved {
		t.Fatal("expected UsageObserved == false for invalid JSON observation")
	}
	if gctx.InputTokens != 99 {
		t.Fatalf("expected InputTokens == 99 unchanged after invalid JSON, got %d", gctx.InputTokens)
	}

	gctx.ObserveUsage(usage.GeminiInteractions(`{"usage":{"total_input_tokens":10,"total_output_tokens":5}}`))
	if !gctx.UsageObserved {
		t.Fatal("expected UsageObserved == true after valid usage observation")
	}
	if gctx.InputTokens != 10 || gctx.OutputTokens != 5 {
		t.Fatalf("expected (10, 5), got (%d, %d)", gctx.InputTokens, gctx.OutputTokens)
	}

	// Subsequent empty frame must not clear UsageObserved.
	gctx.ObserveUsage(usage.GeminiInteractions(`{}`))
	if !gctx.UsageObserved {
		t.Fatal("expected UsageObserved to remain true after empty frame")
	}

	gctx.ResetAttempt()
	if gctx.UsageObserved {
		t.Fatal("expected UsageObserved == false after ResetAttempt")
	}
	if gctx.InputTokens != 0 || gctx.OutputTokens != 0 || gctx.CachedTokens != 0 || gctx.CacheCreationTokens != 0 {
		t.Fatalf("expected zeroed tokens after ResetAttempt, got (%d, %d, %d, %d)",
			gctx.InputTokens, gctx.OutputTokens, gctx.CachedTokens, gctx.CacheCreationTokens)
	}
}

func TestEndpoint_SupportsRequestType_GeminiInteractionsCompat(t *testing.T) {
	tests := []struct {
		name     string
		protocol string
		declared []RequestType
		request  RequestType
		want     bool
	}{
		{
			name:     "gemini generate_content endpoint supports interactions via backward compatibility",
			protocol: string(ProtocolGemini),
			declared: []RequestType{RequestTypeGeminiGenerateContent},
			request:  RequestTypeGeminiInteractions,
			want:     true,
		},
		{
			name:     "gemini interactions-only endpoint supports interactions",
			protocol: string(ProtocolGemini),
			declared: []RequestType{RequestTypeGeminiInteractions},
			request:  RequestTypeGeminiInteractions,
			want:     true,
		},
		{
			name:     "gemini interactions-only endpoint rejects generate_content",
			protocol: string(ProtocolGemini),
			declared: []RequestType{RequestTypeGeminiInteractions},
			request:  RequestTypeGeminiGenerateContent,
			want:     false,
		},
		{
			name:     "openai chat endpoint rejects gemini_interactions",
			protocol: string(ProtocolOpenAI),
			declared: []RequestType{RequestTypeChatCompletion},
			request:  RequestTypeGeminiInteractions,
			want:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ep := &Endpoint{
				ProviderProtocol: tt.protocol,
				RequestTypes:     tt.declared,
			}
			if got := ep.SupportsRequestType(tt.request); got != tt.want {
				t.Fatalf("SupportsRequestType(%s) = %v, want %v", tt.request, got, tt.want)
			}
		})
	}
}

func TestGatewayContext_ResetAttempt_InteractionFields(t *testing.T) {
	storeFalse := false
	callbackCalled := false
	gctx := &GatewayContext{
		RequestType:                RequestTypeGeminiInteractions,
		InteractionOp:              InteractionOpCreate,
		InteractionID:              "int_partial",
		PreviousInteractionID:      "int_prev",
		InteractionStore:           &storeFalse,
		InteractionBackground:      true,
		InteractionBindingTTL:      time.Hour,
		PinnedEndpointID:           "ep-1",
		PinnedProviderCode:         "google",
		PinnedUpstreamKeyHash:      "keyhash",
		PinEndpointRequired:        true,
		PreviousInteractionUnbound: true,
		InteractionUsageSettled:    true,
		OnInteractionCreated:       func(string) { callbackCalled = true },
		UsageObserved:              true,
		Delivery: DeliveryState{
			Completed:     true,
			ResponseID:    "resp_1",
			ResponseModel: "m1",
		},
		Tags: map[string]string{
			"interaction_id":     "int_partial",
			"interaction_status": "completed",
			"custom_tag":         "keep-me",
		},
	}

	gctx.ResetAttempt()

	if gctx.UsageObserved {
		t.Fatal("expected UsageObserved == false after ResetAttempt")
	}
	if gctx.Delivery != (DeliveryState{}) {
		t.Fatalf("expected Delivery cleared after ResetAttempt, got %+v", gctx.Delivery)
	}
	if gctx.InteractionID != "" {
		t.Fatalf("expected InteractionID cleared for create op on ResetAttempt, got %q", gctx.InteractionID)
	}
	for _, k := range []string{"interaction_id", "interaction_status"} {
		if _, ok := gctx.Tags[k]; ok {
			t.Fatalf("expected per-attempt tag %q cleared", k)
		}
	}
	if gctx.Tags["custom_tag"] != "keep-me" {
		t.Fatalf("expected non-attempt tag preserved, got %q", gctx.Tags["custom_tag"])
	}
	if gctx.InteractionOp != InteractionOpCreate ||
		gctx.PreviousInteractionID != "int_prev" ||
		gctx.InteractionStore == nil || *gctx.InteractionStore != false ||
		!gctx.InteractionBackground ||
		gctx.InteractionBindingTTL != time.Hour ||
		gctx.PinnedEndpointID != "ep-1" ||
		gctx.PinnedProviderCode != "google" ||
		gctx.PinnedUpstreamKeyHash != "keyhash" ||
		!gctx.PinEndpointRequired ||
		!gctx.PreviousInteractionUnbound ||
		!gctx.InteractionUsageSettled ||
		gctx.OnInteractionCreated == nil {
		t.Fatal("expected per-request interaction fields preserved across ResetAttempt")
	}
	gctx.OnInteractionCreated("x")
	if !callbackCalled {
		t.Fatal("expected OnInteractionCreated callback preserved")
	}

	for _, op := range []InteractionOp{InteractionOpGet, InteractionOpCancel, InteractionOpDelete} {
		ctrlCtx := &GatewayContext{
			RequestType:   RequestTypeGeminiInteractions,
			InteractionOp: op,
			InteractionID: "int_url_1",
			UsageObserved: true,
			Delivery: DeliveryState{
				Completed: true,
			},
		}
		ctrlCtx.ResetAttempt()
		if ctrlCtx.InteractionID != "int_url_1" {
			t.Fatalf("op=%s: expected URL-sourced InteractionID preserved, got %q", op, ctrlCtx.InteractionID)
		}
		if ctrlCtx.UsageObserved {
			t.Fatalf("op=%s: expected UsageObserved cleared", op)
		}
		if ctrlCtx.Delivery.Completed {
			t.Fatalf("op=%s: expected Delivery.Completed cleared", op)
		}
	}
}
