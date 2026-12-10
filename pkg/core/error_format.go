package core

import (
	"encoding/json"
	"fmt"
	"net/http"
)

// InteractionHTTPError carries an explicit non-retryable HTTP status code for Gemini Interactions rejections.
type InteractionHTTPError struct {
	StatusCode int
	Message    string
}

// NewInteractionHTTPError constructs a non-retryable InteractionHTTPError.
func NewInteractionHTTPError(code int, message string) *InteractionHTTPError {
	return &InteractionHTTPError{
		StatusCode: code,
		Message:    message,
	}
}

func (e *InteractionHTTPError) Error() string {
	if e == nil {
		return ""
	}
	return e.Message
}

func (e *InteractionHTTPError) Code() int {
	if e == nil {
		return 0
	}
	return e.StatusCode
}

func (e *InteractionHTTPError) Retryable() bool {
	return false
}

// ErrorFormatter serializes (httpCode, error) into a protocol-specific body.
type ErrorFormatter interface {
	Format(code int, err error) map[string]interface{}
	FormatSSE(code int, err error) string
}

// ErrorFormatterForRequestType returns the formatter for the request type.
func ErrorFormatterForRequestType(rt RequestType) ErrorFormatter {
	switch rt {
	case RequestTypeMessages:
		return anthropicErrorFormatter{}
	case RequestTypeGeminiInteractions:
		return geminiInteractionsErrorFormatter{}
	default:
		return openaiErrorFormatter{}
	}
}

// ===== OpenAI-style (default, backward compatible) =====

type openaiErrorFormatter struct{}

func (openaiErrorFormatter) Format(code int, err error) map[string]interface{} {
	return map[string]interface{}{
		"error": map[string]interface{}{
			"message": err.Error(),
			"type":    "gateway_error",
			"code":    code,
		},
	}
}

func (openaiErrorFormatter) FormatSSE(code int, err error) string {
	return fmt.Sprintf("data: {\"error\": {\"message\": %q, \"type\": \"upstream_error\"}}\n\n", err.Error())
}

// ===== Anthropic native =====

type anthropicErrorFormatter struct{}

func (anthropicErrorFormatter) Format(code int, err error) map[string]interface{} {
	return map[string]interface{}{
		"type": "error",
		"error": map[string]interface{}{
			"type":    anthropicErrorType(code),
			"message": err.Error(),
		},
	}
}

func (anthropicErrorFormatter) FormatSSE(code int, err error) string {
	return fmt.Sprintf("event: error\ndata: {\"type\": \"error\", \"error\": {\"type\": \"upstream_error\", \"message\": %q}}\n\n", err.Error())
}

func anthropicErrorType(code int) string {
	switch code {
	case http.StatusBadRequest:
		return "invalid_request_error"
	case http.StatusUnauthorized:
		return "authentication_error"
	case http.StatusForbidden:
		return "permission_error"
	case http.StatusNotFound:
		return "not_found_error"
	case http.StatusRequestEntityTooLarge:
		return "request_too_large"
	case http.StatusTooManyRequests:
		return "rate_limit_error"
	case 529:
		return "overloaded_error"
	default:
		if code >= 500 {
			return "api_error"
		}
		return "invalid_request_error"
	}
}

// ===== Gemini Interactions native =====

type geminiInteractionsErrorFormatter struct{}

func (geminiInteractionsErrorFormatter) Format(code int, err error) map[string]interface{} {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	return map[string]interface{}{
		"error": map[string]interface{}{
			"code":    code,
			"message": msg,
			"status":  googleRPCStatus(code),
		},
	}
}

func (geminiInteractionsErrorFormatter) FormatSSE(code int, err error) string {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	type sseErrBody struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Status  string `json:"status"`
	}
	type sseErrPayload struct {
		EventType string     `json:"event_type"`
		Error     sseErrBody `json:"error"`
	}
	status := googleRPCStatus(code)
	data, marshalErr := json.Marshal(sseErrPayload{
		EventType: "error",
		Error: sseErrBody{
			Code:    code,
			Message: msg,
			Status:  status,
		},
	})
	if marshalErr != nil {
		return fmt.Sprintf("event: error\ndata: {\"event_type\":\"error\",\"error\":{\"code\":%d,\"message\":%q,\"status\":%q}}\n\n", code, msg, status)
	}
	return fmt.Sprintf("event: error\ndata: %s\n\n", string(data))
}

func googleRPCStatus(code int) string {
	switch code {
	case http.StatusBadRequest:
		return "INVALID_ARGUMENT"
	case http.StatusUnauthorized:
		return "UNAUTHENTICATED"
	case http.StatusForbidden:
		return "PERMISSION_DENIED"
	case http.StatusNotFound:
		return "NOT_FOUND"
	case http.StatusTooManyRequests:
		return "RESOURCE_EXHAUSTED"
	case http.StatusServiceUnavailable:
		return "UNAVAILABLE"
	default:
		if code >= 500 {
			return "INTERNAL"
		}
		return "INVALID_ARGUMENT"
	}
}
