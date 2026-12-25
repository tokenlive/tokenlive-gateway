package core

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// StreamErrorMeta carries protocol-specific metadata needed to encode committed SSE tail errors.
type StreamErrorMeta struct {
	ResponseID    string
	ResponseModel string
	FallbackModel string
}

func streamErrorMetaFromContext(gctx *GatewayContext) StreamErrorMeta {
	if gctx == nil {
		return StreamErrorMeta{}
	}
	return StreamErrorMeta{
		ResponseID:    gctx.Delivery.ResponseID,
		ResponseModel: gctx.Delivery.ResponseModel,
		FallbackModel: gctx.Model,
	}
}

func errorMessage(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// EncodeErrorJSON marshals a non-stream JSON error envelope matching the protocol of rt.
func EncodeErrorJSON(rt RequestType, code int, err error) ([]byte, error) {
	msg := errorMessage(err)
	switch rt {
	case RequestTypeMessages:
		type anthropicErr struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		}
		return json.Marshal(struct {
			Type  string       `json:"type"`
			Error anthropicErr `json:"error"`
		}{
			Type: "error",
			Error: anthropicErr{
				Type:    anthropicErrorType(code),
				Message: msg,
			},
		})
	case RequestTypeGeminiGenerateContent, RequestTypeGeminiInteractions:
		type googleErr struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
			Status  string `json:"status"`
		}
		return json.Marshal(struct {
			Error googleErr `json:"error"`
		}{
			Error: googleErr{
				Code:    code,
				Message: msg,
				Status:  googleRPCStatus(code),
			},
		})
	default:
		type openaiErr struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    int    `json:"code"`
		}
		return json.Marshal(struct {
			Error openaiErr `json:"error"`
		}{
			Error: openaiErr{
				Message: msg,
				Type:    "gateway_error",
				Code:    code,
			},
		})
	}
}

// FormatSSEError encodes a committed-stream tail error frame matching the protocol of rt.
// All JSON payloads are serialized via json.Marshal so control characters remain valid RFC 8259 JSON.
func FormatSSEError(rt RequestType, code int, err error, meta StreamErrorMeta) string {
	msg := errorMessage(err)
	switch rt {
	case RequestTypeResponses:
		respID := meta.ResponseID
		if respID == "" {
			respID = "resp_err_interrupted"
		}
		modelName := meta.ResponseModel
		if modelName == "" {
			modelName = meta.FallbackModel
		}
		type responseErr struct {
			Message string `json:"message"`
			Type    string `json:"type"`
		}
		type responseBody struct {
			ID        string      `json:"id"`
			Object    string      `json:"object"`
			CreatedAt int64       `json:"created_at"`
			Status    string      `json:"status"`
			Model     string      `json:"model"`
			Error     responseErr `json:"error"`
		}
		body := responseBody{
			ID:        respID,
			Object:    "response",
			CreatedAt: time.Now().Unix(),
			Status:    "failed",
			Model:     modelName,
			Error: responseErr{
				Message: msg,
				Type:    "upstream_error",
			},
		}
		payload := struct {
			Type     string       `json:"type"`
			Response responseBody `json:"response"`
		}{
			Type:     "response.done",
			Response: body,
		}
		doneData, _ := json.Marshal(payload)
		payload.Type = "response.completed"
		completedData, _ := json.Marshal(payload)
		return fmt.Sprintf("event: response.done\ndata: %s\n\nevent: response.completed\ndata: %s\n\n", doneData, completedData)

	case RequestTypeMessages:
		type anthropicErr struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		}
		data, _ := json.Marshal(struct {
			Type  string       `json:"type"`
			Error anthropicErr `json:"error"`
		}{
			Type: "error",
			Error: anthropicErr{
				Type:    "upstream_error",
				Message: msg,
			},
		})
		return fmt.Sprintf("event: error\ndata: %s\n\n", data)

	case RequestTypeGeminiGenerateContent:
		type googleErr struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
			Status  string `json:"status"`
		}
		data, _ := json.Marshal(struct {
			Error googleErr `json:"error"`
		}{
			Error: googleErr{
				Code:    code,
				Message: msg,
				Status:  googleRPCStatus(code),
			},
		})
		return fmt.Sprintf("data: %s\n\n", data)

	case RequestTypeGeminiInteractions:
		type sseErrBody struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
			Status  string `json:"status"`
		}
		data, _ := json.Marshal(struct {
			EventType string     `json:"event_type"`
			Error     sseErrBody `json:"error"`
		}{
			EventType: "error",
			Error: sseErrBody{
				Code:    code,
				Message: msg,
				Status:  googleRPCStatus(code),
			},
		})
		return fmt.Sprintf("event: error\ndata: %s\n\n", data)

	default:
		type openaiSSEErr struct {
			Message string `json:"message"`
			Type    string `json:"type"`
		}
		data, _ := json.Marshal(struct {
			Error openaiSSEErr `json:"error"`
		}{
			Error: openaiSSEErr{
				Message: msg,
				Type:    "upstream_error",
			},
		})
		return fmt.Sprintf("data: %s\n\n", data)
	}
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
