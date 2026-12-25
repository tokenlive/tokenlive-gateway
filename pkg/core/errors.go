package core

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
)

// StatusClientClosedRequest is the non-standard HTTP status recorded for downstream client disconnects.
const StatusClientClosedRequest = 499

// ErrorKind classifies gateway failures at the domain seam.
type ErrorKind uint8

const (
	ErrorKindInternal ErrorKind = iota
	ErrorKindClient
	ErrorKindUpstream
)

// GatewayError is the single structured error carrier across upstream, inbound, invoker, engine, and access logs.
type GatewayError struct {
	Kind          ErrorKind
	StatusCode    int
	Message       string
	Body          []byte
	Sensitive     bool
	NonRetryable  bool
	BypassDegrade bool
	Cause         error
}

// NewClientError builds a non-retryable client rejection that bypasses circuit-breaker degradation.
func NewClientError(code int, message string) *GatewayError {
	return &GatewayError{
		Kind:          ErrorKindClient,
		StatusCode:    code,
		Message:       message,
		NonRetryable:  true,
		BypassDegrade: true,
	}
}

// NewUpstreamError builds a structured upstream non-2xx HTTP error preserving legacy Error() formatting.
func NewUpstreamError(code int, body []byte, sensitive bool) *GatewayError {
	return &GatewayError{
		Kind:       ErrorKindUpstream,
		StatusCode: code,
		Body:       bytes.Clone(body),
		Sensitive:  sensitive,
	}
}

// NewGatewayError builds an internal/infrastructure gateway error that remains eligible for degradation.
func NewGatewayError(code int, message string) *GatewayError {
	return &GatewayError{
		Kind:       ErrorKindInternal,
		StatusCode: code,
		Message:    message,
	}
}

// NewInteractionHTTPError constructs a non-retryable Gemini Interactions error that bypasses degradation.
func NewInteractionHTTPError(code int, message string) *GatewayError {
	kind := ErrorKindClient
	if code >= http.StatusInternalServerError {
		kind = ErrorKindInternal
	}
	return &GatewayError{
		Kind:          kind,
		StatusCode:    code,
		Message:       message,
		NonRetryable:  true,
		BypassDegrade: true,
	}
}

func (e *GatewayError) Error() string {
	if e == nil {
		return ""
	}
	if e.Kind == ErrorKindUpstream && e.Message == "" {
		if e.Sensitive {
			return fmt.Sprintf("upstream error: status %d", e.StatusCode)
		}
		return fmt.Sprintf("upstream error: status %d, body: %s", e.StatusCode, string(e.Body))
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return http.StatusText(e.StatusCode)
}

func (e *GatewayError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

func (e *GatewayError) HTTPStatus() int {
	if e == nil {
		return 0
	}
	return e.StatusCode
}

func (e *GatewayError) Code() int {
	return e.HTTPStatus()
}

func (e *GatewayError) Retryable() bool {
	if e == nil {
		return true
	}
	return !e.NonRetryable && e.Kind != ErrorKindClient
}

func (e *GatewayError) ShouldBypassDegrade() bool {
	if e == nil {
		return false
	}
	return e.BypassDegrade || e.Kind == ErrorKindClient
}

// WithUpstreamBody returns a shallow copy carrying a translated upstream error body.
func (e *GatewayError) WithUpstreamBody(body []byte) *GatewayError {
	if e == nil {
		return nil
	}
	cp := *e
	cp.Body = bytes.Clone(body)
	cp.Message = ""
	return &cp
}

// HTTPStatusCode is the single classification source mapping any error to its HTTP status code.
func HTTPStatusCode(err error) int {
	if err == nil {
		return http.StatusOK
	}
	if errors.Is(err, ErrClientDisconnected) {
		return StatusClientClosedRequest
	}
	var httpCoder interface{ HTTPStatus() int }
	if errors.As(err, &httpCoder) {
		if code := httpCoder.HTTPStatus(); code >= 400 && code < 600 {
			return code
		}
	}
	var legacyCoder interface{ Code() int }
	if errors.As(err, &legacyCoder) {
		if code := legacyCoder.Code(); code >= 400 && code < 600 {
			return code
		}
	}
	if errors.Is(err, ErrNoAvailableEndpoint) || errors.Is(err, ErrFatalNoAvailableEndpoint) {
		return http.StatusServiceUnavailable
	}
	return http.StatusInternalServerError
}

// ShouldBypassDegrade reports whether err is a client/local rejection that must not be masked by DegradeConfig.
func ShouldBypassDegrade(err error) bool {
	if err == nil {
		return false
	}
	var bypasser interface{ ShouldBypassDegrade() bool }
	return errors.As(err, &bypasser) && bypasser.ShouldBypassDegrade()
}
