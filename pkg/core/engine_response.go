package core

import (
	"encoding/json"
	"fmt"
	"net/http"
)

// writeError writes a JSON error response.
func (e *Engine) writeError(w http.ResponseWriter, code int, err error, gctx *GatewayContext) {
	if code == 0 {
		code = HTTPStatusCode(err)
	}
	bypassDegrade := ShouldBypassDegrade(err)
	if err != nil && bypassDegrade {
		if c := HTTPStatusCode(err); c >= 400 && c < 600 {
			code = c
		}
	}
	if code == 0 || (err != nil && code == http.StatusOK) {
		code = http.StatusInternalServerError
	}

	if !bypassDegrade && gctx != nil && gctx.Policy != nil && len(gctx.Policy.CircuitBreakPolicies) > 0 {
		// Dynamic circuit breaker degrade response config.
		degrade := gctx.Policy.CircuitBreakPolicies[0].DegradeConfig
		if degrade != nil && degrade.ResponseBody != "" {
			w.Header().Set("Content-Type", "application/json")
			if degrade.ResponseCode > 0 {
				w.WriteHeader(degrade.ResponseCode)
			} else {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			_, _ = w.Write([]byte(degrade.ResponseBody))
			return
		}
	}

	var rt RequestType
	if gctx != nil {
		rt = gctx.RequestType
	}
	data, marshalErr := EncodeErrorJSON(rt, code, err)
	if marshalErr != nil {
		data = []byte(`{"error":{"message":"internal error","type":"gateway_error","code":500}}`)
		code = http.StatusInternalServerError
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(data)
}

// writeJSON writes a JSON response, forcing Content-Length header for transfer integrity.
func (e *Engine) writeJSON(w http.ResponseWriter, v interface{}) {
	data, err := json.Marshal(v)
	if err != nil {
		e.writeError(w, http.StatusInternalServerError, err, nil)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

// writeNonStreamResponse writes the non-streaming response body and headers.
func (e *Engine) writeNonStreamResponse(w http.ResponseWriter, gctx *GatewayContext) {
	if gctx.Response != nil {
		e.writeJSON(w, gctx.Response)
		return
	}
	if gctx.UpstreamResponse != nil && gctx.UpstreamResponse.StatusCode == http.StatusNoContent {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if gctx.UpstreamBody != nil {
		statusCode := http.StatusOK
		if gctx.UpstreamResponse != nil && gctx.UpstreamResponse.StatusCode >= 200 && gctx.UpstreamResponse.StatusCode < 300 {
			statusCode = gctx.UpstreamResponse.StatusCode
		}
		if len(gctx.UpstreamBody) > 0 {
			w.Header().Set("Content-Type", "application/json")
		}
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(gctx.UpstreamBody)))
		w.WriteHeader(statusCode)
		if len(gctx.UpstreamBody) > 0 {
			_, _ = w.Write(gctx.UpstreamBody)
		}
	}
}

// getInboundFilter retrieves an InboundFilter from the registry.
func (e *Engine) getInboundFilter(name string) (InboundFilter, bool) {
	f, ok := e.filterRegistry[name]
	if !ok {
		return nil, false
	}
	inf, ok := f.(InboundFilter)
	return inf, ok
}

// getOutboundFilter retrieves an OutboundFilter from the registry.
func (e *Engine) getOutboundFilter(name string) (OutboundFilter, bool) {
	f, ok := e.filterRegistry[name]
	if !ok {
		return nil, false
	}
	outf, ok := f.(OutboundFilter)
	return outf, ok
}
