package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"

	"github.com/tokenlive/tokenlive-gateway/pkg/usage"
)

var (
	wsTempCounter int64
	wsTempMu      sync.Mutex
)

func generateTempID() string {
	wsTempMu.Lock()
	defer wsTempMu.Unlock()
	wsTempCounter++
	return fmt.Sprintf("temp_turn_%d_%d", time.Now().UnixNano(), wsTempCounter)
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

type wsDisconnectSource uint8

const (
	wsDisconnectClient wsDisconnectSource = iota + 1
	wsDisconnectUpstream
)

type wsDisconnectEvent struct {
	source wsDisconnectSource
	err    error
}

// HandleWebSocketRequest handles the WebSocket bidirectional streaming Responses protocol.
func (e *Engine) HandleWebSocketRequest(w http.ResponseWriter, r *http.Request) {
	// 1. Initialize handshake context and identity metadata
	gctx := AcquireContext(w, r)
	defer ReleaseContext(gctx)

	gctx.RequestType = RequestTypeResponses
	gctx.IsStream = true
	populateRequestIdentity(gctx)

	modelName := r.URL.Query().Get("model")
	if modelName == "" {
		e.logger.Error("ws handshake failed: missing model query parameter")
		e.writeError(w, http.StatusBadRequest, NewClientError(http.StatusBadRequest, "missing model query parameter"), gctx)
		return
	}
	gctx.Model = modelName
	gctx.OriginalModel = modelName

	// Resolve model alias to match HTTP Entrypoint behavior
	if e.aliasService != nil {
		resolved, err := e.aliasService.Resolve(gctx.Ctx, gctx.Model)
		if err != nil {
			e.logger.Error("alias resolution failed in ws handshake", zap.Error(err))
			e.writeError(w, http.StatusBadGateway, fmt.Errorf("alias resolution error: %w", err), gctx)
			return
		}
		gctx.Model = resolved
	}

	// Match pipeline
	pipe := e.matchPipeline(gctx.RequestType)
	if pipe == nil {
		e.logger.Error("no pipeline matched for responses ws", zap.String("model", gctx.Model))
		e.writeError(w, http.StatusInternalServerError, fmt.Errorf("no pipeline matched for request type: %s", gctx.RequestType), gctx)
		return
	}

	// Resolve policy
	if e.policyProvider != nil {
		policy, err := e.policyProvider.GetPolicy(gctx.Ctx, gctx.Tenant, gctx.UserID, gctx.Model)
		if err != nil {
			e.logger.Error("policy resolution failed in ws handshake", zap.Error(err))
			e.writeError(w, http.StatusForbidden, fmt.Errorf("policy resolution error: %w", err), gctx)
			return
		}
		gctx.Policy = policy
	}

	// Execute auth filter
	for _, f := range pipe.InboundFilters {
		if f.Name() == "auth" {
			if err := f.OnRequest(gctx); err != nil {
				e.logger.Error("auth filter rejected ws handshake", zap.Error(err))
				e.writeError(w, HTTPStatusCode(err), err, gctx)
				return
			}
		}
	}

	// 2. Route, select endpoint, observe breaker/latency, and dial upstream (supports handshake retry)
	upstreamConn, selectedEp, err := e.selectEndpointAndConnect(gctx, pipe)
	if err != nil {
		if errors.Is(err, ErrClientDisconnected) {
			return
		}
		e.logger.Error("failed to connect to upstream ws", zap.Error(err))
		status := http.StatusBadGateway
		if errors.Is(err, ErrNoAvailableEndpoint) {
			status = http.StatusServiceUnavailable
		} else if c := HTTPStatusCode(err); c != http.StatusInternalServerError {
			status = c
		}
		e.writeError(w, status, err, gctx)
		return
	}

	// 3. Upgrade client connection
	clientConn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		upstreamConn.Close()
		e.logger.Error("client websocket upgrade failed", zap.Error(err))
		return
	}

	// 4. Wrap concurrent-safe connections and initialize tracker
	safeClient := NewSafeWebSocketConn(clientConn)
	safeUpstream := NewSafeWebSocketConn(upstreamConn)
	tracker := NewWSSessionTracker()

	e.logger.Info("responses ws session established",
		zap.String("model", gctx.Model),
		zap.String("tenant", gctx.Tenant),
		zap.String("user_id", gctx.UserID),
		zap.String("endpoint", selectedEp.ID),
	)

	// Bidirectional passthrough lifecycle control
	sessionCtx, cancel := context.WithCancel(gctx.Ctx)
	defer cancel()

	errChan := make(chan wsDisconnectEvent, 2)
	var pumpWG sync.WaitGroup
	pumpWG.Add(2)

	// Goroutine 1: Client -> Upstream
	go func() {
		defer pumpWG.Done()
		defer func() {
			if r := recover(); r != nil {
				e.logger.Error("panic in client to upstream goroutine", zap.Any("panic", r))
			}
		}()
		for {
			select {
			case <-sessionCtx.Done():
				return
			default:
				msgType, payload, err := safeClient.ReadMessage()
				if err != nil {
					errChan <- wsDisconnectEvent{source: wsDisconnectClient, err: fmt.Errorf("read client: %w", err)}
					return
				}

				// Intercept and audit client frames (primarily response.create)
				intercepted, err := e.handleClientEvent(payload, gctx, pipe, tracker)
				if err != nil {
					// Intercept error sent directly to client; not forwarded to upstream
					errEvent := map[string]interface{}{
						"type": "error",
						"error": map[string]interface{}{
							"type":    "invalid_request_error",
							"message": err.Error(),
						},
					}
					if data, errBytes := json.Marshal(errEvent); errBytes == nil {
						_ = safeClient.WriteMessage(websocket.TextMessage, data)
					}
					continue
				}

				if !intercepted {
					err = safeUpstream.WriteMessage(msgType, payload)
					if err != nil {
						errChan <- wsDisconnectEvent{source: wsDisconnectUpstream, err: fmt.Errorf("write upstream: %w", err)}
						return
					}
				}
			}
		}
	}()

	// Goroutine 2: Upstream -> Client
	go func() {
		defer pumpWG.Done()
		defer func() {
			if r := recover(); r != nil {
				e.logger.Error("panic in upstream to client goroutine", zap.Any("panic", r))
			}
		}()
		for {
			select {
			case <-sessionCtx.Done():
				return
			default:
				msgType, payload, err := safeUpstream.ReadMessage()
				if err != nil {
					errChan <- wsDisconnectEvent{source: wsDisconnectUpstream, err: fmt.Errorf("read upstream: %w", err)}
					return
				}

				// Intercept and audit upstream frames
				e.handleUpstreamEvent(payload, tracker, pipe)

				err = safeClient.WriteMessage(msgType, payload)
				if err != nil {
					errChan <- wsDisconnectEvent{source: wsDisconnectClient, err: fmt.Errorf("write client: %w", err)}
					return
				}
			}
		}
	}()

	// Block until connection closes or request context finishes
	var disconnect wsDisconnectEvent
	select {
	case disconnect = <-errChan:
		e.logger.Warn("responses ws session terminated",
			zap.Uint8("source", uint8(disconnect.source)),
			zap.Error(disconnect.err),
		)
	case <-gctx.Ctx.Done():
		disconnect = wsDisconnectEvent{source: wsDisconnectClient, err: gctx.Ctx.Err()}
		e.logger.Info("responses ws session context done")
	}

	// 5. Close both connections and wait for both pumps to exit before touching/releasing turns
	cancel()
	safeClient.Close()
	safeUpstream.Close()
	pumpWG.Wait()

	// 6. Settle unsettled turns using the true disconnect classification
	unsettledTurns := tracker.GetUnsettledTurns()
	if disconnect.source == wsDisconnectUpstream && len(unsettledTurns) > 0 && e.cbManager != nil && selectedEp != nil {
		e.cbManager.RecordFailure(gctx, selectedEp, disconnect.err)
	}
	for _, turn := range unsettledTurns {
		if turn.Gctx == nil {
			continue
		}
		turn.Gctx.IsStream = true
		if disconnect.source == wsDisconnectClient {
			turn.Gctx.Err = fmt.Errorf("%w: %w", ErrClientDisconnected, disconnect.err)
			e.logger.Info("settling unsettled ws turn due to client disconnect",
				zap.String("response_id", turn.ResponseID),
				zap.Int("transmitted_chars", turn.Gctx.TransmittedChars),
			)
		} else {
			turn.Gctx.Err = fmt.Errorf("upstream websocket disconnected: %w", disconnect.err)
			e.logger.Warn("settling unsettled ws turn due to upstream disconnect",
				zap.String("response_id", turn.ResponseID),
				zap.Int("transmitted_chars", turn.Gctx.TransmittedChars),
				zap.Error(disconnect.err),
			)
		}
		e.runOutboundFiltersForTurn(turn.Gctx, pipe)
		ReleaseContext(turn.Gctx)
	}
}

func (e *Engine) runOutboundFiltersForTurn(turnCtx *GatewayContext, pipe *Pipeline) {
	for _, f := range pipe.OutboundFilters {
		if ferr := f.OnResponse(turnCtx); ferr != nil {
			turnCtx.Logger(e.logger).Error("outbound filter error",
				zap.String("filter", f.Name()),
				zap.Error(ferr),
			)
			if e.compQueue != nil && pipe.CriticalOutboundFilters[f.Name()] {
				e.enqueueCompensation(turnCtx, f.Name(), ferr)
			}
		}
	}
}

// selectEndpointAndConnect routes, load-balances, acquires circuit-breaker permits, records latency,
// and dials upstream (including handshake retry).
func (e *Engine) selectEndpointAndConnect(gctx *GatewayContext, pipe *Pipeline) (*websocket.Conn, *Endpoint, error) {
	if e.discovery == nil {
		if gctx.Model != "" {
			return nil, nil, fmt.Errorf("%w for model: %s", ErrNoAvailableEndpoint, gctx.Model)
		}
		return nil, nil, ErrNoAvailableEndpoint
	}

	routerNames := []string{"capability", "circuit_breaker"}
	lbStrategy := "round_robin"

	e.mu.RLock()
	if e.config != nil && e.config.Pipelines != nil {
		if pipeCfg, exists := e.config.Pipelines[pipe.Name]; exists {
			if len(pipeCfg.Invoker.Routers) > 0 {
				routerNames = pipeCfg.Invoker.Routers
			}
			if pipeCfg.Invoker.LoadBalancer != "" {
				lbStrategy = pipeCfg.Invoker.LoadBalancer
			}
		}
	}
	e.mu.RUnlock()

	// Max retry count
	maxRetries := 2
	if gctx.Policy != nil && gctx.Policy.InvocationPolicy != nil && gctx.Policy.InvocationPolicy.RetryPolicy != nil {
		maxRetries = gctx.Policy.InvocationPolicy.RetryPolicy.Retry
	}

	routers := e.resolveRouters(routerNames)
	excluded := make(map[string]bool)
	var lastErr error

	for attempt := 0; attempt <= maxRetries; attempt++ {
		if gctx.IsClientCanceled() {
			return nil, nil, fmt.Errorf("%w: %w", ErrClientDisconnected, gctx.Request.Context().Err())
		}

		gctx.ResetAttempt()

		// 1. Discovery
		endpoints, err := e.discovery.List(gctx.Ctx, gctx.Model)
		if err != nil {
			lastErr = err
			if errors.Is(err, ErrNoAvailableEndpoint) {
				break
			}
			continue
		}
		if len(endpoints) == 0 {
			if gctx.Model != "" {
				lastErr = fmt.Errorf("%w for model: %s", ErrNoAvailableEndpoint, gctx.Model)
			} else {
				lastErr = ErrNoAvailableEndpoint
			}
			continue
		}

		// 2. Router Chain
		for _, router := range routers {
			endpoints = router.Route(gctx, endpoints)
			if len(endpoints) == 0 {
				break
			}
		}

		// 3. Filter out failed/retried endpoints
		var filtered []*Endpoint
		for _, ep := range endpoints {
			if !excluded[ep.ID] {
				filtered = append(filtered, ep)
			}
		}
		if len(filtered) == 0 {
			if gctx.Model != "" {
				lastErr = fmt.Errorf("%w for model: %s", ErrNoAvailableEndpoint, gctx.Model)
			} else {
				lastErr = ErrNoAvailableEndpoint
			}
			continue
		}

		// 4. Load Balancer selection
		lb := e.resolveLoadBalancer(lbStrategy)
		if lb == nil {
			return nil, nil, fmt.Errorf("no load balancer strategy %q available", lbStrategy)
		}

		invoker := lb.Select(gctx, filtered)
		if invoker == nil {
			if gctx.FatalErr != nil {
				return nil, nil, gctx.FatalErr
			}
			lastErr = fmt.Errorf("load balancer selected nil")
			continue
		}
		selectedEp := invoker.Endpoint()
		if selectedEp == nil {
			lastErr = fmt.Errorf("load balancer selected invoker with nil endpoint")
			continue
		}

		// 5. Acquire circuit-breaker permit before dialing
		var lease *CircuitBreakerAttempt
		if e.cbManager != nil {
			var acqErr error
			lease, acqErr = e.cbManager.AcquireAttempt(gctx, selectedEp, e.enableActiveHealthCheck)
			if acqErr != nil {
				excluded[selectedEp.ID] = true
				lastErr = acqErr
				continue
			}
		}

		// 6. Convert selected endpoint URL to WS(S)
		wssURL, err := convertHTTPToWS(selectedEp.URL, selectedEp.ProviderProtocol, selectedEp.Model)
		if err != nil {
			if lease != nil {
				lease.Release()
			}
			excluded[selectedEp.ID] = true
			lastErr = err
			continue
		}

		// Auth headers use the endpoint API key (never client credentials)
		headers := make(http.Header)
		if selectedEp.APIKey != "" {
			headers.Set("Authorization", "Bearer "+selectedEp.APIKey)
		}

		// 7. Dial upstream
		dialer := websocket.Dialer{
			HandshakeTimeout: 5 * time.Second,
		}
		gctx.SelectedEndpoint = selectedEp
		gctx.UpstreamConnect = time.Now()
		e.logger.Info("dialing upstream ws", zap.String("endpoint_id", selectedEp.ID), zap.String("url", wssURL))
		conn, _, err := dialer.DialContext(gctx.Ctx, wssURL, headers)
		if err != nil {
			if gctx.IsClientCanceled() {
				if lease != nil {
					lease.Release()
				}
				gctx.RecordAttempt(true)
				return nil, nil, fmt.Errorf("%w: %w", ErrClientDisconnected, err)
			}
			gctx.UpstreamError = err
			gctx.RecordAttempt(false)
			if lease != nil {
				lease.RecordFailure(gctx, err)
			}
			excluded[selectedEp.ID] = true
			lastErr = err
			e.logger.Warn("dial upstream ws failed, retrying", zap.String("endpoint_id", selectedEp.ID), zap.Error(err))
			continue
		}

		gctx.RecordAttempt(true)
		if lease != nil {
			lease.RecordSuccess(gctx)
		}
		if e.stateStore != nil {
			_ = e.stateStore.RecordLatency(gctx.DetachedContext(), selectedEp.ID, time.Since(gctx.UpstreamConnect))
		}
		return conn, selectedEp, nil
	}

	if lastErr == nil {
		lastErr = ErrNoAvailableEndpoint
	}
	return nil, nil, fmt.Errorf("ws handshake failed after retries: %w", lastErr)
}

// handleClientEvent intercepts client frames and runs per-turn inbound filters (rate limit / prepaid).
// Returns (intercepted, err): if intercepted, the frame is not forwarded upstream.
func (e *Engine) handleClientEvent(payload []byte, parentGctx *GatewayContext, pipe *Pipeline, tracker *WSSessionTracker) (bool, error) {
	var header struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(payload, &header); err != nil {
		e.logger.Warn("failed to parse client message json", zap.Error(err))
		return false, nil // unparseable frames pass through to upstream
	}

	e.logger.Info("handleClientEvent received event", zap.String("type", header.Type))

	if header.Type == "response.create" {
		// 1. Per-turn context inheriting identity and selected endpoint
		turnCtx := AcquireContext(parentGctx.ResponseWriter, parentGctx.Request)
		turnCtx.Ctx = parentGctx.Ctx
		turnCtx.APIKey = parentGctx.APIKey
		turnCtx.APIKeyID = parentGctx.APIKeyID
		turnCtx.APIKeyHash = parentGctx.APIKeyHash
		turnCtx.Tenant = parentGctx.Tenant
		turnCtx.UserID = parentGctx.UserID
		turnCtx.UserTenant = parentGctx.UserTenant
		turnCtx.WorkspaceID = parentGctx.WorkspaceID
		turnCtx.Policy = parentGctx.Policy
		turnCtx.Model = parentGctx.Model
		turnCtx.OriginalModel = parentGctx.OriginalModel
		turnCtx.SelectedEndpoint = parentGctx.SelectedEndpoint
		turnCtx.RequestType = RequestTypeResponses
		turnCtx.IsStream = true
		turnCtx.RawBody = payload

		// 2. Inbound filters (rate limit / prepaid)
		var filterErr error
		for _, f := range pipe.InboundFilters {
			if err := f.OnRequest(turnCtx); err != nil {
				filterErr = err
				break
			}
		}

		if filterErr != nil {
			e.logger.Warn("filter validation failed on response.create", zap.Error(filterErr))
			ReleaseContext(turnCtx)
			return true, filterErr // block frame; caller writes error event to client
		}

		// 3. Track unsettled turn until a terminal event or disconnect
		tempID := generateTempID()
		turn := &ActiveTurn{
			TempID:    tempID,
			Tenant:    turnCtx.Tenant,
			UserID:    turnCtx.UserID,
			Model:     turnCtx.Model,
			StartTime: time.Now(),
			Gctx:      turnCtx,
		}
		tracker.AddTurn(tempID, turn)
		e.logger.Info("added temp turn to tracker", zap.String("temp_id", tempID))
	}

	return false, nil
}

// handleUpstreamEvent intercepts upstream frames: bind response IDs, count streamed bytes,
// and settle turns idempotently on all Responses terminal events.
func (e *Engine) handleUpstreamEvent(payload []byte, tracker *WSSessionTracker, pipe *Pipeline) {
	var ev struct {
		Type       string `json:"type"`
		ResponseID string `json:"response_id"`
		Response   struct {
			ID    string `json:"id"`
			Model string `json:"model"`
			Error *struct {
				Message string `json:"message"`
			} `json:"error"`
		} `json:"response"`
		Delta string `json:"delta"`
		Part  struct {
			Delta string `json:"delta"`
		} `json:"part"`
	}

	if err := json.Unmarshal(payload, &ev); err != nil {
		e.logger.Warn("failed to parse upstream message json", zap.Error(err))
		return
	}

	responseID := ev.Response.ID
	if responseID == "" {
		responseID = ev.ResponseID
	}

	// 1. response.created: associate earliest temp ID with official response.id and mark committed
	if ev.Type == "response.created" && ev.Response.ID != "" {
		turn := tracker.AssociateLatestTempID(ev.Response.ID)
		if turn != nil {
			if turn.Gctx != nil {
				turn.Gctx.MarkCommitted()
				turn.Gctx.Delivery.ResponseID = ev.Response.ID
				turn.Gctx.Delivery.ResponseModel = ev.Response.Model
			}
			e.logger.Info("associated temp turn to official response id", zap.String("temp_id", turn.TempID), zap.String("official_id", ev.Response.ID))
		} else {
			e.logger.Warn("failed to find temp turn to associate with", zap.String("official_id", ev.Response.ID))
		}
		return
	}

	// 2. *.delta: accumulate transmitted chars for disconnect billing fallback
	if strings.Contains(ev.Type, ".delta") {
		textDelta := ev.Delta
		if textDelta == "" && ev.Part.Delta != "" {
			textDelta = ev.Part.Delta
		}
		if len(textDelta) > 0 {
			if turn := tracker.GetOrSingleTurn(responseID); turn != nil && turn.Gctx != nil {
				turn.Gctx.MarkCommitted()
				turn.Gctx.TransmittedChars += len(textDelta)
				e.logger.Info("updated turn sent text chars", zap.String("response_id", turn.ResponseID), zap.Int("added", len(textDelta)), zap.Int("total", turn.Gctx.TransmittedChars))
			} else {
				e.logger.Warn("failed to find turn for delta update", zap.String("response_id", responseID))
			}
		}
		return
	}

	// 3. Terminal events: settle idempotently (RemoveOrSingleTurn guards duplicate done + completed)
	switch ev.Type {
	case "response.done", "response.completed", "response.incomplete":
		turn := tracker.RemoveOrSingleTurn(responseID)
		if turn == nil {
			return
		}
		turn.IsSettled = true
		if turn.Gctx != nil {
			turn.Gctx.MarkCommitted()
			turn.Gctx.Delivery.Completed = true
			if ev.Response.ID != "" && turn.Gctx.Delivery.ResponseID == "" {
				turn.Gctx.Delivery.ResponseID = ev.Response.ID
			}
			if ev.Response.Model != "" {
				turn.Gctx.Delivery.ResponseModel = ev.Response.Model
			}
			turn.Gctx.ObserveUsage(usage.Responses(string(payload)))
			e.logger.Info("triggering outbound filters on ws terminal event",
				zap.String("event_type", ev.Type),
				zap.String("response_id", responseID),
				zap.Int("input", turn.Gctx.InputTokens),
				zap.Int("output", turn.Gctx.OutputTokens),
			)
			e.runOutboundFiltersForTurn(turn.Gctx, pipe)
			ReleaseContext(turn.Gctx)
		}

	case "response.failed":
		turn := tracker.RemoveOrSingleTurn(responseID)
		if turn == nil {
			return
		}
		turn.IsSettled = true
		if turn.Gctx != nil {
			turn.Gctx.MarkCommitted()
			turn.Gctx.Delivery.TerminalErrorDelivered = true
			if ev.Response.ID != "" && turn.Gctx.Delivery.ResponseID == "" {
				turn.Gctx.Delivery.ResponseID = ev.Response.ID
			}
			if ev.Response.Model != "" {
				turn.Gctx.Delivery.ResponseModel = ev.Response.Model
			}
			errMsg := "upstream response failed"
			if ev.Response.Error != nil && ev.Response.Error.Message != "" {
				errMsg = ev.Response.Error.Message
			}
			turn.Gctx.Err = fmt.Errorf("upstream response failed: %s", errMsg)
			if e.cbManager != nil && turn.Gctx.SelectedEndpoint != nil {
				e.cbManager.RecordFailure(turn.Gctx, turn.Gctx.SelectedEndpoint, turn.Gctx.Err)
			}
			e.runOutboundFiltersForTurn(turn.Gctx, pipe)
			ReleaseContext(turn.Gctx)
		}
	}
}

// convertHTTPToWS converts an HTTP(S) endpoint URL to WS(S) and appends the Responses path.
func convertHTTPToWS(httpURL string, protocol string, model string) (string, error) {
	wsURL := httpURL
	if strings.HasPrefix(wsURL, "https://") {
		wsURL = "wss://" + wsURL[8:]
	} else if strings.HasPrefix(wsURL, "http://") {
		wsURL = "ws://" + wsURL[7:]
	}

	wsURL = strings.TrimSuffix(wsURL, "/")
	wsURL = wsURL + "/responses?model=" + model
	return wsURL, nil
}
