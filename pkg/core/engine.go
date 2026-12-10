package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/compensation"
	"github.com/tokenlive/tokenlive-gateway/pkg/events"
	"github.com/tokenlive/tokenlive-gateway/pkg/policy"

	"go.uber.org/zap"
)

// RouterFactory creates a Router.
type RouterFactory func(cfg RouterConfig, stateStore StateStore, logger *zap.Logger) Router

// LoadBalancerFactory creates a LoadBalancer.
type LoadBalancerFactory func(stateStore StateStore) LoadBalancer

// AliasResolver resolves model aliases to real model_code.
type AliasResolver interface {
	Resolve(ctx context.Context, model string) (string, error)
}

// RouterConfig holds Router configuration.
type RouterConfig struct {
	Name string            `yaml:"name"`
	Tags map[string]string `yaml:"tags,omitempty"`
}

// Engine assembles pipelines and orchestrates request processing.
type Engine struct {
	config          *EngineConfig
	discovery       Discovery
	pipelines       map[string]*Pipeline
	stateStore      StateStore
	cbManager       *CircuitBreakerManager // process-level circuit breaker manager with independent in-memory store
	policyProvider  policy.PolicyProvider
	logger          *zap.Logger
	filterRegistry  map[string]interface{}
	routerFactories map[string]RouterFactory
	lbFactories     map[string]LoadBalancerFactory
	mu              sync.RWMutex

	// Lifecycle
	ctx       context.Context
	cancel    context.CancelFunc
	lifecycle engineLifecycle

	// Optional components (injected via setters)
	compQueue               compensation.Queue
	providers               map[string]Provider
	staticDiscovery         *StaticDiscovery
	invokerBuilder          InvokerBuilder
	enableActiveHealthCheck bool
	aliasService            AliasResolver
	publisher               events.Publisher
	smartRouter             SmartRouter
	interactionBindingTTL   time.Duration
}

const defaultInteractionBindingTTL = 7 * 24 * time.Hour

// NewEngine creates an Engine.
func NewEngine(config *EngineConfig, discovery Discovery, stateStore StateStore, policyProvider policy.PolicyProvider, logger *zap.Logger) *Engine {
	ctx, cancel := context.WithCancel(context.Background())
	cb := NewCircuitBreakerManager()
	cb.SetLogger(logger)
	return &Engine{
		config:                config,
		discovery:             discovery,
		stateStore:            stateStore,
		cbManager:             cb,
		policyProvider:        policyProvider,
		logger:                logger,
		filterRegistry:        make(map[string]interface{}),
		routerFactories:       make(map[string]RouterFactory),
		lbFactories:           make(map[string]LoadBalancerFactory),
		ctx:                   ctx,
		cancel:                cancel,
		interactionBindingTTL: defaultInteractionBindingTTL,
	}
}

// RegisterFilter registers a Filter to the registry, looked up by name during buildPipeline.
// Must be called before Init().
func (e *Engine) RegisterFilter(name string, filter interface{}) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.filterRegistry[name] = filter
}

// RegisterRouterFactory registers a Router factory, created by name during Init()/buildPipeline.
func (e *Engine) RegisterRouterFactory(name string, factory RouterFactory) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.routerFactories[name] = factory
}

// RegisterLoadBalancerFactory registers a LoadBalancer factory, created by name during Init()/buildPipeline.
func (e *Engine) RegisterLoadBalancerFactory(name string, factory LoadBalancerFactory) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.lbFactories[name] = factory
}

// SetCompQueue injects the compensation queue (optional, call before Init).
func (e *Engine) SetCompQueue(q compensation.Queue) {
	e.compQueue = q
}

// SetProviders injects Provider implementations (optional, used for HealthCheck).
func (e *Engine) SetProviders(providers map[string]Provider) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.providers = providers
}

func (e *Engine) getProviders() map[string]Provider {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.providers
}

// SetStaticDiscovery injects static discovery (optional, used for HealthCheck status updates).
func (e *Engine) SetStaticDiscovery(sd *StaticDiscovery) {
	e.staticDiscovery = sd
}

// SetInvokerBuilder injects the Invoker builder.
func (e *Engine) SetInvokerBuilder(ib InvokerBuilder) {
	e.invokerBuilder = ib
}

// SetAliasService injects the alias resolver (optional, call before Init).
func (e *Engine) SetAliasService(as AliasResolver) {
	e.aliasService = as
}

// SetSmartRouter installs optional logical model orchestration before Init.
func (e *Engine) SetSmartRouter(router SmartRouter) { e.smartRouter = router }

// SetPublisher injects the event publisher (optional, call before Init).
func (e *Engine) SetPublisher(pub events.Publisher) {
	e.publisher = pub
}

// SetInteractionBindingTTL configures the TTL for persisted Gemini interaction bindings.
func (e *Engine) SetInteractionBindingTTL(ttl time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if ttl <= 0 {
		e.interactionBindingTTL = defaultInteractionBindingTTL
		return
	}
	e.interactionBindingTTL = ttl
}

func (e *Engine) effectiveInteractionBindingTTL() time.Duration {
	e.mu.RLock()
	ttl := e.interactionBindingTTL
	e.mu.RUnlock()
	if ttl <= 0 {
		return defaultInteractionBindingTTL
	}
	return ttl
}

// Context returns the Engine lifecycle context for graceful goroutine shutdown.
func (e *Engine) Context() context.Context {
	return e.ctx
}

// Init builds all Pipelines from config.
func (e *Engine) Init() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	pipelines := make(map[string]*Pipeline)
	for name, cfg := range e.config.Pipelines {
		p, err := e.buildPipeline(cfg)
		if err != nil {
			return fmt.Errorf("build pipeline %q: %w", name, err)
		}
		pipelines[name] = p
	}
	e.pipelines = pipelines
	e.logger.Info("engine initialized", zap.Int("pipelines", len(pipelines)))
	return nil
}

// UpdateConfig atomically replaces Pipelines (hot reload).
func (e *Engine) UpdateConfig(newConfig *EngineConfig) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	pipelines := make(map[string]*Pipeline)
	for name, cfg := range newConfig.Pipelines {
		p, err := e.buildPipeline(cfg)
		if err != nil {
			return fmt.Errorf("build pipeline %q: %w", name, err)
		}
		pipelines[name] = p
	}
	e.config = newConfig
	e.pipelines = pipelines
	e.logger.Info("engine config updated", zap.Int("pipelines", len(pipelines)))
	return nil
}

// HandleRequest is the HTTP request entry point.
func (e *Engine) HandleRequest(w http.ResponseWriter, r *http.Request) {
	gctx := AcquireContext(w, r)
	defer ReleaseContext(gctx)

	// 1. Parse request
	if err := e.parseRequest(gctx); err != nil {
		e.writeError(w, http.StatusBadRequest, err, gctx)
		return
	}
	if gctx.APIKeyHash == "" && gctx.APIKey != "" {
		gctx.APIKeyHash = HashUpstreamKey(gctx.APIKey)
	}
	gctx.InteractionBindingTTL = e.effectiveInteractionBindingTTL()

	// 1.5 Resolve stateful binding for Gemini Interactions control operations
	if err := e.resolveControlInteractionBinding(gctx); err != nil {
		e.rejectInbound(w, e.matchPipeline(gctx.RequestType), gctx, err)
		return
	}

	// 1.6 Alias resolution: resolve model alias to real model_code
	if e.aliasService != nil && gctx.Model != "" &&
		!(gctx.RequestType == RequestTypeGeminiInteractions && gctx.InteractionOp != InteractionOpCreate) {
		resolved, err := e.aliasService.Resolve(gctx.Ctx, gctx.Model)
		if err != nil {
			e.writeError(w, http.StatusBadGateway, fmt.Errorf("alias resolution error: %w", err), gctx)
			return
		}
		gctx.Model = resolved
	}
	logicalModel := gctx.Model

	// 1.7 Smart routing preparation must run before pipeline lookup so unsupported
	// smart request shapes return 400 instead of 500 no pipeline matched.
	if e.smartRouter != nil {
		if err := e.smartRouter.Prepare(gctx); err != nil {
			e.writeError(w, e.getErrorCode(err), err, gctx)
			return
		}
	}

	// 2. Match Pipeline
	pipe := e.matchPipeline(gctx.RequestType)
	if pipe == nil {
		e.writeError(w, http.StatusInternalServerError, fmt.Errorf("no pipeline matched for request type: %s", gctx.RequestType), gctx)
		return
	}

	// 2.1 Prepare stateful binding & previous_interaction_id pinning for Gemini Interactions create
	if err := e.prepareCreateInteractionBinding(gctx, logicalModel); err != nil {
		e.rejectInbound(w, pipe, gctx, err)
		return
	}

	// 2.5 Match & merge Policy
	if e.policyProvider != nil {
		policy, err := e.policyProvider.GetPolicy(gctx.Ctx, gctx.Tenant, gctx.UserID, gctx.Model)
		if err != nil {
			e.writeError(w, http.StatusForbidden, fmt.Errorf("policy resolution error: %w", err), gctx)
			return
		}
		gctx.Policy = policy
	}

	// 3. Execute InboundFilters
	for _, f := range pipe.InboundFilters {
		if err := f.OnRequest(gctx); err != nil {
			e.rejectInbound(w, pipe, gctx, err)
			return
		}
	}

	// Smart 优先；普通请求只进入一次请求级调用器。
	var invokeErr error
	smartHandled := false
	if e.smartRouter != nil {
		smartHandled, invokeErr = e.smartRouter.Invoke(gctx, pipe)
	}
	if !smartHandled {
		if pipe.RequestInvoker != nil {
			invokeErr = pipe.RequestInvoker.Invoke(gctx)
		} else {
			invokeErr = NewFallbackInvoker(pipe).Invoke(gctx)
		}
	}
	gctx.Err = invokeErr

	// Remove local interaction binding once upstream deletes it or confirms it no longer exists.
	if gctx.RequestType == RequestTypeGeminiInteractions &&
		gctx.InteractionOp == InteractionOpDelete &&
		(invokeErr == nil || (gctx.UpstreamResponse != nil && gctx.UpstreamResponse.StatusCode == http.StatusNotFound)) &&
		e.stateStore != nil &&
		gctx.InteractionID != "" {
		delCtx := gctx.Ctx
		if delCtx == nil {
			delCtx = context.Background()
		} else if delCtx.Err() != nil {
			delCtx = context.WithoutCancel(delCtx)
		}
		if err := e.stateStore.DeleteInteractionBinding(delCtx, gctx.InteractionID); err != nil {
			if l := gctx.Logger(e.logger); l != nil {
				l.Warn("failed to delete interaction binding",
					zap.String("interaction_id", gctx.InteractionID),
					zap.Error(err),
				)
			}
		}
	}

	// 5. Execute OutboundFilters
	for _, f := range pipe.OutboundFilters {
		if ferr := f.OnResponse(gctx); ferr != nil {
			gctx.Logger(e.logger).Error("outbound filter error",
				zap.String("filter", f.Name()),
				zap.Error(ferr),
			)
			// Critical OutboundFilter failure → enqueue compensation
			if e.compQueue != nil && pipe.CriticalOutboundFilters[f.Name()] {
				e.enqueueCompensation(gctx, f.Name(), ferr)
			}
		}
	}

	// The downstream client has already gone away. This is neither an upstream
	// failure nor a response we can still deliver, so stop without synthesizing
	// an error frame.
	if errors.Is(gctx.Err, ErrClientDisconnected) {
		return
	}

	// 6. Write response
	// Detect streams that started (TTFT>0) but never emitted a protocol completion frame.
	// Responses uses response_completed_sent; Messages uses message_stop_sent.
	if gctx.Err == nil && gctx.IsStream && gctx.TTFT > 0 {
		switch gctx.RequestType {
		case RequestTypeResponses:
			if gctx.GetTagValue("response_completed_sent") != "true" {
				gctx.Err = fmt.Errorf("upstream stream closed prematurely without completion event")
			}
		case RequestTypeMessages:
			if gctx.GetTagValue("message_stop_sent") != "true" {
				gctx.Err = fmt.Errorf("upstream stream closed prematurely without completion event")
			}
		case RequestTypeGeminiInteractions:
			if !gctx.InteractionBackground && gctx.GetTagValue("interaction_terminal_sent") != "true" {
				gctx.Err = fmt.Errorf("upstream stream closed prematurely without completion event")
			}
		}
	}

	if gctx.Err != nil {
		// If first byte already sent, cannot append JSON error at stream tail (would cause malformed response)
		if gctx.TTFT > 0 {
			gctx.Logger(e.logger).Error("stream reading interrupted, connection silently closed", zap.Error(gctx.Err))
			if gctx.RequestType == RequestTypeResponses {
				respID := gctx.GetTagValue("response_id")
				if respID == "" {
					respID = "resp_err_interrupted"
				}
				modelName := gctx.GetTagValue("response_model")
				if modelName == "" {
					modelName = gctx.Model
				}
				now := time.Now().Unix()

				errEvent := map[string]interface{}{
					"type": "response.done",
					"response": map[string]interface{}{
						"id":         respID,
						"object":     "response",
						"created_at": now,
						"status":     "failed",
						"model":      modelName,
						"error": map[string]interface{}{
							"message": gctx.Err.Error(),
							"type":    "upstream_error",
						},
					},
				}
				if data, err := json.Marshal(errEvent); err == nil {
					payload := fmt.Sprintf("\nevent: response.done\ndata: %s\n\n", string(data))
					_, _ = fmt.Fprintf(gctx.ResponseWriter, "%s", payload)
				}

				errEvent["type"] = "response.completed"
				if data, err := json.Marshal(errEvent); err == nil {
					payload := fmt.Sprintf("\nevent: response.completed\ndata: %s\n\n", string(data))
					_, _ = fmt.Fprintf(gctx.ResponseWriter, "%s", payload)
				}
			} else {
				// Attempt to write a final SSE error frame to deliver the real error to the client
				formatter := ErrorFormatterForRequestType(gctx.RequestType)
				payload := formatter.FormatSSE(e.getErrorCode(gctx.Err), gctx.Err)
				_, _ = fmt.Fprintf(gctx.ResponseWriter, "\n%s", payload)
			}

			if flusher, ok := gctx.ResponseWriter.(http.Flusher); ok {
				flusher.Flush()
			}
			return
		}
		e.writeError(w, e.getErrorCode(gctx.Err), gctx.Err, gctx)
		return
	}

	// Stream responses are written by ProviderInvoker; non-stream needs JSON/status write
	if !gctx.IsStream {
		e.writeNonStreamResponse(w, gctx)
	}
}

func (e *Engine) rejectInbound(w http.ResponseWriter, pipe *Pipeline, gctx *GatewayContext, err error) {
	gctx.Err = err
	if gctx.TrackLimitReservations {
		if settlement, ok := e.filterRegistry["token_settlement"].(interface{ SettleLimits(*GatewayContext) error }); ok {
			if settleErr := settlement.SettleLimits(gctx); settleErr != nil {
				e.logger.Error("smart inbound quota settlement failed", zap.Error(settleErr))
			}
		}
	}
	if pipe != nil {
		for _, outf := range pipe.OutboundFilters {
			if _, ok := outf.(InboundSafeFilter); ok {
				_ = outf.OnResponse(gctx)
			}
		}
	}
	e.writeError(w, e.getErrorCode(err), err, gctx)
}

func (e *Engine) resolveControlInteractionBinding(gctx *GatewayContext) error {
	if gctx == nil || gctx.RequestType != RequestTypeGeminiInteractions {
		return nil
	}
	switch gctx.InteractionOp {
	case InteractionOpGet, InteractionOpCancel, InteractionOpDelete:
	default:
		return nil
	}

	if e.stateStore == nil || gctx.InteractionID == "" {
		return NewInteractionHTTPError(http.StatusNotFound, "interaction not found")
	}

	ctx := gctx.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	binding, err := e.stateStore.GetInteractionBinding(ctx, gctx.InteractionID)
	if err != nil {
		return NewInteractionHTTPError(http.StatusServiceUnavailable, "interaction store unavailable")
	}
	if binding == nil || !interactionBindingMatchesOwner(binding, gctx) {
		return NewInteractionHTTPError(http.StatusNotFound, "interaction not found")
	}

	gctx.Model = binding.Model
	gctx.OriginalModel = binding.Model
	gctx.PinnedEndpointID = binding.EndpointID
	gctx.PinnedUpstreamKeyHash = binding.UpstreamKeyHash
	gctx.PinEndpointRequired = true
	gctx.InteractionUsageSettled = binding.UsageSettled
	return nil
}

func (e *Engine) prepareCreateInteractionBinding(gctx *GatewayContext, logicalModel string) error {
	if gctx == nil || gctx.RequestType != RequestTypeGeminiInteractions || gctx.InteractionOp != InteractionOpCreate {
		return nil
	}

	if gctx.PreviousInteractionID != "" {
		if e.stateStore == nil {
			gctx.PreviousInteractionUnbound = true
		} else {
			ctx := gctx.Ctx
			if ctx == nil {
				ctx = context.Background()
			}
			prev, err := e.stateStore.GetInteractionBinding(ctx, gctx.PreviousInteractionID)
			if err != nil {
				return NewInteractionHTTPError(http.StatusServiceUnavailable, "interaction store unavailable")
			}
			switch {
			case prev == nil:
				gctx.PreviousInteractionUnbound = true
			case !interactionBindingMatchesOwner(prev, gctx):
				return NewInteractionHTTPError(http.StatusNotFound, "interaction not found")
			case logicalModel == prev.Model:
				gctx.PinnedEndpointID = prev.EndpointID
				gctx.PinnedUpstreamKeyHash = prev.UpstreamKeyHash
				gctx.PinEndpointRequired = true
			default:
				gctx.PinnedProviderCode = prev.ProviderCode
				gctx.PinnedUpstreamKeyHash = prev.UpstreamKeyHash
				gctx.PinEndpointRequired = true
			}
		}
	}

	if gctx.InteractionStore != nil && !*gctx.InteractionStore {
		return nil
	}

	ttl := gctx.InteractionBindingTTL
	if ttl <= 0 {
		ttl = e.effectiveInteractionBindingTTL()
	}
	var savedID string
	gctx.OnInteractionCreated = func(interactionID string) {
		if interactionID == "" || interactionID == savedID || e.stateStore == nil {
			return
		}
		if gctx.InteractionStore != nil && !*gctx.InteractionStore {
			return
		}
		var endpointID, providerCode, upstreamKeyHash string
		if gctx.SelectedEndpoint != nil {
			endpointID = gctx.SelectedEndpoint.ID
			providerCode = gctx.SelectedEndpoint.ProviderCode
			if providerCode == "" {
				providerCode = gctx.SelectedEndpoint.Provider
			}
			upstreamKeyHash = HashUpstreamKey(gctx.SelectedEndpoint.APIKey)
		}
		saveCtx := gctx.Ctx
		if saveCtx == nil {
			saveCtx = context.Background()
		} else if saveCtx.Err() != nil {
			saveCtx = context.WithoutCancel(saveCtx)
		}
		binding := &InteractionBinding{
			InteractionID:   interactionID,
			EndpointID:      endpointID,
			ProviderCode:    providerCode,
			UpstreamKeyHash: upstreamKeyHash,
			Model:           logicalModel,
			Tenant:          gctx.Tenant,
			UserID:          gctx.UserID,
			APIKeyHash:      gctx.APIKeyHash,
			Background:      gctx.InteractionBackground,
			UsageSettled:    false,
			CreatedAt:       time.Now().UTC(),
		}
		if err := e.stateStore.SaveInteractionBinding(saveCtx, binding, ttl); err != nil {
			if l := gctx.Logger(e.logger); l != nil {
				l.Warn("failed to save interaction binding",
					zap.String("interaction_id", interactionID),
					zap.Error(err),
				)
			}
			return
		}
		savedID = interactionID
	}
	return nil
}

func interactionBindingMatchesOwner(b *InteractionBinding, gctx *GatewayContext) bool {
	if b == nil || gctx == nil {
		return false
	}
	switch {
	case b.Tenant != "":
		if gctx.Tenant != b.Tenant {
			return false
		}
		if b.UserID != "" && gctx.UserID != b.UserID {
			return false
		}
		return true
	case b.UserID != "":
		return gctx.Tenant == "" && gctx.UserID == b.UserID
	case b.APIKeyHash != "":
		return gctx.APIKeyHash == b.APIKeyHash
	default:
		return gctx.Tenant == "" && gctx.UserID == "" && gctx.APIKeyHash == ""
	}
}

// enqueueCompensation builds and enqueues a compensation task (failure is logged, does not block request).
func (e *Engine) enqueueCompensation(gctx *GatewayContext, filterName string, filterErr error) {
	task := &compensation.CompensationTask{
		ID:         fmt.Sprintf("%s-%s-%d", filterName, gctx.Model, time.Now().UnixNano()),
		FilterName: filterName,
		Payload: map[string]any{
			"model":       gctx.Model,
			"api_key":     gctx.APIKey,
			"endpoint_id": "",
			"error":       filterErr.Error(),
		},
		EnqueueAt: time.Now(),
		LastError: filterErr.Error(),
	}
	if gctx.SelectedEndpoint != nil {
		task.Payload["endpoint_id"] = gctx.SelectedEndpoint.ID
	}
	if qerr := e.compQueue.Enqueue(context.Background(), task); qerr != nil {
		gctx.Logger(e.logger).Error("enqueue compensation failed",
			zap.String("filter", filterName),
			zap.Error(qerr),
		)
	}
}

// ===== InvokerDependencyResolver interface implementation =====

func (e *Engine) Discovery() Discovery                          { return e.discovery }
func (e *Engine) StateStore() StateStore                        { return e.stateStore }
func (e *Engine) CircuitBreakerManager() *CircuitBreakerManager { return e.cbManager }
func (e *Engine) Logger() *zap.Logger                           { return e.logger }

func (e *Engine) ResolveRouters(names []string) []Router {
	return e.resolveRouters(names)
}

func (e *Engine) ResolveLoadBalancer(name string) LoadBalancer {
	return e.resolveLoadBalancer(name)
}

func (e *Engine) EnableActiveHealthCheck() bool {
	return e.enableActiveHealthCheck
}

func (e *Engine) Publisher() events.Publisher {
	return e.publisher
}

func shouldDynamicFallback(g *GatewayContext, err error) bool {
	return CanFallbackModel(g, err)
}
