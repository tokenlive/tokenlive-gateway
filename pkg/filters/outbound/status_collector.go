package outbound

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

type AttemptMetric struct {
	EndpointID   string `json:"endpoint_id"`
	Provider     string `json:"provider,omitempty"`
	ProviderCode string `json:"provider_code,omitempty"`
	Success      bool   `json:"success"`
}

type RequestMetric struct {
	Time                int64           `json:"time"` // Unix timestamp
	Model               string          `json:"model"`
	Provider            string          `json:"provider,omitempty"`
	Success             bool            `json:"success"`
	InputTokens         int64           `json:"input_tokens"`
	OutputTokens        int64           `json:"output_tokens"`
	CachedTokens        int64           `json:"cached_tokens"`
	CacheCreationTokens int64           `json:"cache_creation_tokens"`
	Cost                float64         `json:"cost"`
	EndpointID          string          `json:"endpoint_id,omitempty"`
	TTFTMs              int64           `json:"ttft_ms,omitempty"`
	DurationMs          int64           `json:"duration_ms,omitempty"`
	Attempts            []AttemptMetric `json:"attempts"`
}

type endpointPerfWrite struct {
	EndpointID string
	TTFTMs     int64
	Output     int64
	DurationMs int64
}

func winningEndpointID(gctx *core.GatewayContext) string {
	if gctx.SelectedEndpoint != nil && gctx.SelectedEndpoint.ID != "" {
		return gctx.SelectedEndpoint.ID
	}
	for i := len(gctx.History) - 1; i >= 0; i-- {
		if gctx.History[i].EndpointID != "" {
			return gctx.History[i].EndpointID
		}
	}
	return ""
}

func collectEndpointPerfWrite(gctx *core.GatewayContext) endpointPerfWrite {
	write := endpointPerfWrite{EndpointID: winningEndpointID(gctx)}
	if write.EndpointID == "" {
		return write
	}
	if gctx.TTFT > 0 {
		write.TTFTMs = gctx.TTFT.Milliseconds()
	}
	if (gctx.Err == nil || errors.Is(gctx.Err, core.ErrClientDisconnected)) && gctx.OutputTokens > 0 && !gctx.StartTime.IsZero() {
		dur := time.Since(gctx.StartTime).Milliseconds()
		if dur > 0 {
			write.Output = int64(gctx.OutputTokens)
			write.DurationMs = dur
		}
	}
	return write
}

// StatusCollectorFilter collects model success/failure status for recent status display.
type StatusCollectorFilter struct {
	rdb        *redis.Client
	cbManager  *core.CircuitBreakerManager
	adminURL   string
	syncToken  string
	httpClient *http.Client
	logger     *zap.Logger

	// async HTTP reporting channel
	metricCh  chan RequestMetric
	ctx       context.Context
	cancel    context.CancelFunc
	mu        sync.Mutex
	closed    bool
	wg        sync.WaitGroup
	closeOnce sync.Once

	includeClientDisconnect bool
	sink                    MetricsSink
}

// MetricsBatch is one flush of request metrics plus current open breakers.
type MetricsBatch struct {
	Metrics       []RequestMetric `json:"metrics"`
	OpenEndpoints []string        `json:"open_endpoints"`
	OpenServices  []string        `json:"open_services"`
}

// MetricsSink receives dashboard metrics without looping back over HTTP.
type MetricsSink interface {
	ReportMetrics(batch MetricsBatch)
}

// NewStatusCollectorFilter creates a StatusCollectorFilter.
// tlsSkipVerify follows gateway.admin_tls_skip_verify and only applies to the
// HTTP fallback used when Redis is unavailable.
func NewStatusCollectorFilter(rdb *redis.Client, cbManager *core.CircuitBreakerManager, adminURL string, syncToken string, logger *zap.Logger, tlsSkipVerify bool) *StatusCollectorFilter {
	transport := &http.Transport{}
	if tlsSkipVerify {
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	}
	f := &StatusCollectorFilter{
		rdb:       rdb,
		cbManager: cbManager,
		adminURL:  adminURL,
		syncToken: syncToken,
		httpClient: &http.Client{
			Timeout:   5 * time.Second,
			Transport: transport,
		},
		logger: logger,
	}

	f.ctx, f.cancel = context.WithCancel(context.Background())
	if rdb == nil && adminURL != "" {
		f.metricCh = make(chan RequestMetric, 5000)
		f.wg.Add(1)
		go func() { defer f.wg.Done(); f.startWorker() }()
	}

	return f
}

// SetIncludeClientDisconnect controls whether downstream disconnects with a
// successful upstream attempt are included in the in-memory dashboard.
func (f *StatusCollectorFilter) SetIncludeClientDisconnect(enabled bool) {
	f.includeClientDisconnect = enabled
}

// SetMetricsSink reports flushes in-process instead of POSTing admin_url.
func (f *StatusCollectorFilter) SetMetricsSink(sink MetricsSink) {
	f.sink = sink
}

func (f *StatusCollectorFilter) Name() string                        { return "status_collector" }
func (f *StatusCollectorFilter) Order() int                          { return 31 }
func (f *StatusCollectorFilter) Criticality() core.FilterCriticality { return core.BestEffort }
func (f *StatusCollectorFilter) InboundSafe()                        {}

func (f *StatusCollectorFilter) OnResponse(gctx *core.GatewayContext) error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.wg.Add(1)
	f.mu.Unlock()
	defer f.wg.Done()
	if gctx.Model == "" {
		return nil
	}
	clientDisconnected := errors.Is(gctx.Err, core.ErrClientDisconnected)
	responseCompleted := gctx.GetTagValue("response_completed_sent") == "true"
	if clientDisconnected && !f.includeClientDisconnect && !responseCompleted {
		return nil
	}

	model := gctx.Model
	provider := ""
	if gctx.SelectedEndpoint != nil {
		provider = gctx.SelectedEndpoint.Provider
	}
	if provider == "" {
		for i := len(gctx.History) - 1; i >= 0; i-- {
			if gctx.History[i].Provider != "" {
				provider = gctx.History[i].Provider
				break
			}
		}
	}
	hasErr := gctx.Err != nil && !clientDisconnected
	inputTokens := int64(gctx.InputTokens)
	outputTokens := int64(gctx.OutputTokens)
	cachedTokens := int64(gctx.CachedTokens)
	cacheCreationTokens := int64(gctx.CacheCreationTokens)
	cost := gctx.Cost
	perf := collectEndpointPerfWrite(gctx)

	// defensive truncation to ensure Redis daily metrics data integrity
	if cachedTokens+cacheCreationTokens > inputTokens {
		cachedTokens = inputTokens
		cacheCreationTokens = 0
	}

	// copy attempt history to prevent async races
	type epAttempt struct {
		endpointID string
		success    bool
	}
	type provAttempt struct {
		provider string
		success  bool
	}
	var epAttempts []epAttempt
	var provAttempts []provAttempt
	for _, rec := range gctx.History {
		if rec.EndpointID != "" {
			epAttempts = append(epAttempts, epAttempt{
				endpointID: rec.EndpointID,
				success:    rec.Success,
			})
		}
		prov := rec.ProviderCode
		if prov == "" {
			prov = rec.Provider
		}
		if prov != "" {
			provAttempts = append(provAttempts, provAttempt{
				provider: prov,
				success:  rec.Success,
			})
		}
	}

	if len(provAttempts) == 0 && provider != "" {
		provCode := ""
		if gctx.SelectedEndpoint != nil && gctx.SelectedEndpoint.ProviderCode != "" {
			provCode = gctx.SelectedEndpoint.ProviderCode
		} else {
			provCode = provider
		}
		provAttempts = append(provAttempts, provAttempt{
			provider: provCode,
			success:  !hasErr,
		})
	}

	// HTTP mode: enqueue to buffer for async batch reporting
	if f.rdb == nil {
		if f.metricCh != nil {
			var attempts []AttemptMetric
			for _, rec := range gctx.History {
				if rec.EndpointID != "" || rec.Provider != "" || rec.ProviderCode != "" {
					attempts = append(attempts, AttemptMetric{
						EndpointID:   rec.EndpointID,
						Provider:     rec.Provider,
						ProviderCode: rec.ProviderCode,
						Success:      rec.Success,
					})
				}
			}
			m := RequestMetric{
				Time:                time.Now().Unix(),
				Model:               model,
				Provider:            provider,
				Success:             !hasErr,
				InputTokens:         inputTokens,
				OutputTokens:        outputTokens,
				CachedTokens:        cachedTokens,
				CacheCreationTokens: cacheCreationTokens,
				Cost:                cost,
				EndpointID:          perf.EndpointID,
				TTFTMs:              perf.TTFTMs,
				DurationMs:          perf.DurationMs,
				Attempts:            attempts,
			}
			select {
			case f.metricCh <- m:
			default:
				// queue full: safely drop, don't block the request
			}
		}
		return nil
	}

	f.wg.Add(1) // The admitted response keeps Wait nonzero until this child is registered.
	go func() {
		defer f.wg.Done()
		now := time.Now()
		minute := now.Unix() / 60
		var statusKey string
		var globalKey string
		if !hasErr {
			statusKey = fmt.Sprintf("aigw:status:model:%s:%d:s", model, minute)
			globalKey = fmt.Sprintf("aigw:status:global:%d:s", minute)
		} else {
			statusKey = fmt.Sprintf("aigw:status:model:%s:%d:f", model, minute)
			globalKey = fmt.Sprintf("aigw:status:global:%d:f", minute)
		}

		dateStr := now.Format("2006-01-02")
		dailyReqKey := fmt.Sprintf("aigw:status:daily:req:%s", dateStr)
		dailyInputKey := fmt.Sprintf("aigw:status:daily:input_tokens:%s", dateStr)
		dailyOutputKey := fmt.Sprintf("aigw:status:daily:output_tokens:%s", dateStr)
		dailyCostKey := fmt.Sprintf("aigw:status:daily:cost:%s", dateStr)

		// Independent of request cancellation, but owned by collector lifetime.
		bgCtx := f.ctx
		pipe := f.rdb.Pipeline()

		// 1. per-model and global per-minute stats
		pipe.Incr(bgCtx, statusKey)
		pipe.Expire(bgCtx, statusKey, 2*time.Hour)
		pipe.Incr(bgCtx, globalKey)
		pipe.Expire(bgCtx, globalKey, 2*time.Hour)

		if perf.TTFTMs > 0 {
			modelTtftSumKey := fmt.Sprintf("aigw:status:model:%s:%d:ttft_sum", model, minute)
			modelTtftCntKey := fmt.Sprintf("aigw:status:model:%s:%d:ttft_cnt", model, minute)
			pipe.IncrBy(bgCtx, modelTtftSumKey, perf.TTFTMs)
			pipe.Expire(bgCtx, modelTtftSumKey, 2*time.Hour)
			pipe.Incr(bgCtx, modelTtftCntKey)
			pipe.Expire(bgCtx, modelTtftCntKey, 2*time.Hour)
		}
		if perf.Output > 0 && perf.DurationMs > 0 {
			modelOutKey := fmt.Sprintf("aigw:status:model:%s:%d:out", model, minute)
			modelDurKey := fmt.Sprintf("aigw:status:model:%s:%d:dur_ms", model, minute)
			pipe.IncrBy(bgCtx, modelOutKey, perf.Output)
			pipe.Expire(bgCtx, modelOutKey, 2*time.Hour)
			pipe.IncrBy(bgCtx, modelDurKey, perf.DurationMs)
			pipe.Expire(bgCtx, modelDurKey, 2*time.Hour)
		}

		// 1.2 endpoint attempt stats
		for _, att := range epAttempts {
			var epKey string
			if att.success {
				epKey = fmt.Sprintf("aigw:status:endpoint:%s:%d:s", att.endpointID, minute)
			} else {
				epKey = fmt.Sprintf("aigw:status:endpoint:%s:%d:f", att.endpointID, minute)
			}
			pipe.Incr(bgCtx, epKey)
			pipe.Expire(bgCtx, epKey, 2*time.Hour)
		}

		// 1.3 provider attempt stats (2h minute window + 48h daily cumulative)
		for _, att := range provAttempts {
			metric := "f"
			if att.success {
				metric = "s"
			}
			provKey := fmt.Sprintf("aigw:status:provider:%s:%d:%s", att.provider, minute, metric)
			pipe.Incr(bgCtx, provKey)
			pipe.Expire(bgCtx, provKey, 2*time.Hour)

			dailyProvKey := fmt.Sprintf("aigw:status:daily:provider:%s:%s:%s", att.provider, dateStr, metric)
			pipe.Incr(bgCtx, dailyProvKey)
			pipe.Expire(bgCtx, dailyProvKey, 48*time.Hour)
		}

		if perf.EndpointID != "" {
			if perf.TTFTMs > 0 {
				ttftSumKey := fmt.Sprintf("aigw:status:endpoint:%s:%d:ttft_sum", perf.EndpointID, minute)
				ttftCntKey := fmt.Sprintf("aigw:status:endpoint:%s:%d:ttft_cnt", perf.EndpointID, minute)
				pipe.IncrBy(bgCtx, ttftSumKey, perf.TTFTMs)
				pipe.Expire(bgCtx, ttftSumKey, 2*time.Hour)
				pipe.Incr(bgCtx, ttftCntKey)
				pipe.Expire(bgCtx, ttftCntKey, 2*time.Hour)
			}
			if perf.Output > 0 && perf.DurationMs > 0 {
				outKey := fmt.Sprintf("aigw:status:endpoint:%s:%d:out", perf.EndpointID, minute)
				durKey := fmt.Sprintf("aigw:status:endpoint:%s:%d:dur_ms", perf.EndpointID, minute)
				pipe.IncrBy(bgCtx, outKey, perf.Output)
				pipe.Expire(bgCtx, outKey, 2*time.Hour)
				pipe.IncrBy(bgCtx, durKey, perf.DurationMs)
				pipe.Expire(bgCtx, durKey, 2*time.Hour)
			}
		}

		// 2. daily cumulative stats
		pipe.Incr(bgCtx, dailyReqKey)
		pipe.Expire(bgCtx, dailyReqKey, 48*time.Hour)

		if inputTokens > 0 {
			pipe.IncrBy(bgCtx, dailyInputKey, inputTokens)
			pipe.Expire(bgCtx, dailyInputKey, 48*time.Hour)
		}
		if outputTokens > 0 {
			pipe.IncrBy(bgCtx, dailyOutputKey, outputTokens)
			pipe.Expire(bgCtx, dailyOutputKey, 48*time.Hour)
		}
		if cachedTokens > 0 {
			dailyCachedKey := fmt.Sprintf("aigw:status:daily:cached_tokens:%s", dateStr)
			pipe.IncrBy(bgCtx, dailyCachedKey, cachedTokens)
			pipe.Expire(bgCtx, dailyCachedKey, 48*time.Hour)
		}
		if cacheCreationTokens > 0 {
			dailyCacheCreationKey := fmt.Sprintf("aigw:status:daily:cache_creation_tokens:%s", dateStr)
			pipe.IncrBy(bgCtx, dailyCacheCreationKey, cacheCreationTokens)
			pipe.Expire(bgCtx, dailyCacheCreationKey, 48*time.Hour)
		}
		if cost > 0 {
			pipe.IncrByFloat(bgCtx, dailyCostKey, cost)
			pipe.Expire(bgCtx, dailyCostKey, 48*time.Hour)
		}

		_, _ = pipe.Exec(bgCtx)
	}()

	return nil
}

// Close rejects new work, cancels HTTP/Redis reporting and joins admitted work.
// It never closes the borrowed Redis client or a shared HTTP transport.
func (f *StatusCollectorFilter) Close() {
	f.closeOnce.Do(func() {
		f.mu.Lock()
		f.closed = true
		if f.cancel != nil {
			f.cancel()
		}
		f.mu.Unlock()
		f.wg.Wait()
	})
}

func (f *StatusCollectorFilter) startWorker() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	var batch []RequestMetric

	for {
		select {
		case <-f.ctx.Done():
			return
		case m := <-f.metricCh:
			batch = append(batch, m)
			if len(batch) >= 100 {
				f.flush(batch)
				batch = nil
			}
		case <-ticker.C:
			// periodic heartbeat even without requests (syncs circuit breaker state)
			f.flush(batch)
			batch = nil
		}
	}
}

func (f *StatusCollectorFilter) flush(batch []RequestMetric) {
	var openEndpoints []string
	var openServices []string
	if f.cbManager != nil {
		openEndpoints, openServices = f.cbManager.GetOpenBreakers()
	}

	payload := MetricsBatch{
		Metrics:       batch,
		OpenEndpoints: openEndpoints,
		OpenServices:  openServices,
	}
	if f.sink != nil {
		f.sink.ReportMetrics(payload)
		return
	}

	jsonData, err := json.Marshal(payload)
	if err != nil {
		f.logger.Error("failed to marshal metrics payload", zap.Error(err))
		return
	}

	urlStr := f.adminURL + "/api/v1/gateway/metrics"
	req, err := http.NewRequestWithContext(f.ctx, "POST", urlStr, bytes.NewReader(jsonData))
	if err != nil {
		f.logger.Error("failed to create metrics request", zap.Error(err))
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Sync-Token", f.syncToken)

	resp, err := f.httpClient.Do(req)
	if err != nil {
		f.logger.Warn("failed to send metrics to admin", zap.String("url", urlStr), zap.Error(err))
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		f.logger.Warn("admin returned non-ok status for metrics", zap.String("url", urlStr), zap.Int("status", resp.StatusCode))
	}
}
