package outbound

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

func TestStatusCollectorCloseCancelsHTTPWorkerAndRejectsNewMetrics(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer server.Close()
	defer close(release)
	f := NewStatusCollectorFilter(nil, nil, server.URL, "token", zap.NewNop(), false)
	// A full batch triggers reporting immediately, without waiting on heartbeat.
	for range 100 {
		if err := f.OnResponse(&core.GatewayContext{Model: "test"}); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("worker did not begin its HTTP report")
	}
	done := make(chan struct{})
	go func() { f.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close did not cancel and join HTTP reporting")
	}
	f.Close()
	before := len(f.metricCh)
	_ = f.OnResponse(&core.GatewayContext{Model: "late"})
	if len(f.metricCh) != before {
		t.Fatal("closed collector admitted a late metric")
	}
}

func TestStatusCollectorCloseCancelsInflightRedisPipeline(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), PoolSize: 1})
	defer rdb.Close()
	hook := &cancelPipelineHook{started: make(chan struct{}), canceled: make(chan struct{})}
	rdb.AddHook(hook)
	f := NewStatusCollectorFilter(rdb, nil, "", "", zap.NewNop(), false)
	_ = f.OnResponse(&core.GatewayContext{Model: "test"})
	<-hook.started
	done := make(chan struct{})
	go func() { f.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close did not cancel/join in-flight Redis reporting")
	}
	<-hook.canceled
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
}

type cancelPipelineHook struct{ started, canceled chan struct{} }

func (*cancelPipelineHook) DialHook(next redis.DialHook) redis.DialHook          { return next }
func (*cancelPipelineHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }
func (h *cancelPipelineHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if len(cmds) == 0 || cmds[0].Name() != "incr" {
			return next(ctx, cmds)
		}
		close(h.started)
		<-ctx.Done()
		close(h.canceled)
		return ctx.Err()
	}
}

func TestStatusCollectorCloseJoinsRedisWritesAndClosesAdmission(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), PoolSize: 1, MaxConcurrentDials: 1})
	defer rdb.Close()
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
	f := NewStatusCollectorFilter(rdb, nil, "", "", zap.NewNop(), false)
	var callers sync.WaitGroup
	for range 8 {
		callers.Add(1)
		go func() { defer callers.Done(); _ = f.OnResponse(&core.GatewayContext{Model: "test"}) }()
	}
	f.Close()
	callers.Wait()
	f.Close()
	before := mr.CommandCount()
	for range 10 {
		_ = f.OnResponse(&core.GatewayContext{Model: "late"})
	}
	if got := mr.CommandCount(); got != before {
		t.Fatalf("closed collector issued more Redis commands: %d -> %d", before, got)
	}
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("collector closed borrowed Redis: %v", err)
	}
}

func TestStatusCollectorFilter_OnResponse(t *testing.T) {
	// 1. 初始化 miniredis 和 redis client
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
	})
	defer rdb.Close()

	f := NewStatusCollectorFilter(rdb, nil, "", "", nil, false)

	t.Run("Record success model and endpoints history", func(t *testing.T) {
		gctx := &core.GatewayContext{
			Ctx:          context.Background(),
			Request:      httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
			Model:        "gpt-4",
			Err:          nil,
			InputTokens:  10,
			OutputTokens: 20,
			Cost:         0.05,
			History: []core.AttemptRecord{
				{
					EndpointID: "ep-1",
					Provider:   "provider-a",
					Success:    false, // 第一次尝试失败，会触发 failover
				},
				{
					EndpointID: "ep-2",
					Provider:   "provider-b",
					Success:    true, // 第二次尝试成功
				},
			},
		}

		err := f.OnResponse(gctx)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// 等待异步协程执行完毕
		time.Sleep(100 * time.Millisecond)

		minute := time.Now().Unix() / 60
		dateStr := time.Now().Format("2006-01-02")

		getVal := func(k string) string {
			v, _ := mr.Get(k)
			return v
		}

		// 校验 Model 维度 (Success)
		modelKey := fmt.Sprintf("aigw:status:model:gpt-4:%d:s", minute)
		if val := getVal(modelKey); val != "1" {
			t.Errorf("expected model success count to be 1, got %q", val)
		}

		// 校验 Endpoint 1 (Fail)
		ep1Key := fmt.Sprintf("aigw:status:endpoint:ep-1:%d:f", minute)
		if val := getVal(ep1Key); val != "1" {
			t.Errorf("expected endpoint ep-1 fail count to be 1, got %q", val)
		}

		// 校验 Endpoint 2 (Success)
		ep2Key := fmt.Sprintf("aigw:status:endpoint:ep-2:%d:s", minute)
		if val := getVal(ep2Key); val != "1" {
			t.Errorf("expected endpoint ep-2 success count to be 1, got %q", val)
		}

		// 校验 Provider A (Fail)
		provAKey := fmt.Sprintf("aigw:status:provider:provider-a:%d:f", minute)
		if val := getVal(provAKey); val != "1" {
			t.Errorf("expected provider-a fail count to be 1, got %q", val)
		}
		dailyProvAKey := fmt.Sprintf("aigw:status:daily:provider:provider-a:%s:f", dateStr)
		if val := getVal(dailyProvAKey); val != "1" {
			t.Errorf("expected daily provider-a fail count to be 1, got %q", val)
		}
		if ttl := mr.TTL(dailyProvAKey); ttl <= 24*time.Hour || ttl > 48*time.Hour {
			t.Errorf("expected daily provider-a TTL in (24h, 48h], got %v", ttl)
		}

		// 校验 Provider B (Success)
		provBKey := fmt.Sprintf("aigw:status:provider:provider-b:%d:s", minute)
		if val := getVal(provBKey); val != "1" {
			t.Errorf("expected provider-b success count to be 1, got %q", val)
		}
		dailyProvBKey := fmt.Sprintf("aigw:status:daily:provider:provider-b:%s:s", dateStr)
		if val := getVal(dailyProvBKey); val != "1" {
			t.Errorf("expected daily provider-b success count to be 1, got %q", val)
		}

		// 校验自然日统计项
		dailyReqKey := fmt.Sprintf("aigw:status:daily:req:%s", dateStr)
		if val := getVal(dailyReqKey); val != "1" {
			t.Errorf("expected daily req count to be 1, got %q", val)
		}

		dailyCostKey := fmt.Sprintf("aigw:status:daily:cost:%s", dateStr)
		if val := getVal(dailyCostKey); val != "0.05" {
			t.Errorf("expected daily cost to be 0.05, got %q", val)
		}
	})
}

func TestStatusCollectorFilter_ClientDisconnectAfterSuccessfulAttemptCountsAsSuccess(t *testing.T) {
	metricCh := make(chan RequestMetric, 1)
	f := &StatusCollectorFilter{metricCh: metricCh}
	f.SetIncludeClientDisconnect(true)
	gctx := &core.GatewayContext{
		Ctx:          context.Background(),
		Request:      httptest.NewRequest(http.MethodPost, "/v1/responses", nil),
		Model:        "gpt-5.6-sol",
		Err:          fmt.Errorf("%w: context canceled", core.ErrClientDisconnected),
		InputTokens:  100,
		OutputTokens: 20,
		Cost:         0.25,
		TTFT:         250 * time.Millisecond,
		StartTime:    time.Now().Add(-2 * time.Second),
		SelectedEndpoint: &core.Endpoint{
			ID:       "ep-joycode",
			Provider: "JoyCode",
		},
		History: []core.AttemptRecord{
			{EndpointID: "ep-joycode", Provider: "JoyCode", Success: true},
		},
	}

	if err := f.OnResponse(gctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	select {
	case metric := <-metricCh:
		if !metric.Success {
			t.Fatalf("client disconnect after a successful upstream attempt must count as success, got %+v", metric)
		}
		if metric.InputTokens != 100 || metric.OutputTokens != 20 || metric.Cost != 0.25 {
			t.Fatalf("client disconnect usage must still be reported, got %+v", metric)
		}
		if metric.TTFTMs != 250 || metric.DurationMs <= 0 {
			t.Fatalf("client disconnect performance must still be reported, got %+v", metric)
		}
	default:
		t.Fatal("client disconnect usage must still emit a metric")
	}
}

func TestStatusCollectorFilter_ClientDisconnectRemainsExcludedByDefault(t *testing.T) {
	metricCh := make(chan RequestMetric, 1)
	f := &StatusCollectorFilter{metricCh: metricCh}
	gctx := &core.GatewayContext{
		Ctx:     context.Background(),
		Request: httptest.NewRequest(http.MethodPost, "/v1/responses", nil),
		Model:   "gpt-5.6-sol",
		Err:     fmt.Errorf("%w: context canceled", core.ErrClientDisconnected),
	}

	if err := f.OnResponse(gctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	select {
	case metric := <-metricCh:
		t.Fatalf("default gateway mode must keep excluding client disconnect metrics, got %+v", metric)
	default:
	}
}

func TestStatusCollectorFilter_CompletedClientDisconnectWritesModelAndEndpointStatusByDefault(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	f := NewStatusCollectorFilter(rdb, nil, "", "", nil, false)
	gctx := &core.GatewayContext{
		Ctx:          context.Background(),
		Request:      httptest.NewRequest(http.MethodPost, "/v1/responses", nil),
		Model:        "gpt-5.6-sol",
		Err:          fmt.Errorf("%w: context canceled", core.ErrClientDisconnected),
		InputTokens:  100,
		OutputTokens: 20,
		Tags: map[string]string{
			"response_completed_sent": "true",
		},
		SelectedEndpoint: &core.Endpoint{
			ID:       "ep-joycode",
			Provider: "JoyCode",
		},
		History: []core.AttemptRecord{
			{EndpointID: "ep-joycode", Provider: "JoyCode", Success: true},
		},
	}

	if err := f.OnResponse(gctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	time.Sleep(100 * time.Millisecond)

	minute := time.Now().Unix() / 60
	modelKey := fmt.Sprintf("aigw:status:model:gpt-5.6-sol:%d:s", minute)
	if val, _ := mr.Get(modelKey); val != "1" {
		t.Fatalf("completed client disconnect must write model success status, got %q", val)
	}
	endpointKey := fmt.Sprintf("aigw:status:endpoint:ep-joycode:%d:s", minute)
	if val, _ := mr.Get(endpointKey); val != "1" {
		t.Fatalf("completed client disconnect must write endpoint success status, got %q", val)
	}
}

func TestStatusCollectorFilter_OnResponseIncludesProviderInMemoryMetric(t *testing.T) {
	metricCh := make(chan RequestMetric, 1)
	f := &StatusCollectorFilter{metricCh: metricCh}
	gctx := &core.GatewayContext{
		Ctx:     context.Background(),
		Request: httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
		Model:   "gpt-4",
		SelectedEndpoint: &core.Endpoint{
			ID:       "ep-1",
			Provider: "openai",
		},
	}

	if err := f.OnResponse(gctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	select {
	case metric := <-metricCh:
		if metric.Provider != "openai" {
			t.Fatalf("expected provider openai, got %q", metric.Provider)
		}
	default:
		t.Fatal("expected a metric to be queued")
	}
}

func TestCollectEndpointPerfWriteAttributesOnlyWinningEndpoint(t *testing.T) {
	start := time.Now().Add(-2 * time.Second)
	gctx := &core.GatewayContext{
		Err:          nil,
		TTFT:         250 * time.Millisecond,
		OutputTokens: 40,
		StartTime:    start,
		SelectedEndpoint: &core.Endpoint{
			ID: "ep-2",
		},
		History: []core.AttemptRecord{
			{EndpointID: "ep-1", Success: false},
			{EndpointID: "ep-2", Success: true},
		},
	}

	perf := collectEndpointPerfWrite(gctx)
	if perf.EndpointID != "ep-2" {
		t.Fatalf("expected winning endpoint ep-2, got %q", perf.EndpointID)
	}
	if perf.TTFTMs != 250 {
		t.Fatalf("expected ttft 250ms, got %d", perf.TTFTMs)
	}
	if perf.Output != 40 {
		t.Fatalf("expected output tokens on winning endpoint only, got %d", perf.Output)
	}
	if perf.DurationMs <= 0 {
		t.Fatalf("expected positive duration, got %d", perf.DurationMs)
	}
}

func TestStatusCollectorFilter_OnResponse_DoesNotCreditFailedRetryWithTokens(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	f := NewStatusCollectorFilter(rdb, nil, "", "", nil, false)
	gctx := &core.GatewayContext{
		Ctx:          context.Background(),
		Request:      httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
		Model:        "gpt-4",
		Err:          nil,
		TTFT:         180 * time.Millisecond,
		OutputTokens: 30,
		StartTime:    time.Now().Add(-1500 * time.Millisecond),
		SelectedEndpoint: &core.Endpoint{
			ID: "ep-2",
		},
		History: []core.AttemptRecord{
			{EndpointID: "ep-1", Success: false},
			{EndpointID: "ep-2", Success: true},
		},
	}

	if err := f.OnResponse(gctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	time.Sleep(100 * time.Millisecond)

	minute := time.Now().Unix() / 60
	if val, _ := mr.Get(fmt.Sprintf("aigw:status:endpoint:ep-1:%d:out", minute)); val != "" {
		t.Fatalf("failed retry must not receive output tokens, got %q", val)
	}
	if val, _ := mr.Get(fmt.Sprintf("aigw:status:endpoint:ep-1:%d:ttft_sum", minute)); val != "" {
		t.Fatalf("failed retry must not receive ttft, got %q", val)
	}
	if val, _ := mr.Get(fmt.Sprintf("aigw:status:endpoint:ep-2:%d:out", minute)); val != "30" {
		t.Fatalf("expected winning endpoint output 30, got %q", val)
	}
	if val, _ := mr.Get(fmt.Sprintf("aigw:status:endpoint:ep-2:%d:ttft_sum", minute)); val != "180" {
		t.Fatalf("expected winning endpoint ttft_sum 180, got %q", val)
	}
	if val, _ := mr.Get(fmt.Sprintf("aigw:status:endpoint:ep-2:%d:ttft_cnt", minute)); val != "1" {
		t.Fatalf("expected winning endpoint ttft_cnt 1, got %q", val)
	}
	if val, _ := mr.Get(fmt.Sprintf("aigw:status:model:gpt-4:%d:out", minute)); val != "30" {
		t.Fatalf("expected model output 30, got %q", val)
	}
	if val, _ := mr.Get(fmt.Sprintf("aigw:status:model:gpt-4:%d:ttft_sum", minute)); val != "180" {
		t.Fatalf("expected model ttft_sum 180, got %q", val)
	}
}

func TestRequestMetricJSONKeepsLegacyFieldsWithoutNewKeys(t *testing.T) {
	raw, err := json.Marshal(RequestMetric{
		Time:         1,
		Model:        "gpt-4",
		Success:      true,
		InputTokens:  10,
		OutputTokens: 20,
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var payload map[string]interface{}
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if payload["model"] != "gpt-4" {
		t.Fatalf("expected model gpt-4, got %#v", payload["model"])
	}
	if _, ok := payload["endpoint_id"]; ok {
		t.Fatalf("empty endpoint_id should be omitted, payload=%v", payload)
	}
	if _, ok := payload["ttft_ms"]; ok {
		t.Fatalf("zero ttft_ms should be omitted, payload=%v", payload)
	}

	legacy := []byte(`{"time":1,"model":"gpt-4","success":true,"input_tokens":10,"output_tokens":20}`)
	var decoded RequestMetric
	if err := json.Unmarshal(legacy, &decoded); err != nil {
		t.Fatalf("legacy payload must still decode: %v", err)
	}
	if decoded.Model != "gpt-4" || decoded.OutputTokens != 20 || decoded.EndpointID != "" {
		t.Fatalf("unexpected legacy decode: %+v", decoded)
	}
}

func TestStatusCollectorFilter_OnResponse_HTTP(t *testing.T) {
	var receivedPayload struct {
		Metrics       []RequestMetric `json:"metrics"`
		OpenEndpoints []string        `json:"open_endpoints"`
		OpenServices  []string        `json:"open_services"`
	}
	var receivedToken string

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedToken = r.Header.Get("X-Sync-Token")
		if r.URL.Path == "/api/v1/gateway/metrics" && r.Method == http.MethodPost {
			_ = json.NewDecoder(r.Body).Decode(&receivedPayload)
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	logger := zap.NewNop()

	f := NewStatusCollectorFilter(nil, nil, ts.URL, "test-token", logger, false)
	defer f.cancel()

	gctx := &core.GatewayContext{
		Ctx:          context.Background(),
		Request:      httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil),
		Model:        "gpt-4",
		Err:          nil,
		InputTokens:  10,
		OutputTokens: 20,
		Cost:         0.05,
		History: []core.AttemptRecord{
			{
				EndpointID: "ep-1",
				Success:    true,
			},
		},
	}

	err := f.OnResponse(gctx)
	if err != nil {
		t.Fatalf("OnResponse failed: %v", err)
	}

	f.flush([]RequestMetric{
		{
			Time:        time.Now().Unix(),
			Model:       gctx.Model,
			Success:     true,
			InputTokens: 10,
		},
	})

	if receivedToken != "test-token" {
		t.Errorf("expected token 'test-token', got %q", receivedToken)
	}
	if len(receivedPayload.Metrics) != 1 || receivedPayload.Metrics[0].Model != "gpt-4" {
		t.Errorf("unexpected metrics payload: %+v", receivedPayload)
	}
}

type recordingMetricsSink struct {
	batches []MetricsBatch
}

func (s *recordingMetricsSink) ReportMetrics(batch MetricsBatch) {
	s.batches = append(s.batches, batch)
}

func TestStatusCollectorFilter_FlushUsesInProcessSink(t *testing.T) {
	httpHits := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpHits++
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(ts.Close)

	sink := &recordingMetricsSink{}
	f := NewStatusCollectorFilter(nil, nil, ts.URL, "test-token", zap.NewNop(), false)
	f.SetMetricsSink(sink)
	t.Cleanup(func() {
		if f.cancel != nil {
			f.cancel()
		}
	})

	f.flush([]RequestMetric{{
		Time:        time.Now().Unix(),
		Model:       "gpt-4",
		Success:     true,
		InputTokens: 10,
	}})

	if httpHits != 0 {
		t.Fatalf("in-process sink still posted HTTP metrics: %d", httpHits)
	}
	if len(sink.batches) != 1 || len(sink.batches[0].Metrics) != 1 || sink.batches[0].Metrics[0].Model != "gpt-4" {
		t.Fatalf("unexpected sink batches: %+v", sink.batches)
	}
}
