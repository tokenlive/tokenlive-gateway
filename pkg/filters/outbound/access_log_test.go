package outbound

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/spf13/viper"
	"github.com/tokenlive/tokenlive-gateway/pkg/compensation"
	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/limiter"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestAccessLogCloseFlushesOnceAndRejectsLateBatchItems(t *testing.T) {
	v := viper.New()
	v.Set("access_log.clickhouse.enabled", true)
	v.Set("access_log.batch.batch_size", 100)
	v.Set("access_log.batch.flush_interval", time.Hour)
	queue := &accessLogCloseQueue{}
	f := NewAccessLogFilter(zap.NewNop(), nil, queue, &accessLogFailConn{}, v)
	if err := f.OnResponse(&core.GatewayContext{Model: "test", StartTime: time.Now()}); err != nil {
		t.Fatal(err)
	}
	f.Close()
	f.Close()
	queue.mu.Lock()
	defer queue.mu.Unlock()
	if len(queue.tasks) != 1 {
		t.Fatalf("Close lost or duplicated buffered batch: %d tasks", len(queue.tasks))
	}
	logs := queue.tasks[0].Payload["logs"].([]AccessLogItem)
	if len(logs) != 1 || logs[0].Model != "test" {
		t.Fatalf("unexpected shutdown batch: %+v", logs)
	}
	_ = f.OnResponse(&core.GatewayContext{Model: "late", StartTime: time.Now()})
	if len(f.logChan) != 0 {
		t.Fatal("closed batcher accepted a late access log")
	}
}

type accessLogFailConn struct{ clickhouse.Conn }

func (*accessLogFailConn) PrepareBatch(context.Context, string, ...driver.PrepareBatchOption) (driver.Batch, error) {
	return nil, errors.New("test sink unavailable")
}

type accessLogCloseQueue struct {
	compensation.Queue
	mu    sync.Mutex
	tasks []*compensation.CompensationTask
}

func (q *accessLogCloseQueue) Enqueue(_ context.Context, task *compensation.CompensationTask) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.tasks = append(q.tasks, task)
	return nil
}

func TestAccessLogRecordsSmartDecisionWithoutPrompt(t *testing.T) {
	sink, logs := observer.New(zap.InfoLevel)
	f := NewAccessLogFilter(zap.New(sink), nil, nil, nil, nil)
	g := &core.GatewayContext{
		Model: "smart", OriginalModel: "smart", StartTime: time.Now(),
		RawBody:      []byte("a-private-user-prompt"),
		SmartRouting: &core.SmartRoutingRecord{Model: "smart", Version: 1, JudgeModel: "judge", ExecutedModel: "strong", Reason: "judge_timeout"},
	}
	if err := f.OnResponse(g); err != nil {
		t.Fatal(err)
	}
	fields := logs.All()[0].ContextMap()
	value, ok := fields["smart_routing"]
	if !ok {
		t.Fatal("missing smart routing metadata")
	}
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"score":null`) || strings.Contains(string(data), "a-private-user-prompt") {
		t.Fatalf("invalid smart metadata: %s", data)
	}
}

func TestAccessLogFilter_RedactsAPIKey(t *testing.T) {
	coreObs, logs := observer.New(zap.InfoLevel)
	logger := zap.New(coreObs)
	f := NewAccessLogFilter(logger, nil, nil, nil, nil)

	gctx := &core.GatewayContext{
		OriginalModel: "gpt-4",
		Model:         "gpt-4",
		StartTime:     time.Now().Add(-100 * time.Millisecond),
		APIKey:        "sk-abcdefghijklmnopqrstuvwxyz12345678",
	}

	err := f.OnResponse(gctx)
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	if logs.Len() == 0 {
		t.Fatal("expected at least one log entry")
	}

	entry := logs.All()[0]
	apiKeyField := entry.ContextMap()["api_key"]
	if apiKeyField == nil {
		t.Fatal("expected api_key field in log entry")
	}

	apiKeyValue := apiKeyField.(string)
	// 不应是完整 key
	if apiKeyValue == "sk-abcdefghijklmnopqrstuvwxyz12345678" {
		t.Error("api_key should not be logged in plaintext")
	}
	// 应包含脱敏标记
	if !strings.Contains(apiKeyValue, "***") {
		t.Errorf("expected redacted key containing '***', got '%s'", apiKeyValue)
	}
	// 验证保留首尾各 4 字符
	expected := "sk-a***5678"
	if apiKeyValue != expected {
		t.Errorf("expected redacted key '%s', got '%s'", expected, apiKeyValue)
	}
}

func TestAccessLogFilterBuildsPortalIdentityFields(t *testing.T) {
	f := NewAccessLogFilter(zap.NewNop(), nil, nil, nil, nil)
	gctx := &core.GatewayContext{
		StartTime:   time.Now().Add(-50 * time.Millisecond),
		APIKey:      "tl_live_abcdefghijklmnopqrstuvwxyz123456",
		APIKeyID:    "ak_1",
		APIKeyHash:  "hash_1",
		WorkspaceID: "wsp_1",
		UserID:      "usr_1",
		Model:       "gpt-4o",
	}

	item := f.buildAccessLogItem(gctx)

	if item.WorkspaceID != "wsp_1" {
		t.Fatalf("WorkspaceID = %q, want wsp_1", item.WorkspaceID)
	}
	if item.APIKeyID != "ak_1" {
		t.Fatalf("APIKeyID = %q, want ak_1", item.APIKeyID)
	}
	if item.APIKeyHash != "hash_1" {
		t.Fatalf("APIKeyHash = %q, want hash_1", item.APIKeyHash)
	}
}

func TestAccessLogFilter_ClientDisconnectUsesInfoAndStatus499(t *testing.T) {
	coreObs, logs := observer.New(zap.InfoLevel)
	f := NewAccessLogFilter(zap.New(coreObs), nil, nil, nil, nil)
	gctx := &core.GatewayContext{
		Model:     "gpt-5.6-sol",
		StartTime: time.Now().Add(-100 * time.Millisecond),
		Err:       fmt.Errorf("%w: context canceled", core.ErrClientDisconnected),
	}

	if err := f.OnResponse(gctx); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if logs.FilterMessage("request canceled by client").Len() != 1 {
		t.Fatalf("expected one client cancellation info log, got %+v", logs.All())
	}
	if logs.FilterLevelExact(zap.ErrorLevel).Len() != 0 {
		t.Fatalf("client cancellation must not be logged as an error: %+v", logs.All())
	}

	item := f.buildAccessLogItem(gctx)
	if item.StatusCode != 499 {
		t.Fatalf("expected client cancellation status 499, got %d", item.StatusCode)
	}
}

func TestAccessLogFilter_RecordsActualHTTPStatusCodes(t *testing.T) {
	f := NewAccessLogFilter(zap.NewNop(), nil, nil, nil, nil)
	tests := []struct {
		name string
		err  error
		want int16
	}{
		{"success", nil, 200},
		{"client disconnect", fmt.Errorf("read: %w", core.ErrClientDisconnected), 499},
		{"client 401", core.NewClientError(401, "unauthorized"), 401},
		{"limiter 429", &limiter.HTTPError{Code: 429, Message: "rate limit"}, 429},
		{"upstream 502", core.NewUpstreamError(502, []byte("bad gateway"), false), 502},
		{"no available endpoint", core.ErrNoAvailableEndpoint, 503},
		{"generic error", errors.New("boom"), 500},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gctx := &core.GatewayContext{
				Model:     "gpt-4",
				StartTime: time.Now(),
				Err:       tc.err,
			}
			item := f.buildAccessLogItem(gctx)
			if item.StatusCode != tc.want {
				t.Errorf("StatusCode = %d, want %d", item.StatusCode, tc.want)
			}
		})
	}
}

func TestRedactKey(t *testing.T) {
	tests := []struct {
		name string
		key  string
		want string
	}{
		{"long key", "sk-abcdefghijklmnopqrstuvwxyz123456", "sk-a***3456"},
		{"8 chars", "12345678", "***"},
		{"short key", "abc", "***"},
		{"empty", "", "***"},
		{"7 chars", "1234567", "***"},
		{"9 chars", "123456789", "1234***6789"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := redactKey(tt.key)
			if got != tt.want {
				t.Errorf("redactKey(%q) = %q, want %q", tt.key, got, tt.want)
			}
		})
	}
}
