# Google Gemini Interactions API 集成实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在 `tokenlive-gateway` 与 `tokenlive-admin` 中原生透传集成 Google Gemini Interactions API（`/v1/interactions` 与 `/v1beta/interactions` 全生命周期 + 有状态绑定与端点钉死 + 精确一次防重计费），并确保 `tokenlive-standalone` 一体化装配回归通过。

**Architecture:** 采用单 `RequestTypeGeminiInteractions` 统一进入 Engine Pipeline，结合 `GatewayContext.InteractionOp` 对控制类操作（`get`/`cancel`/`delete`）与创建操作（`create`）执行入站分级，并通过统一 `core.StateStore`（Memory/Redis）维护 `InteractionBinding`、归属校验、`PinnedEndpointRouter` 防漂移钉死与 `TokenSettlementFilter` 原子防重结算。

**Tech Stack:** Go 1.27 (Gin, Viper, go-redis/v9, miniredis/v2, testify), Vue 3 + Ant Design Vue (Node `--test`, Prettier).

**Spec:** [/Users/chenzhiguo/Projects/tokenlive-gateway/docs/specs/2026-12-10-gemini-interactions-api-design.md](/Users/chenzhiguo/Projects/tokenlive-gateway/docs/specs/2026-12-10-gemini-interactions-api-design.md)

## Global Constraints

- **绝对禁止 Commit / Push**：严禁执行任何 `git commit`、`git push` 或其他版本固化命令，所有变更保持在本地工作区由用户手动提交。
- **范围约束**：仅做 Gemini 原生透传，不做跨协议翻译；一期不支持请求体传 `agent` 字段（返回 `400`）；不引入主动后台轮询上游的对账 worker。
- **StateStore 统一契约**：`core.StateStore` 必须同时在 Memory 与 Redis 实现完全一致的语义，调用方禁止按具体存储类型做类型断言；上游 `Endpoint.APIKey` 仅存储 SHA-256 哈希，严禁明文入库。
- **单一计费账本**：所有真实计费强一致经由 `TokenSettlementFilter` → ClickHouse `AccessLogFilter` 单一路径，杜绝重复扣费与重复 Metrics 累加。
- **前端代码格式**：修改 `tokenlive-admin/frontend` 下的 `.vue` / `.js` 文件后，必须运行 `prettier` 格式化并通过 `--check` 校验。

## Review Focus

- **URL 编码 `interaction_id` 与 `GET` 密钥防泄露**：`:id` 含特殊字符时入站 `PathUnescape`、上游 `PathEscape`；`GET /interactions/:id` 只透传白名单查询参数（`stream`、`last_event_id`、`include_input`），严禁把客户端 `?key=` / `?api_key=` 透传给上游（钉死在 Task 2 & Task 6）。
- **Alias + 上游 `RealModel` 三段映射保真**：`create` 请求经历“客户端别名 → 逻辑 `model_code` → `ProviderInvoker` 临时改写 `EffectiveModel()`”，写入 `InteractionBinding.Model` 的必须是解析后的逻辑 `model_code`，否则后续 `GET`/续聊无法查到端点或策略（钉死在 Task 5 & Task 8）。
- **入站限流预估 `gctx.InputTokens` 污染异步非终态返回**：`RateLimitFilter` 入站会写入估算的 `gctx.InputTokens`；`background: true` 返回 `in_progress` 且无上游真实 `usage` 时，必须通过 `gctx.UsageObserved == false` 识别并清零、退回限流预扣，绝不能将估算值当真值结算或抢占 `usage_settled`（钉死在 Task 1 & Task 7）。
- **并发 `GET /interactions/{id}` 竞态防重结算**：后台任务完成后并发多个 `GET` 同时观测到完整 `usage`，仅 `ClaimInteractionUsageSettlement` 原子 CAS 胜出者执行扣款、限流记账与非零 Metrics/AccessLog 上报，其余调用方必须全量归零 tokens 与 `Cost`（钉死在 Task 3 & Task 7）。
- **SSE 流中途断连与重试脏状态清理**：(a) 流式 `create` 在首帧 `interaction.created` 即时落库绑定，确保流中途断连后仍可凭 `id` 续传或取消；(b) attempt 失败重试前 `ResetAttempt` 必须清空 `interaction_id`、`interaction_terminal_sent`、`interaction_status` 与 `UsageObserved`（钉死在 Task 5 & Task 6）。

---

### Task 1: Interactions Usage 解码器与真实观测标记

**Files:**
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/usage/usage.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/usage/decoders.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/usage/decoders_test.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/context.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/context_usage.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/types_test.go`

**Interfaces:**
- Consumes: `usage.Observation`, `usage.Tokens.Observe(o Observation) Tokens`
- Produces:
  - `usage.GeminiInteractions(data string) usage.Observation`
  - `func (o usage.Observation) IsZero() bool`
  - `GatewayContext.UsageObserved bool`（在 `ObserveUsage` 检测到 `!update.IsZero()` 时置 `true`，`ResetAttempt` 重置为 `false`）

- [ ] **Step 1: Write failing tests in `pkg/usage/decoders_test.go` and `pkg/core/types_test.go`**

```go
func TestGeminiInteractions_TopLevelAndNestedSSE(t *testing.T) {
	// 1) 非流式顶层 usage: input(11)+tool(4)=15, output(90)+thought(245)=335, cached=6
	nonStream := `{"id":"v1_1","status":"completed","usage":{"total_input_tokens":11,"total_tool_use_tokens":4,"total_output_tokens":90,"total_thought_tokens":245,"total_cached_tokens":6,"total_tokens":350}}`
	var tok1 usage.Tokens
	tok1.Observe(usage.GeminiInteractions(nonStream))
	if tok1.InputTokens != 15 || tok1.OutputTokens != 335 || tok1.CachedTokens != 6 {
		t.Fatalf("unexpected nonStream tokens: %+v", tok1)
	}

	// 2) SSE interaction.completed 嵌套 interaction.usage + thought only
	sse := `{"event_type":"interaction.completed","interaction":{"id":"v1_2","status":"incomplete","usage":{"total_input_tokens":20,"total_output_tokens":0,"total_thought_tokens":18,"total_cached_tokens":5}}}`
	var tok2 usage.Tokens
	tok2.Observe(usage.GeminiInteractions(sse))
	if tok2.InputTokens != 20 || tok2.OutputTokens != 18 || tok2.CachedTokens != 5 {
		t.Fatalf("unexpected sse tokens: %+v", tok2)
	}

	// 3) 无 usage / 非法 JSON 不返回有效观测
	if !usage.GeminiInteractions(`{"event_type":"interaction.created","interaction":{"id":"v1_3","status":"in_progress"}}`).IsZero() {
		t.Fatal("expected zero observation for interaction.created without usage")
	}
	if !usage.GeminiInteractions("not-json").IsZero() {
		t.Fatal("expected zero observation for invalid json")
	}
}

func TestGatewayContext_ObserveUsageSetsUsageObserved(t *testing.T) {
	gctx := &GatewayContext{InputTokens: 99} // 模拟入站预估
	gctx.ObserveUsage(usage.GeminiInteractions(`{"status":"in_progress"}`))
	if gctx.UsageObserved {
		t.Fatal("zero observation must not mark UsageObserved")
	}
	gctx.ObserveUsage(usage.GeminiInteractions(`{"usage":{"total_input_tokens":10,"total_output_tokens":5}}`))
	if !gctx.UsageObserved || gctx.InputTokens != 10 || gctx.OutputTokens != 5 {
		t.Fatalf("expected UsageObserved=true with (10,5), got (%v,%d,%d)", gctx.UsageObserved, gctx.InputTokens, gctx.OutputTokens)
	}
	gctx.ResetAttempt()
	if gctx.UsageObserved {
		t.Fatal("ResetAttempt must reset UsageObserved")
	}
}
```

- [ ] **Step 2: Run tests to verify failure**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-gateway && go test ./pkg/usage/... ./pkg/core/... -run "TestGeminiInteractions|TestGatewayContext_ObserveUsageSetsUsageObserved" -v`
Expected: FAIL (`usage.GeminiInteractions` / `UsageObserved` undefined)

- [ ] **Step 3: Implement `GeminiInteractions` decoder and `UsageObserved` tracking**
  - 在 `pkg/usage/usage.go` 新增 `func (o Observation) IsZero() bool`（四个 `*int` 指针均为 `nil` 返回 `true`）。
  - 在 `pkg/usage/decoders.go` 新增 `func GeminiInteractions(data string) Observation`：解析顶层 `usage` 或嵌套 `interaction.usage`；若 `total_input_tokens != nil || total_tool_use_tokens != nil`，则合并二者和写入 `input`；若 `total_output_tokens != nil || total_thought_tokens != nil`，则合并二者和写入 `output`；直接映射 `total_cached_tokens` 到 `cached`。
  - 在 `pkg/core/context.go` 添加 `UsageObserved bool`，并在 `ResetAttempt()` 中重置 `c.UsageObserved = false`；在 `pkg/core/context_usage.go` 的 `ObserveUsage` 中，仅当 `!update.IsZero()` 时设置 `c.UsageObserved = true`。

- [ ] **Step 4: Run tests to verify pass**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-gateway && go test ./pkg/usage/... ./pkg/core/... -run "TestGeminiInteractions|TestGatewayContext_ObserveUsageSetsUsageObserved" -v`
Expected: PASS

---

### Task 2: 核心类型、错误格式、入口路由、鉴权脱敏与请求解析校验

**Files:**
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/types.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/types_test.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/context.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/error_format.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/engine_request.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/engine_test.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/internal/router/llm.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/internal/handler/llm_handler.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/internal/handler/gemini_models.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/internal/handler/llm_handler_test.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/internal/middleware/auth.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/internal/middleware/log.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/inbound/validate.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/inbound/validate_test.go`

**Interfaces:**
- Produces:
  - `core.RequestTypeGeminiInteractions RequestType = "gemini_interactions"`
  - `core.InteractionOp` (`InteractionOpCreate`, `InteractionOpGet`, `InteractionOpCancel`, `InteractionOpDelete`)
  - `core.InteractionHTTPError` + `core.NewInteractionHTTPError(code int, message string) *InteractionHTTPError`（实现 `Error() string`, `Code() int`, `Retryable() bool { return false }`）
  - `core.GatewayContext` 字段：`InteractionOp`, `InteractionID`, `PreviousInteractionID`, `InteractionStore *bool`, `InteractionBackground bool`, `InteractionBindingTTL time.Duration`, `PinnedEndpointID`, `PinnedProviderCode`, `PinnedUpstreamKeyHash`, `PinEndpointRequired bool`, `PreviousInteractionUnbound bool`, `InteractionUsageSettled bool`, `OnInteractionCreated func(interactionID string)`；`perAttemptTagKeys` 新增 `"interaction_id"`, `"interaction_terminal_sent"`, `"interaction_status"`
  - `LLMHandler.GeminiInteractions(c *gin.Context)` 与 `/v1` + `/v1beta` 4 路由

- [ ] **Step 1: Write failing tests covering compatibility, parsing, error formatting, auth, model listing, and validation**
  - 在 `pkg/core/types_test.go`：
    - `TestEndpoint_SupportsRequestType_GeminiInteractionsCompat`：验证 `ProtocolGemini` 声明 `gemini_generate_content` 时自动支持 `gemini_interactions`；仅声明 `gemini_interactions` 时支持 `gemini_interactions` 且拒绝 `gemini_generate_content`；`ProtocolOpenAI` 拒绝 `gemini_interactions`。
  - 在 `pkg/core/engine_test.go`：
    - `TestParseRequest_GeminiInteractionsLifecycle`：测试 `POST /v1/interactions`（`model`, `stream`, `previous_interaction_id`, `store`, `background`）、`GET /v1beta/interactions/int%2F1?stream=true&key=client-secret`（验证 `InteractionID == "int/1"`、`IsStream == true`、`APIKey == "client-secret"`）、`POST /v1beta/interactions/int_1/cancel`、`DELETE /v1/interactions/int_1`，以及 `x-goog-api-key` 提取。
    - `TestErrorFormatter_GeminiInteractions`：断言 `404` JSON 输出 `{"error":{"code":404,"message":...,"status":"NOT_FOUND"}}` 与 SSE 错误帧 `event: error` + `event_type: "error"`。
  - 在 `pkg/filters/inbound/validate_test.go`：
    - `TestValidateFilter_GeminiInteractions`：覆盖 `create` 缺 `model`（400）、带 `agent` 无 `model` 返回明确不支持托管 Agent（400）、`input` 缺失/空串/空数组（400）、`background:true` + `store:false`（400）、合法 `create`（pass）、以及 `get`/`cancel`/`delete` 含 `InteractionID`（pass）与空 `InteractionID`（400）。
  - 在 `internal/handler/llm_handler_test.go`：
    - 验证仅启用 `gemini_interactions` 的 Gemini 模型也能出现在 `listGeminiModels` 结果中。

- [ ] **Step 2: Run targeted tests to verify failure**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-gateway && go test ./pkg/core/... ./pkg/filters/inbound/... ./internal/handler/... -run "TestEndpoint_SupportsRequestType_GeminiInteractions|TestParseRequest_GeminiInteractions|TestErrorFormatter_GeminiInteractions|TestValidateFilter_GeminiInteractions|TestListModels" -v`
Expected: FAIL

- [ ] **Step 3: Implement core types, routing, parsing, error formatting, auth & validation**
  - `pkg/core/types.go`：新增 `RequestTypeGeminiInteractions`；更新 `protocolSupportsRequestType`（`ProtocolGemini` 允许 `gemini_generate_content` 与 `gemini_interactions`）和 `SupportsRequestType`（`ep.Protocol() == ProtocolGemini && ep.declaresRequestType(RequestTypeGeminiGenerateContent) && rt == RequestTypeGeminiInteractions` 返回 `true`）。
  - `pkg/core/context.go`：定义 `InteractionOp` 常量、向 `GatewayContext` 添加交互与钉死字段、并在 `perAttemptTagKeys` 注册 `"interaction_id"`, `"interaction_terminal_sent"`, `"interaction_status"`。
  - `pkg/core/error_format.go`：实现 `InteractionHTTPError` 及 `geminiInteractionsErrorFormatter`，在 `ErrorFormatterForRequestType` 注册 `case RequestTypeGeminiInteractions:`。
  - `pkg/core/engine_request.go`：更新 `resolveRequestType`、`parseRequest`（识别 4 种方法与路径，处理 `PathUnescape`、query `stream=true`、`x-goog-api-key`/`?key=` 及 POST JSON 字段）。
  - `internal/router/llm.go` & `internal/handler/llm_handler.go`：在 `InitLLMRouter` 与 `InitGeminiRouter` 注册 4 条 `/interactions*` 路由并委托 `GeminiInteractions`。
  - `internal/handler/gemini_models.go`：放宽 `listGeminiModels` 筛选支持 `gemini_generate_content` 或 `gemini_interactions`，动态构造 `SupportedGenerationMethods`。
  - `internal/middleware/auth.go` & `internal/middleware/log.go`：将 `/v1/interactions*` 与 `/v1beta/interactions*` 加入 `extractAPIKey` 的 Gemini 原生路径；`shouldLogRequestBody` 排除 `/v1beta/`。
  - `pkg/filters/inbound/validate.go`：在顶部 `gctx.Model == ""` 之前先检查 `create` 传 `agent` 无 `model` 的明确报错；在 `switch gctx.RequestType` 增加 `RequestTypeGeminiInteractions` 分支校验 `input`、`background+store` 与 `InteractionID`。

- [ ] **Step 4: Run tests to verify pass**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-gateway && go test ./pkg/core/... ./pkg/filters/inbound/... ./internal/handler/... ./internal/middleware/... -v`
Expected: PASS

---

### Task 3: `StateStore` 绑定与原子防重结算契约（Memory + Redis + 测试 Mock）

**Files:**
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/invoker.go`
- Create: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/store/lua/claim_interaction_usage.lua`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/store/redis.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/store/redis_test.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/store/memory.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/store/memory_test.go`
- Modify (test mocks for interface compliance):
  - `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/mock_test.go`
  - `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/engine_chaos_test.go`
  - `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/invoker/cluster_test.go`
  - `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/lbs/least_latency_test.go`
  - `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/limiter/cost_test.go`
  - `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/limiter/request_test.go`
  - `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/outbound/token_settlement_test.go`
  - `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/outbound/smart_burst_settlement_test.go`
  - `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/inbound/filter_test.go`
  - `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/inbound/limit_test.go`

**Interfaces:**
- Produces in `pkg/core/invoker.go`:
  - `type InteractionBinding struct { InteractionID, EndpointID, ProviderCode, UpstreamKeyHash, Model, Tenant, UserID, APIKeyHash string; Background, UsageSettled bool; CreatedAt time.Time }`
  - `StateStore` methods:
    - `SaveInteractionBinding(ctx context.Context, binding *InteractionBinding, ttl time.Duration) error`
    - `GetInteractionBinding(ctx context.Context, interactionID string) (*InteractionBinding, error)`
    - `DeleteInteractionBinding(ctx context.Context, interactionID string) error`
    - `ClaimInteractionUsageSettlement(ctx context.Context, interactionID string, ttl time.Duration) (bool, error)`

- [ ] **Step 1: Write failing tests in `pkg/store/memory_test.go` and `pkg/store/redis_test.go`**

```go
func TestMemory_InteractionBindingLifecycleAndConcurrentClaim(t *testing.T) {
	s := NewMemoryStateStore()
	defer s.Close()
	ctx := context.Background()

	b := &core.InteractionBinding{
		InteractionID: "int_1", EndpointID: "ep_1", ProviderCode: "gemini",
		UpstreamKeyHash: "khash", Model: "gemini-2.5-flash", Tenant: "t1", Background: true,
	}
	require.NoError(t, s.SaveInteractionBinding(ctx, b, time.Minute))
	got, err := s.GetInteractionBinding(ctx, "int_1")
	require.NoError(t, err)
	require.Equal(t, "ep_1", got.EndpointID)

	// 并发 16 协程抢占，必须且仅 1 个返回 true
	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			claimed, cerr := s.ClaimInteractionUsageSettlement(ctx, "int_1", time.Minute)
			require.NoError(t, cerr)
			if claimed {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()
	require.Equal(t, int32(1), wins.Load())

	require.NoError(t, s.DeleteInteractionBinding(ctx, "int_1"))
	got, err = s.GetInteractionBinding(ctx, "int_1")
	require.NoError(t, err)
	require.Nil(t, got)
}
```
在 `pkg/store/redis_test.go` 补充完全对等的 `TestRedis_InteractionBindingLifecycleAndConcurrentClaim` 与 `TestRedis_InteractionBindingTTLExpiry`（使用 `mr.FastForward`）。

- [ ] **Step 2: Run store tests to verify failure**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-gateway && go test ./pkg/store/... -run "InteractionBinding" -v`
Expected: FAIL (`InteractionBinding` undefined)

- [ ] **Step 3: Implement `StateStore` extension across `pkg/core`, `pkg/store/memory.go`, `pkg/store/redis.go`, and test mocks**
  - 在 `pkg/core/invoker.go` 定义 `InteractionBinding` 并扩展 `StateStore`。
  - 新增 `pkg/store/lua/claim_interaction_usage.lua`：读取 JSON 字符串，若不存在返回 `0`；解码 `cjson.decode(raw)`，若 `obj.usage_settled == true` 返回 `0`；置 `obj.usage_settled = true` 后写回（保留原 PTTL，若无则使用传入 `ttlMs`）返回 `1`。
  - 在 `pkg/store/redis.go` 嵌入脚本并实现 4 个方法（键为 `s.key("interaction", interactionID)`；`GetInteractionBinding` 遇 `redis.Nil` 返回 `nil, nil`）。
  - 在 `pkg/store/memory.go` 实现带过期时间与读写锁/CAS 语义的 4 个方法，以及写入时清理少量过期键。
  - 为上述 10 个测试 mock 文件补齐 4 个接口方法实现（`mock_test.go` 等使用内存 map 或简单桩实现）。

- [ ] **Step 4: Run race-enabled tests across all StateStore consumers**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-gateway && go test -race ./pkg/store/... ./pkg/core/... ./pkg/invoker/... ./pkg/lbs/... ./pkg/limiter/... ./pkg/filters/...`
Expected: PASS

---

### Task 4: `PinnedEndpointRouter`、防漂移熔断保护与默认管线装配

**Files:**
- Create: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/routers/pinned_endpoint.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/routers/router_test.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/types.go` (新增 `HashUpstreamKey`)
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/invoker/cluster.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/invoker/cluster_test.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/internal/bootstrap/default_pipelines.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/internal/bootstrap/registry.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/internal/bootstrap/engine.go`

**Interfaces:**
- Consumes: `core.GatewayContext` (`PinEndpointRequired`, `PinnedEndpointID`, `PinnedProviderCode`, `PinnedUpstreamKeyHash`, `PreviousInteractionUnbound`), `core.NewInteractionHTTPError`
- Produces:
  - `core.HashUpstreamKey(apiKey string) string` (SHA-256 hex)
  - `routers.NewPinnedEndpointRouter() *PinnedEndpointRouter` (`Name() == "pinned_endpoint"`)
  - 默认管线 `"gemini_interactions"`（`Routers: []string{"pinned_endpoint", "capability", "tenant_endpoint", "tag", "circuit_breaker", "priority"}`）

- [ ] **Step 1: Write failing tests in `pkg/routers/router_test.go` and `pkg/invoker/cluster_test.go`**
  - `pkg/routers/router_test.go`：`TestPinnedEndpointRouter` 验证：
    1. `PinEndpointRequired=true` + `PinnedEndpointID` 只保留目标端点。
    2. `PinEndpointRequired=true` + `PinnedProviderCode` + `PinnedUpstreamKeyHash` 跨模型只保留同 ProviderCode（空回退 `Provider`）且同上游 Key 哈希的端点。
    3. `PinEndpointRequired=false` 全量透传。
  - `pkg/invoker/cluster_test.go`：
    1. `TestClusterInvoker_PinnedEndpointCircuitOpenReturnsFatalNoDegrade`：当 `PinEndpointRequired=true` 且目标端点被 `circuit_breaker` 淘汰导致候选为空时，设置 `gctx.FatalErr = core.ErrFatalNoAvailableEndpoint` 且 `core.CanFallbackModel(gctx, err) == false`。
    2. `TestClusterInvoker_PreviousInteractionUnboundSingleVsMulti`：当 `PreviousInteractionUnbound=true` 且经 `capability`/`tenant_endpoint`/`tag` 过滤后剩余 1 个端点时正常透传调用；剩余 2 个端点时拒绝调用，置 `gctx.FatalErr` 并返回 `404`（`Code() == 404`）。

- [ ] **Step 2: Run tests to verify failure**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-gateway && go test ./pkg/routers/... ./pkg/invoker/... -run "TestPinnedEndpointRouter|TestClusterInvoker_Pinned|TestClusterInvoker_PreviousInteractionUnbound" -v`
Expected: FAIL

- [ ] **Step 3: Implement `PinnedEndpointRouter`, `ClusterInvoker` guards, and pipeline bootstrap**
  - `pkg/core/types.go`：添加 `HashUpstreamKey(apiKey string) string`。
  - `pkg/routers/pinned_endpoint.go`：实现 `PinnedEndpointRouter`。
  - `pkg/invoker/cluster.go`：
    - Router 循环内部：执行完 `tag`（且在进入 `circuit_breaker` 之前，或未配置 `tag`/`circuit_breaker` 时在对应边界点）检查 `gctx.PreviousInteractionUnbound && len(filtered) > 1`，若多于 1 个候选端点则置 `gctx.FatalErr = core.NewInteractionHTTPError(http.StatusNotFound, "interaction not found")` 并返回 `gctx.FatalErr`。
    - Router 循环后：若 `gctx.FatalErr != nil` 优先直接返回 `gctx.FatalErr`；若 `len(filtered) == 0 && gctx.PinEndpointRequired`，置 `gctx.FatalErr = core.ErrFatalNoAvailableEndpoint` 并返回 `gctx.FatalErr`。
  - `internal/bootstrap/registry.go`：注册 `"pinned_endpoint"` Router 工厂。
  - `internal/bootstrap/default_pipelines.go`：补全 `"gemini_interactions"` 默认管线及 6 步路由链。
  - `internal/bootstrap/engine.go`：在 `BuildFromRelationalConfig` 补充 `case "gemini":` 能力集合；在 `NewGatewayEngine` 读取 `v.GetDuration("llm.interactions.binding_ttl")` 注入 `engine.SetInteractionBindingTTL`。

- [ ] **Step 4: Run tests to verify pass**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-gateway && go test ./pkg/routers/... ./pkg/invoker/... ./internal/bootstrap/... -v`
Expected: PASS

---

### Task 5: `Engine` 绑定解析、归属校验、控制操作 Filter 分级与响应/断流处理

**Files:**
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/engine.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/engine_response.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/engine_test.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/inbound/credits_check.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/inbound/limit.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/inbound/filter_test.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/inbound/limit_test.go`

**Interfaces:**
- Consumes: `StateStore` binding methods, `core.InteractionHTTPError`, `core.HashUpstreamKey`
- Produces:
  - `func (e *Engine) SetInteractionBindingTTL(ttl time.Duration)`
  - `Engine.HandleRequest` 前置与别名后绑定解析、归属校验（`404`）、`logicalModel` 闭包注入、`DELETE` 绑定清理、200 空体 / 204 响应回写、流式非后台断流检测

- [ ] **Step 1: Write failing tests in `pkg/core/engine_test.go`, `pkg/filters/inbound/filter_test.go`, and `pkg/filters/inbound/limit_test.go`**
  - `pkg/core/engine_test.go`：
    1. `TestEngine_GeminiInteractions_ControlBindingAndOwnership`：验证 `GET`/`cancel`/`DELETE` 找不到绑定或跨租户/跨用户访问时返回 `404` 且 `InboundSafe` filter 执行；归属匹配时回填原逻辑模型并清理 `DELETE`（200 空体 & 204）绑定。
    2. `TestEngine_GeminiInteractions_AliasAndRealModelPreservedInBinding`：客户端请求别名 `"fast-gemini"` → 解析为 `"gemini-2.5-flash"` → 上游真实模型 `"models/gemini-2.5-flash-001"`，断言 `StateStore` 保存的 `InteractionBinding.Model == "gemini-2.5-flash"` 且 `EndpointID` 正确。
    3. `TestEngine_GeminiInteractions_StreamPrematureEOFVsBackground`：非 `background` SSE 流未发终态帧断流报错；`background: true` 流未发终态帧不断流报错。
  - `pkg/filters/inbound/filter_test.go` & `limit_test.go`：
    - `CreditsCheckFilter` 对 `get`/`cancel`/`delete` 跳过余额不足拦截，对 `create` 正常拦截。
    - `RateLimitFilter` 对 `get`/`cancel`/`delete` 跳过 `token`/`cost` 预扣，保留 `request` 限流。

- [ ] **Step 2: Run tests to verify failure**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-gateway && go test ./pkg/core/... ./pkg/filters/inbound/... -run "GeminiInteractions" -v`
Expected: FAIL

- [ ] **Step 3: Implement Engine lifecycle binding, response/EOF handling, and inbound filter grading**
  - `pkg/core/engine.go`：`NewEngine` 默认 `interactionBindingTTL = 7 * 24 * time.Hour`；新增 `SetInteractionBindingTTL(ttl time.Duration)`；在 `HandleRequest` 补全 `APIKeyHash` 兜底计算（`sha256(gctx.APIKey)`），并严格按序执行：
    1. `resolveControlInteractionBinding(gctx)`（`parseRequest` 后、`aliasService.Resolve` 前）；
    2. `aliasService.Resolve` 后捕获 `logicalModel := gctx.Model`，执行 `prepareCreateInteractionBinding(gctx, logicalModel)`（查 `previous_interaction_id` 校验归属及同/跨模型钉死，并注入 `gctx.OnInteractionCreated` 闭包保存逻辑 `logicalModel`）；
    3. `DELETE` 上游成功或返回 `404` 后调用 `e.stateStore.DeleteInteractionBinding`；
    4. 流式断流检测分支补齐 `case RequestTypeGeminiInteractions:`（`!gctx.InteractionBackground && gctx.GetTagValue("interaction_terminal_sent") != "true"`）；
    5. 非流式写回支持 `gctx.UpstreamResponse.StatusCode == http.StatusNoContent` 及空体透传（`gctx.UpstreamResponse != nil` 时按真实 `StatusCode` 写出）。
  - `pkg/filters/inbound/credits_check.go` & `limit.go`：对 `RequestTypeGeminiInteractions` 的 `get`/`cancel`/`delete` 执行跳过余额拦截与 `token`/`cost` 预扣。

- [ ] **Step 4: Run tests to verify pass**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-gateway && go test ./pkg/core/... ./pkg/filters/inbound/... -v`
Expected: PASS

---

### Task 6: 上游传输扩展、`GeminiProvider` Interactions 适配与 SSE 事件观测

**Files:**
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/llm/upstream/call.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/llm/upstream/call_test.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/invoker/provider.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/llm/sse_intercept_writer.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/llm/passthrough_stream.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/llm/content_length.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/llm/sse_parser_test.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/llm/providers/gemini.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/llm/providers/gemini_test.go`

**Interfaces:**
- Consumes: `usage.GeminiInteractions`, `core.GatewayContext.OnInteractionCreated`
- Produces:
  - `upstream.Request.Method string`（空默认 `http.MethodPost`）
  - `llm.WithEventObserver(fn func(SSEEvent)) SSEOption` 与 `llm.PassthroughStream(gctx, resp, extractor, opts ...SSEOption) error`
  - `GeminiProvider` 注册 `core.RequestTypeGeminiInteractions`（`geminiInteractionsInvoker`）

- [ ] **Step 1: Write failing tests in `call_test.go`, `sse_parser_test.go`, and `gemini_test.go`**
  - `pkg/llm/upstream/call_test.go`：测试 `Method: http.MethodGet` 与 `Method: http.MethodDelete` 发送正确方法且无冗余请求体；空 `Method` 默认 `POST`。
  - `pkg/llm/sse_parser_test.go`：测试 `WithEventObserver` 回调触发与 `ExtractContentLength("gemini", stepDeltaPayload)` 正确提取 `delta.text` 字节数。
  - `pkg/llm/providers/gemini_test.go`：
    - `TestGeminiProvider_Interactions_AllOps`：验证 `create`（`POST /interactions`、改写 `model`、触发 `OnInteractionCreated` 与 `usage.GeminiInteractions`）、`get`（`GET /interactions/{escapedID}` 只透传 `stream`/`last_event_id`/`include_input`，**拒绝透传** `key`/`api_key`）、`cancel`（`POST .../cancel`）、`delete`（`DELETE ...` 处理 200 空体与 204）。
    - `TestGeminiProvider_Interactions_SSEObserver`：流式首帧 `interaction.created` 立即触发 `OnInteractionCreated` 并设 `Tags["interaction_id"]`，终态事件设置 `Tags["interaction_terminal_sent"] = "true"` 与 `Tags["interaction_status"]`，并正确汇总 `thought` + `tool_use` usage。
    - `TestProviderInvoker_SkipsModelRewriteForInteractionsControlOps`：验证 `get`/`cancel`/`delete` 不改写空 body。

- [ ] **Step 2: Run tests to verify failure**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-gateway && go test ./pkg/llm/... ./pkg/invoker/... -run "Interactions|EventObserver|Method" -v`
Expected: FAIL

- [ ] **Step 3: Implement upstream method support, SSE observer, content length extraction, and `GeminiProvider` invoker**
  - `pkg/llm/upstream/call.go`：支持 `req.Method`（默认 `POST`），`GET`/`DELETE` 空 body 传 `nil` reader。
  - `pkg/invoker/provider.go`：控制操作不改写 `RawBody` 中的 `model`。
  - `pkg/llm/sse_intercept_writer.go` & `pkg/llm/passthrough_stream.go`：增加 `WithEventObserver` option 并透传 `opts ...SSEOption`。
  - `pkg/llm/content_length.go`：`case "gemini":` 兼容解析 `step.delta` 帧中的 `delta.text`。
  - `pkg/llm/providers/gemini.go`：在 `init()` 注册 `RequestTypeGeminiInteractions`，实现 `geminiInteractionsInvoker` 与四类操作 URL/Header/Query 构造及响应/SSE 事件观测。

- [ ] **Step 4: Run tests to verify pass**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-gateway && go test ./pkg/llm/... ./pkg/invoker/... -v`
Expected: PASS

---

### Task 7: 精确一次防重计费与限流对账

**Files:**
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/outbound/token_settlement.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/outbound/usage_settlement.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/outbound/token_settlement_test.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/outbound/usage_settlement_test.go`

**Interfaces:**
- Consumes: `StateStore.ClaimInteractionUsageSettlement`, `GatewayContext.UsageObserved`, `GatewayContext.InteractionUsageSettled`, `GatewayContext.InteractionStore`, `GatewayContext.InteractionBackground`, `GatewayContext.InteractionBindingTTL`, `GatewayContext.InteractionOp`
- Produces: 防重计费门控（清零重复项、打标 `interaction_usage_already_settled = "true"`、对齐 `get`/`cancel` 实耗限流记账）

- [ ] **Step 1: Write failing tests in `token_settlement_test.go` and `usage_settlement_test.go`**
  - `usage_settlement_test.go`：`TestBackfillStreamUsage_SkipsBackgroundInteraction`（`InteractionBackground: true` 时流中断不按字符估算补齐）。
  - `token_settlement_test.go`：
    1. `TestTokenSettlement_InteractionsDeleteZeroCost`：`delete` 操作零扣费零限流调整。
    2. `TestTokenSettlement_InteractionsBackgroundInProgressRefundsPrecharge`：`create` + `background: true` + `UsageObserved: false`（仅保留入站估算的 `InputTokens`）时清零 tokens 与 `Cost`，不调 `Claim`，并退回入站限流预扣。
    3. `TestTokenSettlement_InteractionsClaimOnceAndSubsequentGetZeroed`：首次 `get` 抢占 `Claim == true` 正常扣 Credits、按实耗（`estimated=0`）增记 token/cost 限流桶（覆盖普通窗口与 `BurstRatio` 窗口）；二次 `get` 因 `Claim == false` 将 `InputTokens`/`OutputTokens`/`CachedTokens`/`Cost` 全部归零、打标 `interaction_usage_already_settled="true"`、不扣 Credits 也不调限流。
    4. `TestTokenSettlement_InteractionsStatelessStoreFalseSettlesOnce`：`store: false` 不查 Claim 直接结算。
    5. `TestTokenSettlement_InteractionsClaimErrorHandling`：`create` 遇 Claim error 放行防漏扣；`get`/`cancel` 遇 Claim error 返回 error 触发补偿。

- [ ] **Step 2: Run tests to verify failure**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-gateway && go test ./pkg/filters/outbound/... -run "Interactions|BackgroundInteraction" -v`
Expected: FAIL

- [ ] **Step 3: Implement settlement gating and backfill skip**
  - `pkg/filters/outbound/usage_settlement.go`：`backfillStreamUsage` 对 `gctx.InteractionBackground` 早退。
  - `pkg/filters/outbound/token_settlement.go`：实现完整 `Interactions` 门控逻辑（含 `delete`、`background` 非终态、`store == false`、`ClaimInteractionUsageSettlement` 原子抢占、已结算全量清零打标、`get`/`cancel` 首次结算时限流按 `estimated = 0` 直接增量入账，以及存储故障分支处理）。

- [ ] **Step 4: Run race-enabled outbound tests**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-gateway && go test -race ./pkg/filters/outbound/... -v`
Expected: PASS

---

### Task 8: Gateway 端到端集成测试

**Files:**
- Create: `/Users/chenzhiguo/Projects/tokenlive-gateway/internal/server/gemini_interactions_test.go`

**Interfaces:**
- Consumes: 完整 Gin + `Engine` + `miniredis` + 多台 `httptest.Server`（参考 `internal/server/gemini_generation_test.go`）

- [ ] **Step 1: Write end-to-end integration test suite `TestGeminiInteractions`**
  覆盖场景：
  1. `/v1/interactions` 与 `/v1beta/interactions` 全生命周期（`x-goog-api-key` 与 `?key=` 鉴权）。
  2. 模型别名（`alias -> model_code -> upstream RealModel`）下 `create` → 同模型 `previous_interaction_id` 续聊 + 跨模型同 Key 续聊，严格断言二次请求命中原端点/同 Key 上游（不落到另一 Key 端点）。
  3. SSE 流式创建（含 `total_thought_tokens` + `total_tool_use_tokens`）+ 断流重连 `GET ?stream=true&last_event_id=evt_1`，校验客户端收到完整流且上游收到预期参数而未收到网关 `?key=`。
  4. `background: true` 创建（`in_progress` 不扣 Credits）→ 首次 `GET` 仍 `in_progress`（不扣）→ 再次 `GET` 返回 `completed`（精确扣 Credits 一次）→ 第三次 `GET`（零扣款、不重复累加）→ `POST .../cancel` → `DELETE`（返回 200/204 后本地绑定清除，随后 `GET` 返回 `404`）。
  5. 跨租户与跨用户访问 `GET`/`cancel`/`DELETE`/`previous_interaction_id` 统一返回 `404`。
  6. 钉死端点熔断后返回错误，绝不漂移到备用 Key 端点或触发 Fallback。

- [ ] **Step 2: Run integration tests to verify current wiring and fix any integration gaps**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-gateway && go test -race ./internal/server/... -run TestGeminiInteractions -v`
Expected: PASS（全 6 个子场景绿色通过）

---

### Task 9: Admin 后端与前端集成 (`tokenlive-admin`)

**Files:**
- Modify: `/Users/chenzhiguo/Projects/tokenlive-admin/internal/mods/resource/biz/endpoint.biz.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-admin/internal/mods/resource/biz/provider_gemini_models.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-admin/internal/mods/resource/biz/endpoint_gemini_test.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-admin/internal/mods/resource/biz/provider_gemini_models_test.go`
- Test: `/Users/chenzhiguo/Projects/tokenlive-admin/internal/mods/resource/biz/redis_sync_test.go`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-admin/frontend/src/views/resource/ModelEditDialog.vue`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-admin/frontend/src/views/resource/ProviderImportMappingDialog.vue`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-admin/frontend/src/locales/lang/zh-CN/pages.js`
- Modify: `/Users/chenzhiguo/Projects/tokenlive-admin/frontend/src/locales/lang/en-US/pages.js`
- Test: `/Users/chenzhiguo/Projects/tokenlive-admin/frontend/tests/provider-gemini-models.test.mjs`

- [ ] **Step 1: Write failing Admin backend & frontend tests**
  - `endpoint_gemini_test.go`：`selectEndpointProbeKind("gemini", []string{"gemini_interactions"}, false) == endpointProbeGeminiInteractions`；`selectEndpointProbeKind("gemini", []string{"gemini_generate_content", "gemini_interactions"}, false) == endpointProbeGemini`；新增 `TestEndpointTestGeminiInteractionsProbe` 验证向 `POST /v1beta/interactions` 发送 `"store": false` 探测体并解析 `outputs` 文本。
  - `provider_gemini_models_test.go`：`normalizeGeminiModelsBaseURL` 裁剪 `/interactions` 尾部（如 `https://generativelanguage.googleapis.com/v1beta/interactions` → `https://generativelanguage.googleapis.com/v1beta`）。
  - `redis_sync_test.go`：在 `TestNormalizeRequestTypesForProtocol` 补充 `protocol: "gemini"` 用例，验证 `gemini_interactions` 与 `["gemini_generate_content", "gemini_interactions"]` 在同步归一化中完整保留。
  - `provider-gemini-models.test.mjs`：验证导入新建 Gemini 模型时默认填入 `["gemini_generate_content", "gemini_interactions"]`；映射已有模型时接受仅启用 `gemini_interactions` 的模型。

- [ ] **Step 2: Run Admin tests to verify failure**

Run:
```bash
cd /Users/chenzhiguo/Projects/tokenlive-admin && go test ./internal/mods/resource/biz/... -run "TestSelectEndpointProbeKindGemini|TestEndpointTestGeminiInteractionsProbe|TestNormalizeGeminiModelsBaseURL|TestNormalizeRequestTypesForProtocol" -v
cd /Users/chenzhiguo/Projects/tokenlive-admin/frontend && node --test tests/provider-gemini-models.test.mjs
```
Expected: FAIL

- [ ] **Step 3: Implement Admin backend probes, URL normalization, frontend UI & i18n, and format with Prettier**
  - `endpoint.biz.go`：新增 `endpointProbeGeminiInteractions`、`buildGeminiInteractionsProbe`、`evaluateGeminiInteractionsTestResult` 并更新 `selectEndpointProbeKind` 及探测/鉴权/跳转拦截判断。
  - `provider_gemini_models.go`：`normalizeGeminiModelsBaseURL` 增加 `case strings.HasSuffix(lowerPath, "/interactions"):` 裁剪。
  - `ModelEditDialog.vue`：添加 `<a-select-option value="gemini_interactions">Gemini Interactions</a-select-option>`。
  - `ProviderImportMappingDialog.vue`：`hasIncompatibleExistingRequestTypes` 检查 `gemini_generate_content || gemini_interactions`；新建默认 `["gemini_generate_content", "gemini_interactions"]`。
  - `zh-CN/pages.js` 与 `en-US/pages.js`：补充映射兼容提示与多协议说明文案。
  - 运行 Prettier 格式化前端改动文件：
    `cd /Users/chenzhiguo/Projects/tokenlive-admin/frontend && npx prettier --config .prettierrc --write src/views/resource/ModelEditDialog.vue src/views/resource/ProviderImportMappingDialog.vue src/locales/lang/zh-CN/pages.js src/locales/lang/en-US/pages.js tests/provider-gemini-models.test.mjs`

- [ ] **Step 4: Run Admin backend, frontend, and Prettier checks to verify pass**

Run:
```bash
cd /Users/chenzhiguo/Projects/tokenlive-admin && go test ./internal/mods/resource/... -v
cd /Users/chenzhiguo/Projects/tokenlive-admin/frontend && node --test tests/provider-gemini-models.test.mjs && npx prettier --config .prettierrc --check src/views/resource/ModelEditDialog.vue src/views/resource/ProviderImportMappingDialog.vue src/locales/lang/zh-CN/pages.js src/locales/lang/en-US/pages.js tests/provider-gemini-models.test.mjs
```
Expected: PASS

---

### Task 10: 全仓回归与 `tokenlive-standalone` 一体化验证

**Files:** 无业务源码修改（如有问题回到对应任务修复）

- [ ] **Step 1: Run full `tokenlive-gateway` test suite**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-gateway && go test -race ./...`
Expected: PASS

- [ ] **Step 2: Run full `tokenlive-admin` test suite**

Run: `cd /Users/chenzhiguo/Projects/tokenlive-admin && go test ./...`
Expected: PASS

- [ ] **Step 3: Run `tokenlive-standalone` integration tests via temporary `GOWORK` (without dirtying repo)**

Run:
```bash
TMP_WORK=$(mktemp /tmp/tokenlive-interactions-XXXXXX.work)
printf "go 1.27.1\n\nuse (\n\t/Users/chenzhiguo/Projects/tokenlive-standalone\n\t/Users/chenzhiguo/Projects/tokenlive-admin\n\t/Users/chenzhiguo/Projects/tokenlive-gateway\n)\n\nreplace google.golang.org/genproto => google.golang.org/genproto v0.0.0-20240401170217-c3f982113cda\n" > "$TMP_WORK"
cd /Users/chenzhiguo/Projects/tokenlive-standalone && GOWORK="$TMP_WORK" go test ./internal/assemble/... -v
rm -f "$TMP_WORK"
```
Expected: PASS（确认 `tokenlive-standalone` 一体化路由、嵌入式配置同步与升级装配无回归）
