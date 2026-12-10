# Google Gemini Interactions API 集成设计规格

## 1. 背景与目标（Goal & Scope）

在 [tokenlive-gateway](/Users/chenzhiguo/Projects/tokenlive-gateway) 与 [tokenlive-admin](/Users/chenzhiguo/Projects/tokenlive-admin) 中原生集成 Google Gemini **Interactions API**（`/v1/interactions` 与 `/v1beta/interactions`），使客户端可以通过 Google Gen AI SDK 或原生 REST / SSE 调用与网关对接，并完整纳入 TokenLive 的认证授权、路由治理、限流、Usage 结算、OpenTelemetry 指标与 ClickHouse 访问日志体系。[tokenlive-standalone](/Users/chenzhiguo/Projects/tokenlive-standalone) 通过 `Gateway.RegisterGin` 与嵌入式配置同步自动继承本能力。

### 1.1 一期范围
* **协议定位**：仅做 **Gemini 原生透传**（对标现有 `gemini_generate_content`），不引入跨协议翻译。
* **完整生命周期接口**（同时挂载于 `/v1` 与 `/v1beta`）：
  * `POST /interactions`：创建交互，支持同步 JSON 响应、SSE 流式响应（`"stream": true`）、服务端多轮续聊（`"previous_interaction_id"`）、零留存模式（`"store": false`）以及异步后台任务（`"background": true`）。
  * `GET /interactions/{id}`：查询交互状态与输出，支持 `?stream=true` 与 `?last_event_id=...` 断线续传。
  * `POST /interactions/{id}/cancel`：取消进行中的后台交互。
  * `DELETE /interactions/{id}`：删除服务端交互记录。
* **有状态绑定与安全隔离**：通过统一 `core.StateStore`（Memory 与 Redis 双实现）维护 `interaction_id` 到原端点、Provider/上游 Key 指纹、逻辑模型与调用方归属的映射，保证多渠道/多 Key 部署下续聊与生命周期操作**钉死原端点不漂移**，且严格阻止跨租户/跨用户越权操作。
* **模型能力与存量兼容**：新增独立 `RequestType`：`gemini_interactions`。Admin 支持在模型配置中显式勾选并同步下发；Gateway 对存量已声明 `gemini_generate_content` 的 `gemini` 协议端点**默认向下兼容**，实现存量模型零迁移可用。

### 1.2 明确 Non-Goals（一期不做）
* **不做跨协议翻译**：不支持 `/chat/completions`、`/responses`、`/messages` 与 `/interactions` 之间的双向转换，也不支持用 OpenAI/Anthropic 上游端点承接 `/interactions` 请求。
* **不支持托管 Agent（`agent` 字段）**：请求体传入 `agent` 而未传 `model`（例如 `deep-research-v1` 等托管 Agent）不在一期范围，校验阶段返回 `400 Bad Request` 明确提示暂不支持。
* **不引入主动后台轮询对账 Worker**：对于 `background: true` 的异步任务，一期依赖客户端后续调用 `GET /interactions/{id}` 或 `POST /interactions/{id}/cancel` 拿到终态 `usage` 时触发精确一次结算；若客户端提交后永不再回查或取消，网关不会主动轮询上游补账。

---

## 2. 架构概览（Architecture Overview）

采用 **“单 `RequestType` 统一走 Engine Pipeline + 显式操作分级 + `StateStore` 绑定与原子防重结算”** 架构：全部 4 个端点归属同一个 `RequestTypeGeminiInteractions`，通过 `GatewayContext` 上的操作类型区分创建与控制生命周期，维持领域模型、指标维度与 ClickHouse 单一账本路径的唯一性。

```text
Client (Google GenAI SDK / REST / SSE)
  │  POST /interactions | GET /interactions/:id | POST .../cancel | DELETE /interactions/:id
  ▼
Gin Router (/v1 & /v1beta) + AuthMiddleware (支持 x-goog-api-key / ?key= / Bearer / x-api-key)
  ▼
Engine.HandleRequest
  ├─ 1. parseRequest ──► 识别 RequestTypeGeminiInteractions + InteractionOp (create/get/cancel/delete)
  ├─ 2. resolveInteractionBinding (前置阶段: get/cancel/delete)
  │     └─ 查 StateStore + 归属校验 (失败→404) ──► 回填 Model / PinnedEndpointID / UsageSettled
  ├─ 3. aliasService.Resolve (捕获解析后逻辑模型 logicalModel) + resolveInteractionBinding (create+previous_interaction_id)
  ├─ 4. policyProvider.GetPolicy
  ├─ 5. InboundFilters (操作分级):
  │     ├─ AuthFilter: 校验模型访问权限 (全操作)
  │     ├─ CreditsCheckFilter: get/cancel/delete 跳过余额拦截
  │     ├─ RateLimitFilter: get/cancel/delete 跳过 token/cost 预扣，保留 request 限流
  │     └─ ValidateFilter: create 校验 model/input/agent/background+store；控制操作校验 id
  ├─ 6. ClusterInvoker (Pipeline: pinned_endpoint → capability → tenant_endpoint → tag → circuit_breaker → priority)
  │     ├─ 钉死目标被淘汰时置 FatalErr (禁止漂移与跨模型 Fallback)
  │     └─ GeminiProvider.Invoke ──► upstream.Call (POST/GET/DELETE)
  │           ├─ create 非流式/SSE首帧 interaction.created ──► 即时写入 StateStore InteractionBinding
  │           ├─ SSE 拦截: step.delta 字数统计 + interaction.<terminal> 标记 + usage.GeminiInteractions
  │           └─ delete 2xx/404 ──► 删除 StateStore 绑定
  └─ 7. OutboundFilters:
        ├─ TokenSettlementFilter (Order=10): 原子 Claim 防重门控 (delete/已结算/未完成background 清零；首次终态结算)
        ├─ MetricsFilter (Order=30)
        ├─ StatusCollectorFilter
        └─ AccessLogFilter (Order=40) ──► ClickHouse / Redis 补偿队列
```

---

## 3. 模块设计 1：入口路由、认证、请求解析与能力声明

### 3.1 HTTP 路由与 Gin 适配器
在 [internal/router/llm.go](/Users/chenzhiguo/Projects/tokenlive-gateway/internal/router/llm.go) 的 `InitLLMRouter`（挂载于 `/v1`）和 `InitGeminiRouter`（挂载于 `/v1beta`）同时注册以下 4 条路由：

```go
group.POST("/interactions", deps.LLMHandler.GeminiInteractions)
group.GET("/interactions/:id", deps.LLMHandler.GeminiInteractions)
group.POST("/interactions/:id/cancel", deps.LLMHandler.GeminiInteractions)
group.DELETE("/interactions/:id", deps.LLMHandler.GeminiInteractions)
```

* [internal/handler/llm_handler.go](/Users/chenzhiguo/Projects/tokenlive-gateway/internal/handler/llm_handler.go) 新增 `GeminiInteractions(c *gin.Context)`，直接调用 `h.engine.HandleRequest(c.Writer, c.Request)`，保持薄适配器定位。
* [tokenlive-standalone](/Users/chenzhiguo/Projects/tokenlive-standalone) 通过 [pkg/gateway/gateway.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/gateway/gateway.go) 的 `Gateway.RegisterGin` 复用 `InitLLMRouter` 与 `InitGeminiRouter`，自动继承全套 `/v1/interactions*` 与 `/v1beta/interactions*` 路由。

### 3.2 认证与中间件日志脱敏
* **[internal/middleware/auth.go](/Users/chenzhiguo/Projects/tokenlive-gateway/internal/middleware/auth.go)**：`extractAPIKey` 的路径路由匹配增加：
  * `"/v1/interactions"`, `"/v1/interactions/:id"`, `"/v1/interactions/:id/cancel"`
  * `"/v1beta/interactions"`, `"/v1beta/interactions/:id"`, `"/v1beta/interactions/:id/cancel"`
  这些路径除继续兼容 `Authorization: Bearer`、`api-key`、`x-api-key`、`?api_key=` 外，同步提取 Google SDK 默认的 `x-goog-api-key` 请求头与 `?key=` 查询参数。
* **[pkg/core/engine_request.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/engine_request.go)**：`parseRequest` 在直接调用 Engine（无 Gin AuthMiddleware 场景）时，针对 Gemini 类请求同步支持从 `x-goog-api-key` 与 `?key=` 提取 `gctx.APIKey`。
* **[internal/middleware/log.go](/Users/chenzhiguo/Projects/tokenlive-gateway/internal/middleware/log.go)**：`shouldLogRequestBody` 更新为同时跳过 `/v1/` 与 `/v1beta/` 前缀，避免在全局请求日志中间件中缓存并打印完整对话请求体；同时 `maskQuery` 已有逻辑会继续脱敏 `?key=` 与 `?api_key=`。

### 3.3 `RequestType`、能力声明与存量兼容
* **[pkg/core/types.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/types.go)**：
  * 新增枚举常量：`RequestTypeGeminiInteractions RequestType = "gemini_interactions"`。
  * `Endpoint.protocolSupportsRequestType`：在 `case ProtocolGemini:` 中允许 `RequestTypeGeminiGenerateContent` 与 `RequestTypeGeminiInteractions`。
  * `Endpoint.SupportsRequestType`：在既有能力兼容段中增加 Gemini 向下兼容规则——当 `ep.Protocol() == ProtocolGemini` 且 `ep.declaresRequestType(RequestTypeGeminiGenerateContent)` 时，对 `rt == RequestTypeGeminiInteractions` 返回 `true`。反向不兼容：仅声明 `gemini_interactions` 的端点不承接 `gemini_generate_content`。
* **[internal/handler/gemini_models.go](/Users/chenzhiguo/Projects/tokenlive-gateway/internal/handler/gemini_models.go)**：`listGeminiModels` 筛选条件放宽为 `ep.ProviderProtocol == string(core.ProtocolGemini)` 且 `ep.RequestTypes` 包含 `gemini_generate_content` **或** `gemini_interactions`；`SupportedGenerationMethods` 根据端点声明包含 `generateContent`（如有）及 `interactions`（若声明了 `gemini_interactions` 或通过兼容规则支持）。

### 3.4 请求解析、上下文扩展与校验
在 **[pkg/core/context.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/context.go)** 为 `GatewayContext` 新增类型化协议字段（随 `ReleaseContext` 自动清零复位）：

```go
type InteractionOp string

const (
	InteractionOpCreate InteractionOp = "create"
	InteractionOpGet    InteractionOp = "get"
	InteractionOpCancel InteractionOp = "cancel"
	InteractionOpDelete InteractionOp = "delete"
)
```

新增字段包括：
* `InteractionOp InteractionOp`
* `InteractionID string`
* `PreviousInteractionID string`
* `InteractionStore *bool`（保留 `nil` 与显式 `false` 语义，缺省等同 `true`）
* `InteractionBackground bool`
* `PinnedEndpointID string`
* `PinnedProviderCode string`
* `PinnedUpstreamKeyHash string`
* `PinEndpointRequired bool`
* `PreviousInteractionUnbound bool`
* `InteractionUsageSettled bool`
* `OnInteractionCreated func(interactionID string)`（由 `Engine` 在路由前注入，供 `GeminiProvider` 即时持久化绑定）

在 **[pkg/core/engine_request.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/engine_request.go)** 中扩展 `resolveRequestType` 与 `parseRequest`：
* **路径识别**（按前缀匹配 `/v1/interactions` 或 `/v1beta/interactions`）：
  * `POST .../interactions` → `RequestTypeGeminiInteractions` + `InteractionOpCreate`。读取请求体解析 `model`、`stream`、`previous_interaction_id`、`store`、`background`（支持 `raw` 解码，不改动 `RawBody` 原始字段）。
  * `GET .../interactions/{id}` → `RequestTypeGeminiInteractions` + `InteractionOpGet`。对 `{id}` 做 `url.PathUnescape` 存入 `gctx.InteractionID`；当查询参数 `strings.EqualFold(q.Get("stream"), "true")` 时置 `gctx.IsStream = true`。
  * `POST .../interactions/{id}/cancel` → `RequestTypeGeminiInteractions` + `InteractionOpCancel`。解析 `gctx.InteractionID`，`gctx.IsStream = false`。
  * `DELETE .../interactions/{id}` → `RequestTypeGeminiInteractions` + `InteractionOpDelete`。解析 `gctx.InteractionID`，`gctx.IsStream = false`。

在 **[pkg/filters/inbound/validate.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/inbound/validate.go)** 中增加 `validateGeminiInteractions(gctx)`：
* 对 `InteractionOpCreate`：
  1. 校验请求体非空且为合法 JSON 对象。
  2. 若存在非空 `agent` 字段且无 `model`，返回 `400 Bad Request`（明确说明一期暂不支持托管 Agent）。
  3. 校验 `model` 与非空 `input`（`input` 可为字符串、数组或对象，不能缺失或为 `null`/空字符串/空数组）。
  4. 若 `background == true` 且 `store != nil && !*store`，前置返回 `400 Bad Request`（`"background execution requires store=true"`）。
* 对 `InteractionOpGet` / `InteractionOpCancel` / `InteractionOpDelete`：仅校验 `gctx.InteractionID != ""`。
* 注意：`ValidateFilter.OnRequest` 顶部原本在所有逻辑前检查 `if gctx.Model == ""`，因 `get`/`cancel`/`delete` 已由前置 `resolveInteractionBinding` 回填 `gctx.Model`，若未找到绑定已在更早阶段返回 `404`，到达 `ValidateFilter` 时 `gctx.Model` 必然非空。

### 3.5 协议错误格式
在 **[pkg/core/error_format.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/error_format.go)** 为 `RequestTypeGeminiInteractions` 注册 `geminiInteractionsErrorFormatter`，并在 [pkg/core/context.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/context.go) / [pkg/core/error_format.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/error_format.go) 定义实现 `Code() int` 与 `Retryable() bool { return false }` 的 `InteractionHTTPError`（供 `404 Not Found` 等状态码精确透传给 `Engine.getErrorCode` 并阻止重试/跨模型降级）：
* **JSON 错误响应**：
  ```json
  {
    "error": {
      "code": 404,
      "message": "interaction not found",
      "status": "NOT_FOUND"
    }
  }
  ```
  HTTP 状态码映射标准 gRPC/Google status（400→`INVALID_ARGUMENT`，401→`UNAUTHENTICATED`，403→`PERMISSION_DENIED`，404→`NOT_FOUND`，429→`RESOURCE_EXHAUSTED`，503→`UNAVAILABLE`，5xx→`INTERNAL`）。
* **SSE 流中断错误帧**：
  ```text
  event: error
  data: {"event_type":"error","error":{"code":500,"message":"...","status":"INTERNAL"}}

  ```

---

## 4. 模块设计 2：有状态 `InteractionBinding`、`StateStore` 契约与路由钉死

### 4.1 `InteractionBinding` 与 `StateStore` 契约扩展
遵循 `GLOSSARY` 与 `CONTEXT.md` 中 `StateStore` 单一抽象、调用方不按存储实现做类型断言的约定，在 **[pkg/core/invoker.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/invoker.go)** 定义结构体并扩展 `StateStore` 接口：

```go
type InteractionBinding struct {
	InteractionID   string    `json:"interaction_id"`
	EndpointID      string    `json:"endpoint_id"`
	ProviderCode    string    `json:"provider_code"`
	UpstreamKeyHash string    `json:"upstream_key_hash"` // SHA-256 hex of upstream Endpoint.APIKey
	Model           string    `json:"model"`             // 解析别名后的逻辑 model_code
	Tenant          string    `json:"tenant"`
	UserID          string    `json:"user_id"`
	APIKeyHash      string    `json:"api_key_hash"`
	Background      bool      `json:"background"`
	UsageSettled    bool      `json:"usage_settled"`
	CreatedAt       time.Time `json:"created_at"`
}
```

`StateStore` 新增 4 个方法：
1. `SaveInteractionBinding(ctx context.Context, binding *InteractionBinding, ttl time.Duration) error`
2. `GetInteractionBinding(ctx context.Context, interactionID string) (*InteractionBinding, error)`（键不存在或已过期返回 `nil, nil`）
3. `DeleteInteractionBinding(ctx context.Context, interactionID string) error`
4. `ClaimInteractionUsageSettlement(ctx context.Context, interactionID string, ttl time.Duration) (claimed bool, err error)`

双实现细则：
* **[pkg/store/redis.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/store/redis.go)**：
  * 键格式：`s.key("interaction", interactionID)`（默认 `aigw:interaction:{interactionID}`），JSON 序列化存储，写入时附带 `EX`/`PX` 过期时间。
  * `ClaimInteractionUsageSettlement` 通过内嵌 Lua 脚本执行原子检查与修改：若 key 不存在返回 `0`；若 `usage_settled == true` 返回 `0`；否则将 `usage_settled` 更新为 `true` 并刷新剩余 TTL（或按传入 `ttl` 保底）后返回 `1`。
* **[pkg/store/memory.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/store/memory.go)**：
  * 使用独立 `sync.RWMutex` 维护 `map[string]interactionBindingEntry`（含 `expiresAt time.Time`）；读取/抢占时惰性淘汰过期项，写入时顺带清理少量过期条目以防长运行内存增长；`ClaimInteractionUsageSettlement` 在写锁下执行 CAS，与 Redis 语义严格一致。
* **默认 TTL**：7 天（`7 * 24 * time.Hour`），可通过配置项 `llm.interactions.binding_ttl` 覆盖，在 `internal/bootstrap/engine.go` 装配时通过 `engine.SetInteractionBindingTTL(ttl)` 注入。
* **Mock 同步**：同步为代码库内所有测试用 `StateStore` mock 补全这 4 个方法（包括 [pkg/core/mock_test.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/mock_test.go) 及 `pkg/invoker`、`pkg/filters`、`pkg/lbs` 等包内 mock）。

### 4.2 绑定解析、归属校验与 `logicalModel` 捕获
在 **[pkg/core/engine.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/engine.go)** 的 `HandleRequest` 主流程中按精确时序执行：

1. **前置绑定解析（`parseRequest` 之后、`aliasService.Resolve` 之前）**：
   * 仅当 `RequestType == RequestTypeGeminiInteractions` 且 `InteractionOp` 为 `get` / `cancel` / `delete` 时执行：
   * 调用 `e.stateStore.GetInteractionBinding(gctx.Ctx, gctx.InteractionID)`。
   * 校验记录是否存在，且调用方归属匹配（见下节“归属校验规则”）。
   * 若不存在或归属不匹配，统一返回 `404 Not Found`（`"interaction not found"`），触发 `InboundSafe` OutboundFilters 后中止请求，**不泄露 ID 是否存在**。
   * 校验通过后回填：`gctx.Model = binding.Model`、`gctx.OriginalModel = binding.Model`、`gctx.PinnedEndpointID = binding.EndpointID`、`gctx.PinEndpointRequired = true`、`gctx.InteractionUsageSettled = binding.UsageSettled`。

2. **别名解析与 `create` 分支处理（`aliasService.Resolve` 之后、`policyProvider.GetPolicy` 之前）**：
   * 经 `aliasService.Resolve` 后，得到本请求的真实逻辑模型 `logicalModel := gctx.Model`。
   * **注意**：`ProviderInvoker`（[pkg/invoker/provider.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/invoker/provider.go)）在调用 `Provider.Invoke` 期间会临时将 `gctx.Model` 覆盖为上游 `EffectiveModel()` 并在 `defer` 恢复。因此，在 `create` 请求进入调用前注入 `gctx.OnInteractionCreated` 闭包时，必须捕获此处的 `logicalModel`，确保落库的 `InteractionBinding.Model` 始终为逻辑 `model_code` 而非上游真实模型名。
   * 若 `InteractionOp == InteractionOpCreate` 且 `gctx.PreviousInteractionID != ""`：
     * 查 `GetInteractionBinding(gctx.Ctx, gctx.PreviousInteractionID)`：
       * **命中且归属校验通过**：
         * 若 `logicalModel == binding.Model`（同模型续聊）：设 `gctx.PinnedEndpointID = binding.EndpointID`，`gctx.PinEndpointRequired = true`。
         * 若 `logicalModel != binding.Model`（跨模型续聊）：设 `gctx.PinnedProviderCode = binding.ProviderCode`，`gctx.PinnedUpstreamKeyHash = binding.UpstreamKeyHash`，`gctx.PinEndpointRequired = true`（确保落在同一个上游账号/项目 Key，因为 Gemini 的 `previous_interaction_id` 按上游凭证隔离）。
       * **命中但归属不匹配**：立即返回 `404 Not Found`。
       * **未命中**（如 TTL 过期或集群迁移后旧记录丢失）：标记 `gctx.PreviousInteractionUnbound = true`。

#### 归属校验规则
比较绑定记录中的 `(Tenant, UserID, APIKeyHash)` 与当前请求上下文：
1. 若 `binding.Tenant != ""`：要求 `gctx.Tenant == binding.Tenant`；若同时 `binding.UserID != ""`，则同样要求 `gctx.UserID == binding.UserID`。
2. 否则若 `binding.UserID != ""`（个人 ToC 场景）：要求 `gctx.UserID == binding.UserID`。
3. 否则（无租户/用户身份，如禁用鉴权直连或测试 Key）：若 `binding.APIKeyHash != ""`，要求 `gctx.APIKeyHash == binding.APIKeyHash`。

> 当 `AuthMiddleware` 未启用且未注入 `APIKeyHash` 时，引擎按 `sha256(gctx.APIKey)` 计算兜底指纹写入 `gctx.APIKeyHash`，保证无中间件测试/直连模式同样具备基本的 Key 隔离。

### 4.3 `PinnedEndpointRouter`、防漂移保护与默认管线
* **新增 [pkg/routers/pinned_endpoint.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/routers/pinned_endpoint.go)**（Router 名称 `"pinned_endpoint"`），并在 [internal/bootstrap/registry.go](/Users/chenzhiguo/Projects/tokenlive-gateway/internal/bootstrap/registry.go) 注册工厂：
  * 当 `gctx.PinEndpointRequired == true`：
    * 若 `gctx.PinnedEndpointID != ""`：仅保留 `ep.ID == gctx.PinnedEndpointID` 的端点。
    * 否则若 `gctx.PinnedProviderCode != ""`：仅保留 `effectiveProviderCode(ep) == gctx.PinnedProviderCode && sha256Hex(ep.APIKey) == gctx.PinnedUpstreamKeyHash` 的端点（`effectiveProviderCode` 优先取 `ep.ProviderCode`，为空回退 `ep.Provider`）。
* **单端点容错（`PreviousInteractionUnbound == true`）**：当 `previous_interaction_id` 在本地未命中绑定时，在 `capability`、`tenant_endpoint`、`tag` 过滤出逻辑可用端点池之后、`circuit_breaker` 之前（由独立约束检查或 `ClusterInvoker` 在对应阶段执行）：若满足能力与策略约束的候选端点数 **恰好为 1**，放行透传交由上游决定其是否有效；若候选端点数 **大于 1**（无法确定原创建方且存在错路到错误上游 Key 的风险），将 `gctx.FatalErr` 设为 `404` 不可重试错误并返回 `404 Not Found`。
* **防漂移与阻断降级**：
  * 在 **[pkg/invoker/cluster.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/invoker/cluster.go)** 中调整 Router 链后判断逻辑：
    * 将 `if gctx.FatalErr != nil { return gctx.FatalErr }` 与 `len(filtered) == 0` 协同处理（若 `gctx.FatalErr` 已设置则优先直接返回 `gctx.FatalErr`）；当 `gctx.PinEndpointRequired` 为 true 且任一 Router（包括 `circuit_breaker`）淘汰导致 `len(filtered) == 0` 时，置 `gctx.FatalErr = core.ErrFatalNoAvailableEndpoint` 并返回 `core.ErrFatalNoAvailableEndpoint`。
    * 因为 `core.CanFallbackModel` 对 `ErrFatalNoAvailableEndpoint` 和 `gctx.FatalErr != nil` 返回 `false`，所以已钉死端点熔断/不可用时，既不会漂移到其他 Key/渠道，也不会触发跨模型 Fallback 污染会话状态。
* **默认管线配置**：在 [internal/bootstrap/default_pipelines.go](/Users/chenzhiguo/Projects/tokenlive-gateway/internal/bootstrap/default_pipelines.go) 注册 `"gemini_interactions"` 默认管线，其 `Routers` 配置为：
  `[]string{"pinned_endpoint", "capability", "tenant_endpoint", "tag", "circuit_breaker", "priority"}`。

### 4.4 控制类操作的 Inbound 分级与删除清理
* **`AuthFilter`**（[pkg/filters/inbound/auth.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/inbound/auth.go)）：所有操作均正常校验当前 API Key 的策略权限是否仍包含 `gctx.Model`。
* **`CreditsCheckFilter`**（[pkg/filters/inbound/credits_check.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/inbound/credits_check.go)）：当 `RequestType == RequestTypeGeminiInteractions` 且 `InteractionOp` 为 `get` / `cancel` / `delete` 时，跳过余额不足拦截，避免用户在欠费或低余额状态下无法取回已有结果、无法取消长耗时任务或删除会话。
* **`RateLimitFilter`**（[pkg/filters/inbound/limit.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/inbound/limit.go)）：当 `RequestType == RequestTypeGeminiInteractions` 且 `InteractionOp` 为 `get` / `cancel` / `delete` 时，跳过 `token` 与 `cost` 类型的预扣限流，保留 `request` 类型限流防止高频轮询刷爆接口。
* **删除同步**：`DELETE /interactions/{id}` 调用上游成功后（或上游返回 `404` 确认上游记录已不存在时），调用 `e.stateStore.DeleteInteractionBinding(gctx.Ctx, gctx.InteractionID)` 清除本地绑定。

---

## 5. 模块设计 3：上游传输、SSE 拦截、Usage 口径与防重计费

### 5.1 上游 HTTP 传输扩展
* **[pkg/llm/upstream/call.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/llm/upstream/call.go)**：
  * `upstream.Request` 新增可选字段 `Method string`；为空时默认使用 `http.MethodPost`。
  * 构造 `http.NewRequestWithContext` 时：若方法为 `GET` / `DELETE` 且 `len(req.Body) == 0`，传 `nil` 作为 body reader，避免向部分严格代理或 Google 前端网关发送空 `bytes.Reader` 与冗余内容头。
  * 保留现有的超时策略（`TotalTimeout`、`ConnectTimeout` + `TtftTimeout` 首字超时、`IdleTimeout`）、Headers 合并、4xx/5xx body 读取与 SSE content-type 探针。
* **[pkg/core/engine.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/engine.go)**：
  * 非流式响应回写逻辑需正确透传上游空响应体（例如 `DELETE /interactions/{id}` 返回 `200 OK` 空体或 `204 No Content`）：记录实际状态码（`gctx.UpstreamResponse.StatusCode`，`204` 时不强行写 `Content-Length` / `application/json`）。
* **[pkg/invoker/provider.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/invoker/provider.go)**：
  * 仅在 `gctx.RequestType != core.RequestTypeGeminiGenerateContent` **且**（非 `RequestTypeGeminiInteractions` 或 `gctx.InteractionOp == core.InteractionOpCreate`）且 `len(gctx.RawBody) > 0` 时改写请求体中的 `model` 字段为 `effectiveModel`。控制类操作保持空请求体不触碰。

### 5.2 `GeminiProvider` Interactions 适配
在 **[pkg/llm/providers/gemini.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/llm/providers/gemini.go)** 中扩展：
* `init()` 注册 `core.RegisterRequestInvoker(core.ProviderGemini, core.RequestTypeGeminiInteractions, &geminiInteractionsInvoker{})`。
* `GeminiProvider.RequestTypes()` 返回 `[]core.RequestType{core.RequestTypeGeminiGenerateContent, core.RequestTypeGeminiInteractions}`。
* 上游 URL 与 Method 映射（统一使用 `x-goog-api-key: p.apiKey`，不修改请求体中除 `model` 外的其余字段）：
  * `create`：`POST {p.baseURL}/interactions`
  * `get`：`GET {p.baseURL}/interactions/{url.PathEscape(gctx.InteractionID)}` + 白名单查询参数。**只透传** `stream`、`last_event_id`、`include_input` 三个参数，**严禁透传**客户端请求 URL 上的 `key` 或 `api_key`（防止网关访问 Key 泄露给上游）。
  * `cancel`：`POST {p.baseURL}/interactions/{url.PathEscape(gctx.InteractionID)}/cancel`
  * `delete`：`DELETE {p.baseURL}/interactions/{url.PathEscape(gctx.InteractionID)}`
* 注意：`p.baseURL` 可能以 `/v1beta` 或 `/v1` 结尾，直接拼接 `/interactions...` 即可与现有 `/models/...` 路径风格保持完全一致。

### 5.3 SSE 流式拦截、首帧绑定与断流检测
为保持通用流式拦截器对上层协议零侵入，在 **[pkg/llm/sse_intercept_writer.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/llm/sse_intercept_writer.go)** 新增可选 Option：`WithEventObserver(fn func(SSEEvent))`（在每个 SSE 帧 `ObserveUsage` 之后触发）。

* **Interactions SSE 事件观测逻辑**（由 `GeminiProvider` 通过 `WithEventObserver` 挂载）：
  1. 解析 SSE 帧中的 `event_type`（优先取 JSON 内 `event_type`，兼容回退到 SSE `event:` 行名称）及顶层/嵌套的 `interaction` 对象。
  2. **实时绑定写入**：当遇到 `interaction.created`（或任何携带非空 `interaction.id` 的首帧，及非流式 `create` 返回的顶层 `id`）时：
     * 设置 `gctx.InteractionID = id` 与 `gctx.Tags["interaction_id"] = id`。
     * 当 `gctx.InteractionOp == InteractionOpCreate` 且未显式设置 `store=false` 时，立即调用 `gctx.OnInteractionCreated(id)` 持久化绑定（`UsageSettled: false`）。这样即使流在中途断连，客户端拿到的 `id` 也已完成绑定，可立即进行 `last_event_id` 续传或 `cancel`。
  3. **终态观测**：当 `event_type` 为 `interaction.completed`、`interaction.failed`、`interaction.cancelled`、`interaction.incomplete`，或 `interaction.status_update` 的 `status` 属于终态（`completed` / `failed` / `cancelled` / `incomplete`）时：
     * 写入 `gctx.Tags["interaction_terminal_sent"] = "true"` 与 `gctx.Tags["interaction_status"] = status`。
* **Tag 重试清理**：在 [pkg/core/context.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/context.go) 的 `perAttemptTagKeys` 注册 `"interaction_id"`、`"interaction_terminal_sent"`、`"interaction_status"`，避免重试残留脏标签。
* **断流检测**：在 [pkg/core/engine.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/core/engine.go) 第 6 步响应校验中，对 `RequestTypeGeminiInteractions`：若 `!gctx.InteractionBackground && gctx.IsStream && gctx.TTFT > 0 && gctx.Err == nil` 且 `gctx.GetTagValue("interaction_terminal_sent") != "true"`，判定为上游异常断流，向客户端补发协议格式化的 SSE `error` 帧。
* **断连字数提取**：在 [pkg/llm/content_length.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/llm/content_length.go) 支持解析 Interactions 的 `step.delta`（当 `delta.type == "text"` 或 `delta.text != ""` 时累计 `len(delta.text)`）。同时在 [pkg/filters/outbound/usage_settlement.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/outbound/usage_settlement.go) 的 `backfillStreamUsage` 中，若 `gctx.InteractionBackground == true` 则跳过断流字符估扣（异步后台流断连不应提前估扣，避免与后续 `GET` 真实用量冲突）。

### 5.4 Usage 解码器（`usage.GeminiInteractions`）
在 **[pkg/usage/decoders.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/usage/decoders.go)** 新增 `GeminiInteractions(data string) Observation`：

* **载荷兼容**：同时读取顶层 `usage`（非流式 `Interaction` 响应）与嵌套 `interaction.usage`（SSE `interaction.completed` / `interaction.incomplete` 等帧）。
* **字段归并口径**（严格遵循 Google Gemini Interactions API 计费语义与项目 [GLOSSARY.md](/Users/chenzhiguo/Projects/tokenlive-gateway/GLOSSARY.md)）：
  * `InputTokens` = `total_input_tokens + total_tool_use_tokens`（仅当两者至少存在一个非 nil 字段时写入，含已缓存 token，不重复累加）。
  * `OutputTokens` = `total_output_tokens + total_thought_tokens`（Google 对思维链推理 token 按输出费率计费，合并写入 `OutputTokens` 保证全平台单价表与 ClickHouse 账本无需新增列即可准确核算）。
  * `CachedTokens` = `total_cached_tokens`（属于 `InputTokens` 的子集，供 `clampAndSplitTokens` 扣除缓存折扣）。
* **非流式观测**：`GeminiProvider.handleInteractionsNonStream` 对 `create` / `get` / `cancel` 返回的 JSON 响应调用 `gctx.ObserveUsage(usage.GeminiInteractions(string(body)))`（与流式共用同一提取与 `ObserveUsage` 写入语义）。

### 5.5 精确一次防重结算与指标一致性
在 **[pkg/filters/outbound/token_settlement.go](/Users/chenzhiguo/Projects/tokenlive-gateway/pkg/filters/outbound/token_settlement.go)**（`Order() == 10`，早于 `MetricsFilter` Order=30 与 `AccessLogFilter` Order=40）实施如下结算门控：

1. **`delete` 操作**：永不计费。直接确保 tokens 与 `gctx.Cost` 为 `0`，跳过 Credits 扣减、限流调整与 EMA 更新。
2. **`create` 异步后台非终态返回**：当 `gctx.InteractionOp == InteractionOpCreate && gctx.InteractionBackground` 且当前既未观测到真实终态标签也无有效非零 `OutputTokens`/`InputTokens`（除入站限流预估外——注意 `RateLimitFilter` 会在入站设置 `gctx.InputTokens` 为预估值！因此需要区分“入站预估”与“上游真实观测”，可在 `GatewayContext` 通过 `gctx.HasObservedUsage()` 或在 `ObserveUsage` 中置 `UsageObserved = true` 标记真实上游用量）：
   * **重要设计**：`RateLimitFilter` 在入站时会写入估算的 `gctx.InputTokens`（`pkg/filters/inbound/limit.go:63`）。因此，`GatewayContext` 新增 `UsageObserved bool`（由 `ObserveUsage` 实际观测到任一有效 usage 字段时置为 `true`）。
   * 若 `create` + `background: true` 返回 `status: "in_progress"` 且 `!gctx.UsageObserved`：清空 `gctx.InputTokens`/`OutputTokens`/`CachedTokens`/`CacheCreationTokens`/`Cost`，不置位 `usage_settled`，退回入站阶段已预扣的 `token`/`cost` 限流额度（在 `settleLegacyLimits` / `settleReservations` 以 `actual = 0` 退回），不扣 Credits。
3. **拿到真实用量或终态的请求**（同步/流式 `create`，或后台任务的 `get`/`cancel`）：
   * **若存在持久化绑定**（非 `store == false` 且 `gctx.InteractionID != ""`）：
     * 若 `gctx.InteractionUsageSettled` 已为 `true`，直接判定为重复查询；否则调用 `StateStore.ClaimInteractionUsageSettlement(settlementCtx, gctx.InteractionID, ttl)` 原子抢占。
     * **已被结算过（`claimed == false`）**：
       * 将 `gctx.InputTokens`、`gctx.OutputTokens`、`gctx.CachedTokens`、`gctx.CacheCreationTokens`、`gctx.Cost` 全部归零，打标 `gctx.Tags["interaction_usage_already_settled"] = "true"`。
       * 跳过 Credits 扣减、限流对账与 EMA 更新。
       * 后续 `MetricsFilter`（仅在 `> 0` 时累加 Token 和 Cost）与 `AccessLogFilter` 均只记录零 token / 零费用的查询审计行，**彻底杜绝重复 `GET` 导致的二次扣费与指标翻倍**。
     * **首次抢占成功（`claimed == true`）**：
       * 正常执行 `finalizeUsage` → 扣减 Credits → 对账限流 → 更新 EMA → 后续 Metrics 与 ClickHouse AccessLog 记录本次真实消费。
       * **限流对账对齐**：对于 `get` / `cancel` 首次结算（因入站 `RateLimitFilter` 跳过了 `token`/`cost` 预扣）：
         * 当 `TrackLimitReservations == false`（普通模型 `settleLegacyLimits`）：`estimated` 必须按 `0` 计算（不减去未发生过的预估值），直接按 `actual` 增加限流桶消耗（若窗口配置了 `BurstRatio > 0` 则调用 `RateLimitAdjust`，否则调用 `RateLimitIncr`）。
         * 当 `TrackLimitReservations == true`（`LimitReservations` 中无 `token`/`cost` 条目）：直接遍历 `gctx.Policy.LimitPolicies` 中匹配的 `token`/`cost` 策略写入实耗增量。
   * **若为无状态模式（`store == false`）**：不查抢占锁，`create` 按既有逻辑直接结算一次。
   * **存储异常兜底**：
     * 同步/非 background `create` 若 `ClaimInteractionUsageSettlement` 因瞬时存储故障返回 error：放行本次结算（宁可极罕见重复也不漏扣），同时记录 Error 日志。
     * `get`/`cancel` 若因存储故障无法确认是否已结算：返回 error 触发 `Engine` 补偿队列（`CriticalOutboundFilters` 的 `enqueueCompensation`）并记录 Error 日志，不盲目扣费。

---

## 6. 模块设计 4：Admin 控制台与 Standalone 适配

### 6.1 Admin 后端（[tokenlive-admin](/Users/chenzhiguo/Projects/tokenlive-admin)）
* **端点连通性探测（[internal/mods/resource/biz/endpoint.biz.go](/Users/chenzhiguo/Projects/tokenlive-admin/internal/mods/resource/biz/endpoint.biz.go)）**：
  * 新增枚举值 `endpointProbeGeminiInteractions`。
  * 更新 `selectEndpointProbeKind`：
    * 若模型 `request_types` 同时包含 `gemini_generate_content` 与 `gemini_interactions`（或仅 `gemini_generate_content`），仍走现有 `endpointProbeGemini`（`/models/{model}:generateContent`）。
    * 若模型**仅**声明 `gemini_interactions`（未声明 `gemini_generate_content`），走 `endpointProbeGeminiInteractions`。
  * 新增 `buildGeminiInteractionsProbe(baseURL, model)`：构造向 `POST {normalizedBase}/interactions` 的无状态极简探测请求：
    ```json
    {
      "model": "<realModel>",
      "input": "ping",
      "store": false,
      "generation_config": { "max_output_tokens": 1 }
    }
    ```
    显式传 `"store": false` 以免在管理员测试连接时于上游账号产生持久历史记录。
  * 新增 `evaluateGeminiInteractionsTestResult`：校验 `200 OK`、非错误 JSON，并从 `outputs` / `steps` 提取文本摘要（无文本时提示连接成功）。header 鉴权（`x-goog-api-key`）与 `CheckRedirect` 策略与 `endpointProbeGemini` 一致。
* **BaseURL 规整（[internal/mods/resource/biz/provider_gemini_models.go](/Users/chenzhiguo/Projects/tokenlive-admin/internal/mods/resource/biz/provider_gemini_models.go)）**：
  * `normalizeGeminiModelsBaseURL` 尾部裁剪循环除 `/models`、`/openai` 外，同步兼容裁剪 `/interactions` 后缀，防止管理员复制完整端点地址误填。
* **配置同步（[redis_sync.go](/Users/chenzhiguo/Projects/tokenlive-admin/internal/mods/resource/biz/redis_sync.go) & [gateway_sync.go](/Users/chenzhiguo/Projects/tokenlive-admin/internal/mods/resource/biz/gateway_sync.go)）**：
  * `request_types` 字符串数组经现有同步链路原样发布至 Redis（`aigw:config:endpoints:{modelCode}`）及 Embedded/HTTP `GatewayConfig`，无需结构变更，仅补充单元测试覆盖 `gemini_interactions`。

### 6.2 Admin 前端（[tokenlive-admin/frontend](/Users/chenzhiguo/Projects/tokenlive-admin/frontend)）
* **[ModelEditDialog.vue](/Users/chenzhiguo/Projects/tokenlive-admin/frontend/src/views/resource/ModelEditDialog.vue)**：在 `request_types` 多选框新增选项 `<a-select-option value="gemini_interactions">Gemini Interactions</a-select-option>`。
* **[ProviderImportMappingDialog.vue](/Users/chenzhiguo/Projects/tokenlive-admin/frontend/src/views/resource/ProviderImportMappingDialog.vue)**：
  * `hasIncompatibleExistingRequestTypes`：对于 `gemini` 协议提供商映射到已有模型，放宽为已有模型需包含 `gemini_generate_content` **或** `gemini_interactions`。
  * 导入新建 `gemini` 模型时，默认 `request_types` 设为 `JSON.stringify(['gemini_generate_content', 'gemini_interactions'])`，管理员可在后续编辑中按需删除其一。
* **[zh-CN/pages.js](/Users/chenzhiguo/Projects/tokenlive-admin/frontend/src/locales/lang/zh-CN/pages.js)** 与 **[en-US/pages.js](/Users/chenzhiguo/Projects/tokenlive-admin/frontend/src/locales/lang/en-US/pages.js)**：补充映射兼容提示与模型能力提示中英文文案，体现支持 `gemini_generate_content` 与 `gemini_interactions`。
* 修改所有 `.vue` / `.js` 文件后运行 `npm run prettier`（或 `npx prettier --config .prettierrc --write`）保证格式规范。

### 6.3 Standalone（[tokenlive-standalone](/Users/chenzhiguo/Projects/tokenlive-standalone)）
* [internal/assemble/assemble.go](/Users/chenzhiguo/Projects/tokenlive-standalone/internal/assemble/assemble.go) 通过 `gw.RegisterGin(r)` 与 `hub.GatewayConfig()` 自动接入路由与配置下发，无新增独有逻辑；需将 `tokenlive-gateway` 与 `tokenlive-admin` 的依赖指向更新后的版本/工作区并跑通集成回归。

---

## 7. 验证与测试矩阵（Verification Plan）

### 7.1 `tokenlive-gateway` 单元测试
* **`pkg/usage/decoders_test.go`**：
  * 非流式顶层 `usage` 与 SSE `interaction.completed` / `interaction.incomplete` 嵌套 `interaction.usage` 解析。
  * `total_thought_tokens` 归并入 `OutputTokens`、`total_tool_use_tokens` 归并入 `InputTokens`、`total_cached_tokens` 保留为输入子集。
  * 无效 JSON / 空帧 / 零值占位帧不覆盖已累积用量。
* **`pkg/store/memory_test.go` & `pkg/store/redis_test.go`**：
  * `SaveInteractionBinding` / `GetInteractionBinding` / `DeleteInteractionBinding` 往返与 TTL 过期行为。
  * `ClaimInteractionUsageSettlement` 并发竞态下严格仅一个调用方返回 `true`。
* **`pkg/core/types_test.go` & `pkg/core/engine_test.go`**：
  * `ProtocolGemini` 对存量 `gemini_generate_content` 自动兼容 `gemini_interactions`；`gemini_interactions`-only 端点拒绝 `gemini_generate_content`。
  * `/v1/interactions*` 与 `/v1beta/interactions*` 路由识别、`:id` URL 解码、`?stream=true` 解析及 `x-goog-api-key` / `?key=` 提取。
* **`pkg/routers/router_test.go` & `pkg/invoker/cluster_test.go`**：
  * `pinned_endpoint` 按 `EndpointID` 精确过滤与按 `ProviderCode + UpstreamKeyHash` 跨模型过滤。
  * 钉死端点熔断或被其他 Router 淘汰时立即置 `FatalErr` 并阻断故障转移与跨模型 Fallback。
  * `PreviousInteractionUnbound` 单端点放行、多端点 404 拦截。
* **`pkg/filters/inbound/validate_test.go` & `pkg/filters/inbound/filter_test.go`**：
  * `create` 校验（缺 `model`、带 `agent` 无 `model`、空 `input`、`background:true` + `store:false`）。
  * 控制操作（`get`/`cancel`/`delete`）通过 `AuthFilter` 校验，跳过 `CreditsCheckFilter` 与 `token`/`cost` 限流，保留 `request` 限流。
* **`pkg/llm/providers/gemini_test.go` & `pkg/llm/sse_parser_test.go`**：
  * 4 类操作构造正确 HTTP Method、上游 URL 与白名单 query（过滤客户端 `key`/`api_key`）。
  * `ProviderInvoker` 仅在 `create` 改写 `model`，不改写 `get`/`cancel`/`delete` 空体。
  * SSE 首帧 `interaction.created` 触发绑定回调、`step.delta` 字符长度累计、终态事件打标与异常断流检测。
* **`pkg/filters/outbound/token_settlement_test.go` & `pkg/filters/outbound/usage_settlement_test.go`**：
  * `delete` 零费用零扣款。
  * `background: true` 未完成 `create` 清空估算并退回限流预扣。
  * `background: true` 首次 `get`/`cancel` 拿终态时完整扣 Credits、按实耗记账限流、写真实 Metrics & AccessLog；后续重复 `get` 全量归零防重扣。
  * `store: false` 无状态请求直结一次；`backfillStreamUsage` 在 `background: true` 断连时不估算扣费。

### 7.2 `tokenlive-gateway` 端到端集成测试
* 新增 `internal/server/gemini_interactions_test.go`（参照 [internal/server/gemini_generation_test.go](/Users/chenzhiguo/Projects/tokenlive-gateway/internal/server/gemini_generation_test.go)）：
  * 使用多后端 `httptest.Server` 覆盖 `/v1/interactions` 与 `/v1beta/interactions` 全生命周期：
    1. 同步创建 + 同模型 `previous_interaction_id` 续聊 + 跨模型同 Key 续聊，断言二次请求严格落到同一物理上游/同 Key 上游。
    2. SSE 流式创建（含思考 token 与工具 token）+ 首帧落库 + 断线后 `GET ?stream=true&last_event_id=...` 续传。
    3. `background: true` 异步创建 → 轮询 `GET`（首次 `in_progress` 不结算、首次 `completed` 结算一次、再次 `GET` 不重复扣 Credits/写费用）→ `POST .../cancel` → `DELETE`。
    4. 跨租户 / 跨用户访问 `GET` / `cancel` / `DELETE` / `previous_interaction_id` 统一返回 `404`。
    5. 钉死端点熔断后返回错误而非漂移到另一 Key 的端点。

### 7.3 `tokenlive-admin` 与 `tokenlive-standalone` 回归
* **Admin Go 测试**：更新并运行 [endpoint_gemini_test.go](/Users/chenzhiguo/Projects/tokenlive-admin/internal/mods/resource/biz/endpoint_gemini_test.go)、[provider_gemini_models_test.go](/Users/chenzhiguo/Projects/tokenlive-admin/internal/mods/resource/biz/provider_gemini_models_test.go) 与 [redis_sync_test.go](/Users/chenzhiguo/Projects/tokenlive-admin/internal/mods/resource/biz/redis_sync_test.go)（覆盖 `endpointProbeGeminiInteractions`、`/interactions` URL 归一化与配置下发）。
* **Admin 前端测试**：更新并运行 [provider-gemini-models.test.mjs](/Users/chenzhiguo/Projects/tokenlive-admin/frontend/tests/provider-gemini-models.test.mjs)，并执行 `prettier` 检查。
* **Standalone 测试**：运行 `tokenlive-standalone` 的 `go test ./internal/assemble/...` 验证一体化路由挂载与嵌入式配置同步正常。

---

## 8. 已知边界与后续演进（Known Boundaries & Future Work）

1. **永不回查的 `background: true` 异步任务**：若客户端提交 `background: true` 后从不调用 `GET /interactions/{id}` 或 `POST /interactions/{id}/cancel`，网关一期不会主动轮询 Google 后台并执行扣费。若后续面向高额异步 Agent/Deep Research 任务需要强兜底，可在 `StateStore` 增加待结算索引并挂载独立后台对账 Worker。
2. **托管 Agent（`agent` 字段）支持**：当后续需要支持 `deep-research-v1` 等无 `model` 字段的托管 Agent 时，需在模型/路由实体中定义 Agent 映射与独立计费策略，并在 `parseRequest` 与 `ValidateFilter` 放开 `agent` 入口。
3. **跨协议翻译**：当前仅支持 Gemini 原生透传；若未来需要让 OpenAI `/responses` 或 Anthropic `/messages` 客户端复用本能力（或反之），可在 `pkg/llm/translate` 增量扩展双向适配器，不影响本次设计的核心状态与结算契约。
