# Gateway 核心领域

## Language

### 用量

**Usage（用量）**：一次模型响应产生的累计 token 用量，分为总输入、输出、缓存读取和缓存创建。缓存读取与缓存创建属于总输入的子集。

**Usage observation（用量观测）**：上游在某一帧或完整响应中报告的用量字段，可以只包含部分累计值；多次观测不代表多次新增消耗。

**Finalized usage（定稿用量）**：响应结束后，用已知用量及必要的估算补齐结果确定的本次结算用量。扣款与限额对账使用同一份定稿用量及对应费用。

**Uncached input（未缓存输入）**：总输入中既未命中读取缓存、也不属于缓存创建的部分。Anthropic 的 input_tokens 使用这一口径，其他协议的输入字段可能使用总输入口径。

### 流式投递

**Committed response（响应已提交）**：网关向客户端发出响应头或首批字节后的不可逆状态；进入该状态后不得再切换端点重试、跨模型降级或改写为常规 JSON 错误。
_Avoid_: 首字节延迟替代语义

**Terminal event（流终态事件）**：协议约定用来标志流式响应正常结束或明确失败结束的事件（如 `message_stop`、`response.completed`、`interaction.completed`）。
_Avoid_: 流结束标记

**Premature EOF（早断流）**：流式请求已进入 **Committed response（响应已提交）** 状态后，上游连接正常关闭（EOF）却未收到协议要求的 **Terminal event（流终态事件）**。
_Avoid_: 静默成功

**Client disconnect（客户端断连）**：下游客户端主动取消请求或接收端断管导致的传输中止；不属于上游故障，仍按 **Finalized usage（定稿用量）** 结算已产生的消耗。
_Avoid_: 上游失败

### 错误分类

**Client rejection（客户端拒绝）**：由网关本地策略、入站校验、鉴权、限流或请求方言检查拒绝的请求；不触发上游重试或跨模型降级，也不被熔断降级响应覆盖。
_Avoid_: 普通错误

**Upstream error（上游错误）**：上游服务返回非 2xx HTTP 状态码或发生传输与超时中断导致的失败；可按重试与熔断策略进入容错或降级流程。
_Avoid_: 客户端错误
