# Python 执行引擎 SDK 设计

[English](DESIGN.md) · [文档索引](README.md)

> 本文为中文精简版；完整架构与失败模型细节见 [English Design](DESIGN.md)。

## 1. 职责边界

宿主负责选择和加载 PSOP、理解业务输入、生成与校验 A2A-T 内容、执行本地任务、决策路由和协商。执行引擎负责 DAG 校验与调度、A2A 消息封装、任务和会话关联、远端等待、协商交互循环以及事件和结果聚合。执行上报由宿主集成的 SDK 发起，编排中心接收并存储运行事件，再提供执行记录回放。

## 2. 组件关系

```text
宿主智能体
  ├─ ControlPoint            业务内容和决策
  ├─ WorkflowExecutor        DAG 校验、就绪调度和结果聚合
  │   └─ WorkflowExecutionClient  派发、超时和执行绑定契约
  │       └─ WorkflowEngineClient  A2A 任务等待、身份关联及协商
  │           └─ A2ATransport       认证、TLS、流归并和连接所有权
  ├─ ExtensionSender         独立授权和通知订阅
  └─ CenterExecutionReporting 上报会话和本地 spool
```

默认传输支持 HTTP+JSON、JSON-RPC 和 gRPC。发送和订阅路径共享事件归并逻辑，已接收的产物分片优先于同 ID 的滞后快照。gRPC 默认验证 TLS 并支持 mTLS；`ssl_verify=False` 时，明文目标（`grpc://` 或裸 host:port）使用非加密通道，显式 `https://`/`grpcs://` 目标会被拒绝。默认 gRPC 传输不接受 CRL 配置。

## 3. 业务回调与数据

| 回调 | 结果 |
| --- | --- |
| `on_task` | `MessageContent`，由 SDK 封装和发送 |
| `on_self_task` | `TaskResult`，记录本地执行结果 |
| `on_route` | `RouteDecision`，按条件边决定后继是否激活 |
| `on_negotiation` | `NegotiationSend` 或 `NegotiationStop`，继续当前远端任务或本地停止 |

`TaskRequest.input` 保存当前任务的输入。`WorkflowInput.upstream_results` 按步骤收集前驱任务结果，并保留来源、任务 ID、输出、接收消息与安全诊断。A2A 消息、任务和产物的元数据分别保留在各自层级。产物存在时从产物提取业务输出，否则使用最终消息。

## 4. 调度与路由

DAG 根步骤独立启动，已激活的全部祖先产生结果后调度后继。就绪步骤和同一步骤内的子任务可以并行。`AllSuccess` 等待全部成功，`AnySuccess` 在首个子任务成功后取消其他未完成的子任务，`SelfLoop` 使用宿主回调就地执行。

每条非空条件边独立判断，空条件边放行。SDK 等待同一源步骤的全部路由决定后再调度后继。任一判断异常时，该源步骤不派发后继。全部拒绝表示当前分支结束。验证会拒绝循环、重名、无效目标和非法上下文来源等定义问题。

## 5. 远端任务与协商

执行器为子任务分配逻辑 `task_id`。客户端发出请求时创建 A2A context ID，收到远端任务 ID 后保持两者关联。`SUBMITTED` 或 `WORKING` 会进入等待，合法的 `INPUT_REQUIRED` 和 Negotiation-T 元数据进入协商。内容生成、等待和协商共享超时预算。运行停止或超时且已知远端任务 ID 时，SDK 尝试取消远端任务并保留原始失败。

## 6. 独立协议操作

`ExtensionSender` 的 Authorization-T 调用等待终态，Notification-T 用 `NotificationSubscription` 管理长连接。订阅确认、收到业务通知与 SSE 流结束具有各自的语义。任务派发、一次性授权、长期订阅由独立的连接实例承载。

## 7. 错误边界

`WorkflowExecutor` 依赖 `WorkflowExecutionClient`，核心处理 `BusinessFailure`、超时、取消和通用任务失败。默认 A2A 客户端将已识别的协议错误映射为 `a2a.<reason>` 并保留结构化详情。自定义客户端可实现 `map_task_failure()`，未提供有效诊断时由核心映射。创建成功的远端任务仍可能在业务执行后失败，SDK 会通过任务状态和 `a2a.task_*` 表达。

## 8. 资源与认证

调用方负责自己创建的 client 和 HTTP 客户端的生命周期。业务 AgentCard 认证与管理面认证各自独立。`HttpHeaderProvider` 只约定认证头获取，拒绝后的凭据刷新由提供者选择支持。TLS 默认验证服务端，协议正文日志按需开启。

## 9. 执行上报与回放

```text
宿主选择并加载 PSOP -> SDK 执行并产生工作流事件
                               |
                               v
                    ExecutionReporter -> 本地 spool
                                             |
                                             v
                     POST /api/v1/execution-events -> 中心存储和回放
```

每次运行生成独立的 `execution_id`，发布修订标识所执行的定义，`reporting_source` 标识获准上报的宿主。事件以运行内序号保持顺序，并发执行可共用上报会话。中心确认连续序列，SDK 保存尚未确认的事件并按条件重试。上报失败时该次执行仍完成自身的结果处理。

SDK 在宿主的 `on_event` 过滤之前将原始事件交给上报器。事件保留步骤、逻辑任务 ID、进度及终态，`ContentCapture` 决定内容摘要和哪些结构化输出能进入回放。调用方式见[开发指南](DEVELOPER_GUIDE_zh.md#11-执行上报与回放)。

`CenterExecutionReporting` 默认使用 `ContentCapture.summaries()`（可读摘要、不含结构化输出）。`ContentCapture(content_chars=0, output_keys=None)` 是构造默认值：不保留文本但允许全部非敏感结构化输出键；仅上报状态应显式传入空白名单，例如 `ContentCapture(0, ())`。需要结构化回放的宿主应显式列出允许的字段。
