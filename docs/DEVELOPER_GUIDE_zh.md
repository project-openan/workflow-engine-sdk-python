# Python SDK 开发指南

[English](DEVELOPER_GUIDE.md) · [文档索引](README.md)

## 1. 安装与验证

SDK 要求 Python 3.12+，依赖 `a2a-sdk[grpc]>=1.1.2,<2` 和 `a2a-t-sdk>=1.2.0,<2`。使用发布包时从 PyPI 安装 `workflow-exec-engine`。在仓库根目录执行以下命令可验证当前源码和发布物。

```bash
python -m pip install -e ".[dev,samples]"
python -m pytest tests samples -q
python -m build
python scripts/check_distribution.py dist
```

`tests/` 是 SDK 回归，`samples/` 用例通过本地 HTTP 验证 SPN 场景。`scripts/check_distribution.py` 检查 wheel 和 sdist，再在独立环境安装 wheel 并运行两节点流程。

## 2. 工作流模型

宿主可以通过 `Workflow.from_dict()` 构建本地工作流，也可以通过 `load_psop()` 加载中心的 PSOP。每个步骤包含 `name`、`step_type`、`subtasks` 和可选的 `next`，任务声明目标 `agent` 并提供 `description`。

| 步骤类型 | 调度语义 |
| --- | --- |
| `AllSuccess` | 并发执行子任务，全部成功后步骤才成功 |
| `AnySuccess` | 首个成功子任务完成步骤，其余未完成的子任务被取消 |
| `SelfLoop` | 宿主通过 `on_self_task` 本地执行子任务 |

`context_from` 省略时读取直接前驱，`["*"]` 读取所有祖先，空列表不传上游结果。也可指定需要的祖先步骤名称。

## 3. 实现业务回调

| 回调 | 宿主职责 |
| --- | --- |
| `on_task(TaskRequest)` | 读取当前输入与任务指令，生成 `MessageContent`。可用 `A2atMessages.from_generated()` 保留协议元数据，由 SDK 发送。 |
| `on_self_task(TaskRequest)` | 执行本地任务或汇总上游 `outputs`，返回 `TaskResult`。 |
| `on_route(RouteRequest)` | 为每条非空条件边返回 `RouteDecision.allow()` 或 `RouteDecision.deny()`。空条件边直接放行。 |
| `on_negotiation(NegotiationRequest)` | 基于先前请求及远端证据返回 `NegotiationReply.send()` 或 `NegotiationReply.stop()`。 |

当前任务输入位于 `request.input`。`request.workflow_input.upstream_results` 按步骤组织上游任务及其输出、状态和诊断。Task-T 与 Negotiation-T 的模板、内容生成、语义校验和所需的 LLM 由宿主通过 `a2a-t-sdk` 管理。需要接入生成或语义验证时，构造 `A2ATClient` 并传入实际配置文件路径。

## 4. 执行与资源归属

遍历 `execute_psop(workflow, agent_cards, callbacks)` 驱动一次运行，`on_finish` 可读取 `ExecutionResult` 和收集到的事件。`WorkflowExecutor` 提供直接执行入口，SDK 的 `WorkflowEngineClient` 负责 A2A 派发、任务关联和协商。

从注册中心读取卡片时，可把 `RegistryClient.fetch_raw_agent_cards()` 的结果交给 `execute_psop`。SDK 会按 PSOP 的远程节点引用筛选后再校验。自行创建 transport 时，可用 `Workflow.referenced_agent_names()` 先筛选目录。

宿主可实现 `WorkflowExecutionClient` 并通过 `engine_client` 注入。一个内置 `WorkflowEngineClient` 同时绑定一个执行，多个并行运行分别使用独立的 client。宿主负责关闭自己提供的 client，runner 关闭它内部创建的 client。自定义 client 可实现 `map_task_failure(error) -> TaskResult | None`，将已识别的协议错误写入执行历史。返回 `None` 时由执行器处理通用错误，`BusinessFailure` 在核心中优先处理。

宿主需要独立映射错误时，从 `workflow_engine.client` 导入 `map_task_failure`，以 `map_protocol_failure=map_task_failure` 传给 `failure_to_task_result()`。这样可保留 A2A 错误码，其他异常由核心按通用规则处理。

## 5. 读取事件和结果

运行事件封装为 `type`、`data`、`timestamp`。`start.data.execution_id` 可关联同一运行内的步骤、节点和上报。`task_response` 记录节点状态、业务输出及错误，`step_complete` 和 `workflow_complete` 表示步骤与工作流阶段结束。`complete` 或携带 `history` 的 `error` 提供执行历史，最后收到 `close`。如需在应用层筛选或转换事件，可传入 `on_event`。

## 6. 独立的授权和订阅

Authorization-T 和 Notification-T 使用各自的 `A2ATransport` 与 `ExtensionSender`。授权是一次性操作，`send_authorization()` 等待远端任务终态。通知使用 `open_notification()` 返回的长连接句柄，`acknowledgement` 表示订阅结果，`completion` 表示流结束。SSE 心跳与单条通知属于独立订阅，宿主可在取消或停机时调用 `close()`。示例和 ACK、空闲超时说明见[英文开发指南](DEVELOPER_GUIDE.md#6-authorization-t-and-notification-t)。

## 7. 读取和管理远端任务

`WorkflowEngineClient` 提供 `get_task()`、`list_tasks()`、`subscribe_to_task()` 和 `cancel_task()`。这些 API 操作 A2A 远端任务，使用远端任务 ID。工作流历史中的逻辑 `task_id` 和中心的 `execution_id` 用于关联流程内节点和运行记录。

## 8. 认证和凭据

- 业务任务的 AgentCard 凭据可通过 `credentials_config` 或 `AuthProvider` 注入。文件形状见[凭据示例](../examples/agent_credentials.example.json)。
- 管理请求可使用静态 `access_token`，或传入实现异步 `headers(url, client)` 的 `HttpHeaderProvider`。`BearerAuth` 支持固定 token 或同步 token 提供函数。
- `invalidate(url, rejected_headers)` 可在支持的流程中授权一次 401 后重试。继承 `HttpAuthProvider` 可获得返回 `False` 的默认实现。Registry、中心账号和 AgentCard 分别使用各自的认证材料。

## 9. TLS 和诊断

TLS 默认验证服务端证书。HTTP 可配置 CA、mTLS 客户端证书和 CRL，gRPC 支持 TLS 和 mTLS，配置 CRL 的 gRPC 连接会报错。`ssl_verify=False` 用于受控开发环境。协议正文日志默认关闭，排查时可按[英文 TLS 和诊断说明](DEVELOPER_GUIDE.md#9-tls-and-diagnostics)开启。生产凭据和私钥应由宿主管理。

标准安装会解析 `a2a-sdk[grpc]` 并安装 `grpcio`。仅使用 HTTP 的宿主可在未安装 `grpcio` 时导入并运行 SDK。使用 gRPC 的宿主升级时应重新解析依赖。

## 10. 检索并加载 PSOP

中心地址可含部署路径前缀。`OrchestrationAccountAuth` 会按中心缓存账号 token，并在支持的读取路径被 401 拒绝时刷新一次。使用 `search_psop()` 从业务意图获取候选，再用 `load_psop()` 加载宿主选定的定义。`Workflow.declared_host()` 读取 `workflow_host` 或从旧定义的 `SelfLoop` 推导；两处声明冲突时报错。

```python
import os
from workflow_engine import OrchestrationAccountAuth, load_psop, search_psop

center = os.environ["ORCH_URL"]
auth = OrchestrationAccountAuth(center, os.environ["ORCH_USERNAME"], os.environ["ORCH_PASSWORD"])
matches = await search_psop(center, "诊断专线投诉", auth_provider=auth)
# selected_id 由宿主按业务意图和宿主声明，从匹配结果中选出。
workflow = await load_psop(center, selected_id, auth_provider=auth)
```

## 11. 执行上报与回放

长驻宿主创建一个 `CenterExecutionReporting(center_url, auth)`。传入 `reporting.for_psop(workflow)` 给 `execute_psop(..., reporter=...)`，SDK 从加载结果读取发布修订 `revision` 和上报身份 `reporting_source`，并将每次运行的 CloudEvents 批量发送到 `POST /api/v1/execution-events`。编排中心持久化记录和回放结果，可用 `start` 事件中的 `execution_id` 查找。SDK 负责执行和上报，编排中心负责接收、存储和回放。

- 默认回放包含节点状态与可读摘要。`ContentCapture()` 只上报状态，`ContentCapture(2000, ("diagnosis",))` 同时允许指定结构化字段。
- 会话绑定首次获准上报的 PSOP 所提供的身份。后续 PSOP 返回不同身份时，`for_psop` 返回 `None`，已开始的运行继续上报。
- 缓存默认位于 `~/.openan/execution-events`。`OPENAN_EXECUTION_SPOOL` 可调整根目录。多个进程共用上报身份时，分别设置持久的 `OPENAN_EXECUTION_INSTANCE`，或使用不同的 spool 目录。
- 执行和上报分别处理。需要确认送达时，通过 `asyncio.to_thread(reporter.await_delivery, execution_id, timeout)` 等待一次运行的完整确认。宿主停机时使用 `await asyncio.to_thread(reporting.close)`，为上报线程和异步认证回调留出收尾时间。
- 关闭默认共用一个超时预算。可分别传入 `persist_timeout`、`delivery_timeout`、`shutdown_timeout` 为写盘、送达和线程退出设置独立预算。用 `wait_persisted(timeout)` 确认写盘线程已处理完队列，用 `wait_closed(timeout)` 确认线程已退出并释放独占锁。两种等待都应通过 `asyncio.to_thread` 调用。直接使用 `ExecutionReporter` 时，`close(timeout)` 的返回值表示待发送队列是否排空。使用相同端点、上报身份和 spool 根目录重启后，已落盘的待确认事件会重试。

独立签发上报 token 和 source 的宿主也可直接使用 `ExecutionReporter`。完整演示见 [SPN 场景](../samples/README.md)，包括真实 A2A-T HTTP 交互和模拟诊断结果。
