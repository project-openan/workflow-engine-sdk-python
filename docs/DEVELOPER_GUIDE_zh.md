# Python SDK 开发指南

[English](DEVELOPER_GUIDE.md) · [文档索引](README.md)

本次提交准备 26-winter `1.0.0` 发布（推送 `v1.0.0` 标签后由发布流程发布到 PyPI）。本文覆盖安装验证、业务回调、执行、事件、独立协议操作、认证、TLS、PSOP 检索和执行上报；完整的英文版可运行示例见 [English Developer Guide](DEVELOPER_GUIDE.md)。

## 1. 安装与验证

SDK 要求 Python 3.12+，依赖 `a2a-sdk[grpc]>=1.1.2,<2` 和 `a2a-t-sdk>=1.2.0,<2`。使用发布包时从 PyPI 安装 `workflow-exec-engine`。在仓库根目录执行以下命令可验证当前源码和发布物。

```bash
python -m pip install -e ".[dev,samples]"
python -m pytest tests samples -q
python -m build
python scripts/check_distribution.py dist
```

`tests/` 是 SDK 回归，`samples/` 用例通过本地 HTTP 验证 SPN 场景；只跑 SDK 测试可用 `python -m pytest tests -q`。`scripts/check_distribution.py` 检查 wheel 和 sdist，再在独立环境安装 wheel 并运行两节点流程。CI 与发布流程会运行两个测试目录，并在独立虚拟环境中验证构建产物。

宿主的 `A2ATClient` 使用已有 `.env` 文件构造。文本生成与语义校验需要配置 LLM；确定性的 `from_data` 协商生成不调用 LLM。

## 2. 工作流模型

宿主可以通过 `Workflow.from_dict()` 构建本地工作流，也可以通过 `load_psop()` 加载中心的 PSOP。每个步骤包含 `name`、`step_type`、`subtasks` 和可选的 `next`，任务声明目标 `agent` 并提供 `description`。

```python
from workflow_engine import BusinessInput, Task, Workflow

workflow = Workflow.from_dict({
    "name": "parallel-diagnosis",
    "steps": [
        {
            "name": "dispatch",
            "layer": 0,
            "step_type": "AllSuccess",
            "subtasks": [
                {"agent": "domain-a", "skill": "diagnose", "description": "diagnose A"},
                {"agent": "domain-b", "skill": "diagnose", "description": "diagnose B"},
            ],
            "next": [{"step": "aggregate", "condition": ""}],
        },
        {
            "name": "aggregate",
            "layer": 1,
            "step_type": "SelfLoop",
            "context_from": ["dispatch"],
            "subtasks": [{"agent": "host", "description": "aggregate results"}],
        },
    ],
})
```

`Task.input` 可以承载自然语言文本或 JSON 兼容的结构化数据；省略时使用 `description` 文本：

```python
Task(agent="domain-a", input=BusinessInput.from_text("diagnose circuit"))
Task(agent="domain-b", input=BusinessInput.from_data({"circuit_id": "C-1"}))
```

| 步骤类型 | 调度语义 |
| --- | --- |
| `AllSuccess` | 并发执行子任务，全部成功后步骤才成功 |
| `AnySuccess` | 首个成功子任务完成步骤，其余未完成的子任务被取消 |
| `SelfLoop` | 宿主通过 `on_self_task` 本地执行子任务 |

`context_from` 省略时读取直接前驱，`["*"]` 读取所有祖先，空列表不传上游结果。也可指定需要的祖先步骤名称；`context_from` 只选择证据，不改变调度边。

## 3. 实现业务回调

| 回调 | 宿主职责 |
| --- | --- |
| `on_task(TaskRequest)` | 读取当前输入与任务指令，生成 `MessageContent`。可用 `A2atMessages.from_generated()` 保留协议元数据，由 SDK 发送。 |
| `on_self_task(TaskRequest)` | 执行本地任务或汇总上游 `outputs`，返回 `TaskResult`。 |
| `on_route(RouteRequest)` | 为每条非空条件边返回 `RouteDecision.allow()` 或 `RouteDecision.deny()`。空条件边直接放行。 |
| `on_negotiation(NegotiationRequest)` | 基于先前请求及远端证据返回 `NegotiationReply.send()` 或 `NegotiationReply.stop()`。 |

当前任务输入位于 `request.input`；`request.workflow_input.upstream_results` 按步骤组织上游任务及其输出、状态和诊断。`on_task` 可用的字段包括 `execution_id`、`task_id`、`input`、`agent_name`、`skill`、`instruction`、`step_name`、`language` 与 `workflow_input`。Task-T 与 Negotiation-T 的模板、内容生成、语义校验和所需的 LLM 由宿主通过 `a2a-t-sdk` 管理；接入时构造 `A2ATClient` 并传入实际配置文件路径。

`on_task` 中不要调用 `WorkflowEngineClient.send_message()`：执行器会发送回调返回的内容，并在等待和协商过程中保持协议身份一致。

```python
import asyncio

from a2a.types import Part
from a2a_t.client import A2ATClient
from a2a_t.core.standard_templates import PRIVATE_LINE_COMPLAINT_URI
from workflow_engine import A2atMessages, ControlPoint

a2at_client = A2ATClient(env_path=a2at_env_path)


class Callbacks(ControlPoint):
    async def on_task(self, request):
        generated = await asyncio.to_thread(
            a2at_client.generate_task_prompt_from_text,
            request.input.text,
            PRIVATE_LINE_COMPLAINT_URI,
        )
        return A2atMessages.from_generated(generated, [Part(text=request.instruction)])
```

`on_self_task` 返回零个或多个输出；输出可以是文本或结构化 JSON，也可包含嵌套数组。使用 `TaskResult.failed(code, message)` 或抛出 `BusinessFailure` 表达安全的业务失败。`on_route` 对每条非空边独立调用，`request.current_results` 是源步骤产生的结果，`request.workflow_input` 是选定的上游窗口。

协商回调需要宿主完成校验与内容生成；以下方法并入上节的 `Callbacks` 类，并沿用同一个 `a2at_client` 与 `Part` 导入：

```python
from a2a_t.core.standard_templates import (
    INFORMATION_NEGOTIATION_ACCEPT_REJECT_URI,
    INFORMATION_NEGOTIATION_PROPOSE_URI,
)
from a2a_t.negotiation.content import (
    InformationEndingContent,
    NegotiationConclusion,
    NegotiationEndingData,
    NegotiationItem,
)
from workflow_engine import A2ATExtension, A2atMessages, ControlPoint, NegotiationReply


class Callbacks(ControlPoint):
    async def on_negotiation(self, request):
        context = A2atMessages.negotiation_context(request.received)
        metadata = request.received.message.metadata
        remote_prompt = metadata[A2ATExtension.NEGOTIATION_T.uri]
        validated = a2at_client.validate_propose_prompt_and_data_filling(
            remote_prompt,
            context,
            {
                "type": "object",
                "properties": {
                    "items": {"type": "array", "items": {"type": "string"}, "minItems": 1},
                    "relationship": {"type": "string", "nullable": True},
                },
                "required": ["items"],
            },
            INFORMATION_NEGOTIATION_PROPOSE_URI,
        )
        supplied = [
            NegotiationItem(name, resolve_business_value(name, request, validated.data))
            for name in validated.data["items"]
        ]
        generated = a2at_client.generate_negotiation_accept_prompt_from_data(
            NegotiationEndingData(
                context,
                InformationEndingContent(NegotiationConclusion.ACCEPT, supplied),
            ),
            INFORMATION_NEGOTIATION_ACCEPT_REJECT_URI,
        )
        return NegotiationReply.send(
            A2atMessages.from_generated(
                generated, [Part(text="business-supplied clarification")]
            )
        )
```

`request.previous_exchanges` 是已排序的历史，`remaining_wait_seconds` 是剩余预算。宿主校验并解释提案后再决定；Accept、Reject、Abort 复用收到的 `id`、`round` 与 `maxRounds`，SDK 只写入终态 `performative`。不要调用已移除的 `start_negotiation`、`receive_negotiation`、`continue_negotiation`，也不要发送旧的 `negotiationId/status/extra` 结构。本地停止使用 `NegotiationReply.stop("negotiation.rejected", "Host rejected the proposal")`；若远端任务已存在，本地停止、超时、取消或无效协商响应会触发有界的尽力 A2A 任务取消，但不会伪造 Reject/Abort，也不覆盖原始失败。

## 4. 执行与资源归属

```python
transport = A2ATransport(
    agent_cards,
    credentials_config="agent_credentials.json",
    ssl_verify=True,
    ca_certs_path="ca.pem",
    preferred_protocol="HTTP+JSON",
    send_timeout_seconds=600,
)
client = WorkflowEngineClient(transport, max_negotiation_exchanges=3)
result = await WorkflowExecutor(
    workflow, Callbacks(), client,
    runtime_intent="diagnose service",
    lang="en",
).run()
await transport.close()
```

高层 runner 产出事件，并只关闭自己创建的资源：

```python
async with A2ATransport(agent_cards) as transport:
    async for event in execute_psop(
        workflow,
        agent_cards,
        Callbacks(),
        engine_client=WorkflowEngineClient(transport),
        on_finish=persist,
    ):
        publish(event)
```

传入 `engine_client` 时，调用方负责关闭它。一个 `WorkflowEngineClient` 同一时刻只能绑定一个活动执行；并发执行需分别创建 client，除非适配器明确支持共享 transport。

`WorkflowExecutionClient` 描述执行器与 runner 接受的派发、超时和绑定契约；宿主拥有传入的 client。自定义 client 可实现 `map_task_failure(error: BaseException) -> TaskResult | None`，把已识别的协议错误及详情写入执行历史；返回 `None` 时使用执行器默认映射。需要独立映射错误时，从 `workflow_engine.client` 导入 `map_task_failure`，从 `workflow_engine.core.failure_mapping` 导入 `failure_to_task_result`，并传入 `map_protocol_failure=map_task_failure`。

## 5. 读取事件和结果

Runner 生命周期事件：`start`、`complete`、`error`、`close`。

执行器事件：`step_start`、`step_complete`、`task_request`、`task_response`、`task_status_changed`、`route_decision`、`workflow_complete`。

远端交互事件：`agent_request`、`agent_response`、`agent_status_update`、`agent_artifact_update`、`agent_message_event`、`negotiation_request`、`negotiation_resolved`、`negotiation_failed`。

运行事件封装为 `type`、`data`、`timestamp`；每条执行器事件包含 `execution_id`。`route_decision` 包含源 `step`、目标 `next`、原始 `condition`、`conditional`、`allowed` 与 `reason`。`task_response` 记录节点状态、业务输出及错误，`step_complete` 与 `workflow_complete` 表示步骤和工作流阶段结束；`complete` 或携带 `history` 的 `error` 提供执行历史，最后收到 `close`。如需在应用层筛选或转换事件，可传入 `on_event`。

## 6. 独立的授权和订阅

Authorization-T 和 Notification-T 使用各自的 `A2ATransport` 与 `ExtensionSender`，与工作流任务的连接、运行时和生命周期分离。授权是一次性操作，`send_authorization()` 等待远端任务终态；通知使用 `open_notification()` 返回的长连接句柄，`acknowledgement` 表示订阅结果，`completion` 表示流结束。单条通知结果不结束订阅；持续到达的 SSE 心跳可保持连接存活，显式取消、停机、远端 EOF、空闲超时或传输异常才会结束流。`heartbeat` 与 `is_healthy(maximum_idle_seconds)` 可用于本地存活性判断。示例与 ACK、空闲超时说明见[英文开发指南](DEVELOPER_GUIDE.md#6-authorization-t-and-notification-t)。

## 7. 读取和管理远端任务

`WorkflowEngineClient` 提供 `get_task()`、`list_tasks()`、`subscribe_to_task()` 和 `cancel_task()`。这些 API 操作 A2A 远端任务，使用远端任务 ID；工作流历史中的逻辑 `task_id` 和中心的 `execution_id` 用于关联流程内节点和运行记录。取消任务不等同于 Negotiation-T Abort。示例或测试可在运行前清理未完成任务，这是应用行为，执行器不会自动取消无关远端任务。

## 8. 认证和凭据

`A2ATransport` 支持 AgentCard 凭据、自定义 `AuthProvider` 与凭据配置文件。凭据文件以 AgentCard 名称和 security-scheme 名称索引；登录响应 Token 默认取 `accessSession` 字段，可用 `token_field` 指向嵌套字段。密码可使用引擎支持的 `enc:` 加密形式。

重复凭据可定义在 `profiles` 下，由 `agents` 绑定，Agent 可提供嵌套 `overrides`：

```json
{
  "profiles": {
    "shared-login": {
      "bearer": {
        "login_url": "https://identity.example/login",
        "request_fields": {"username": "user", "password": "enc:<iv>:<ciphertext>"},
        "token_field": "accessSession"
      }
    }
  },
  "agents": {
    "domain-a": {"profile": "shared-login"},
    "domain-b": {
      "profile": "shared-login",
      "overrides": {"bearer": {"request_fields": {"username": "domain-b-user"}}}
    }
  }
}
```

未知 profile、畸形配置、显式配置缺失的文件、缺少有效密钥的加密值都会在构造 transport 时失败。AgentCard 凭据与管理面认证、注册中心 Token 相互独立。也可实现 `AuthProvider`：

```python
class Provider(AuthProvider):
    def apply_auth(self, agent_name, agent_card, headers):
        headers["Authorization"] = f"Bearer {token_service.get_or_refresh(agent_name)}"
```

认证提供器拥有 Token 获取；引擎不读取提供器私有的用户名、密码或登录地址。配置凭据与提供器为同一请求头生成不同值时，请求失败。管理请求可使用静态 `access_token`，或传入实现异步 `headers(url, client)` 的 `HttpHeaderProvider`；两者互斥。`BearerAuth` 支持固定 Token 或同步 Token 提供函数。`invalidate(url, rejected_headers)` 可在支持的流程中允许一次 401 后重试；继承 `HttpAuthProvider` 可获得返回 `False` 的默认实现。

## 9. TLS 和诊断

TLS 默认验证服务端证书。HTTP 支持 `ca_certs_path`、`client_cert_path`、`client_key_path`、`client_key_password` 与 `crl_path`；内置 gRPC 传输支持 CA 与 mTLS，配置 CRL 的 gRPC 连接会报错，需要 CRL 时使用 HTTP。显式指定的协议必须在 AgentCard 中声明。

标准安装会解析 `a2a-sdk[grpc]` 并安装 `grpcio`。仅使用 HTTP 的宿主可在未安装 `grpcio` 时导入并运行 SDK；使用 gRPC 的宿主升级时应重新解析依赖。

加密的 Agent 凭据可为每个 `A2ATransport` 传入 `credential_encryption_key=<64 位十六进制密钥>`（可由 Secret 管理器提供）；未传入时回退到 `A2AT_CRED_KEY`。密钥不会被记录。协议正文日志默认关闭，设置 `WORKFLOW_ENGINE_PROTOCOL_LOGGING=true` 可按需开启；正文中凭据形状的值始终脱敏，敏感请求头默认脱敏。

远端 A2A 失败使用 `a2a.<reason>` 或 `a2a.http.<status>`；`error_details` 与 Java SDK 的 `httpStatus`、`code`、`status`、`reason`、`domain`、`details`、`retryAfter` 字段一致。没有协议事件的响应流按 `a2a.empty_stream` 失败。

`RegistryClient` 与 `load_psop` 的 `connect_timeout_seconds`、`read_timeout_seconds` 默认均为 30 秒；`search_psop` 默认连接 30 秒、读取 120 秒，因为中心使用语言模型对目录排序。超时值必须为正数。

## 10. 检索并加载 PSOP

中心认证独立于业务 AgentCard 的 `AuthProvider` 凭据。编排中心公开 API 与网页登录使用同一账号：先在 UI 完成首次改密，再向 `POST /api/v1/auth/token` 提交账号密码，并在后续请求的认证头发送返回的 Bearer；不要把 Token 放在查询字符串中。

最小可用路径是使用 SDK 提供的 `OrchestrationAccountAuth`（自 0.1.1 起可用）：首次请求时按调用方的 TLS 身份登录，按 `expires_in` 在单调时钟上缓存 Token，401 后只续期一次，并把凭据限定在该中心的公开编排 API 与 `/api/v1/execution-events`。中心地址可含部署路径前缀。

```python
import os
from workflow_engine import OrchestrationAccountAuth, load_psop, search_psop

center = os.environ["ORCH_URL"]
auth = OrchestrationAccountAuth(
    center, os.environ["ORCH_USERNAME"], os.environ["ORCH_PASSWORD"],
)
tls_options = {"ssl_verify": True, "ca_certs_path": "/run/secrets/center-ca.pem"}
matches = await search_psop(center, "诊断专线投诉", top_n=5, auth_provider=auth, **tls_options)
workflow = await load_psop(center, matches[0].workflow_id, auth_provider=auth, **tls_options)
```

宿主也可以自行登录并管理 Token，再把 `access_token` 传给 `search_psop` / `load_psop`；SDK 同样提供 `OrchestrationAccountAuth` 托管该生命周期。两种路径都遵循：不在 401 上循环、不在 403/503 上刷新、不重放写请求和执行请求。宿主已拥有 OAuth2 库时，可为注册中心、PSOP 和执行上报实现异步 `HttpHeaderProvider.headers(url, client)`；提供者还可实现 `invalidate(url, rejected_headers)` 以允许一次 401 后重试。注册中心操作永不自动重放。

`RegistryClient` 使用独立的注册中心 Token 与 TLS 身份；`fetch_raw_agent_cards()` 可返回原始目录，交给 `execute_psop` 后由 SDK 按 PSOP 引用筛选并校验。自行构造 transport 时，可用 `Workflow.referenced_agent_names()` 先筛选目录。

选择 PSOP 时，`search_psop` 按业务意图返回候选，`load_psop` 读取选定定义；`Workflow.declared_host()` 读取 `workflow_host` 或从旧定义的 `SelfLoop` 推导，并拒绝冲突声明。完整示例见 [SPN 场景](../samples/README.md)。

`ssl_verify=False` 仅用于受控开发环境的自签名端点。它只作用于该 `A2ATransport` 创建的客户端：HTTP 客户端关闭证书校验；gRPC 的非 TLS 目标使用非加密通道，显式 `https://`/`grpcs://` 目标会被拒绝。它不改变进程级 TLS 默认值。

## 11. 执行上报与回放

长驻宿主创建一个 `CenterExecutionReporting(center_url, auth)`。传入 `reporting.for_psop(workflow)` 给 `execute_psop(..., reporter=...)`，SDK 从加载结果读取发布修订 `revision` 和上报身份 `reporting_source`，为每次运行分配新的 `execution_id`，并将有序 CloudEvents 批量发送到 `POST /api/v1/execution-events`。可在编排中心按 `execution_id` 查找执行记录；runner 事件迭代器和独立 Notification-T SSE 订阅与上报生命周期分离。

```python
from workflow_engine import CenterExecutionReporting
from workflow_engine.observation import ContentCapture

reporting = CenterExecutionReporting(
    center_url, auth, capture=ContentCapture(2000, ("diagnosis",)),
)
```

- 默认回放包含节点状态与可读摘要。`ContentCapture(0, ())` 只上报状态；`ContentCapture()`（构造默认值）不保留文本但允许全部非敏感结构化输出，因此需要限制披露时应显式给出键名单或空元组。
- 会话绑定首次获准上报的 PSOP 所提供的身份。后续 PSOP 返回不同身份时，`for_psop` 返回 `None`，已开始的运行继续上报。
- 缓存默认位于 `~/.openan/execution-events`。`OPENAN_EXECUTION_SPOOL` 可调整根目录。多个进程共用上报身份时，分别设置持久的 `OPENAN_EXECUTION_INSTANCE`，或使用不同的 spool 目录。
- 执行和上报分别处理。需要确认送达时，通过 `asyncio.to_thread(reporter.await_delivery, execution_id, timeout)` 等待一次运行的完整确认。宿主停机时使用 `await asyncio.to_thread(reporting.close)`，为上报线程和异步认证回调留出收尾时间。
- 关闭默认共用一个超时预算。可分别传入 `persist_timeout`、`delivery_timeout`、`shutdown_timeout` 为写盘、送达和线程退出设置独立预算。用 `wait_persisted(timeout)` 确认写盘线程已处理完队列，用 `wait_closed(timeout)` 确认线程已退出并释放独占锁；两种等待都应通过 `asyncio.to_thread` 调用。直接使用 `ExecutionReporter` 时，`close(timeout)` 的返回值表示待发送队列是否排空。使用相同端点、上报身份和 spool 根目录重启后，已落盘的待确认事件会重试。

独立签发上报 Token 和 source 的宿主也可直接使用 `ExecutionReporter`。完整演示见 [SPN 场景](../samples/README.md)，包括真实 A2A-T HTTP 交互和模拟诊断结果。
