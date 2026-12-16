# A2A-T Workflow Engine SDK（Python）

[English](https://github.com/project-openan/workflow-engine-sdk-python/blob/main/docs/README_en.md)

面向宿主智能体的嵌入式工作流执行引擎。引擎负责工作流 DAG、A2A 消息封装、任务与会话关联、远端任务等待、Negotiation-T 交互循环和生命周期；宿主负责业务输入解释、A2A-T 内容生成与语义校验，以及路由和协商决策。

Python 与 Java 版本遵循同一业务契约。当前 Python SDK 要求 Python 3.12+，依赖 `a2a-sdk[grpc]>=1.1.2,<2` 和 `a2a-t-sdk>=1.2.0,<2`。

## 安装

```bash
python -m pip install workflow-exec-engine
```

当前 26-winter 发布版本为 `1.0.0`，历史版本见 [PyPI](https://pypi.org/project/workflow-exec-engine/#history)。主分支后续改动记录在 [Changelog 的 Unreleased 章节](https://github.com/project-openan/workflow-engine-sdk-python/blob/main/CHANGELOG.md#unreleased)。

执行引擎使用 A2A-T core 元数据协调协议。宿主通过 `a2a-t-sdk` 生成和校验 Task-T、Negotiation-T、Authorization-T、Notification-T 的业务内容，并负责需要的 LLM 调用。

## 最小集成

下面的回调示例使用宿主提供的 `agent_cards`、`workflow` 和业务处理函数。[接入示例和运行条件](https://github.com/project-openan/workflow-engine-sdk-python/tree/main/examples)

```python
import asyncio

from a2a.types import Part
from a2a_t.client import A2ATClient
from a2a_t.core.standard_templates import PRIVATE_LINE_COMPLAINT_URI
from workflow_engine import (
    A2ATransport, A2atMessages, ControlPoint, ExtensionSender,
    NegotiationReply, RouteDecision, TaskResult,
    WorkflowEngineClient, WorkflowExecutor,
)


class BusinessCallbacks(ControlPoint):
    async def on_task(self, request):
        # a2a-t-sdk 负责内容生成；执行引擎只接收生成结果并发送。
        generated = await asyncio.to_thread(
            a2at.generate_task_prompt_from_text,
            request.input.text,
            PRIVATE_LINE_COMPLAINT_URI,
        )
        return A2atMessages.from_generated(
            generated,
            [Part(text=request.instruction)],
        )

    async def on_self_task(self, request):
        outputs = aggregate(request.workflow_input.upstream_results)
        return TaskResult.succeeded(outputs)

    async def on_route(self, request):
        # 每条非空条件边独立调用；允许多条边同时返回 true。
        return RouteDecision.allow() if matches(request.condition) else RouteDecision.deny()

    async def on_negotiation(self, request):
        # 宿主基于 a2a-t-sdk 生成终态协商回复
        generated = generate_terminal_negotiation_reply_with_a2at(request)
        return NegotiationReply.send(
            A2atMessages.from_generated(generated, [Part(text="补充后的业务内容")])
        )


a2at = A2ATClient(env_path=a2at_env_path)
async with A2ATransport(agent_cards=agent_cards) as transport:
    client = WorkflowEngineClient(transport)
    result = await WorkflowExecutor(workflow, BusinessCallbacks(), client).run()
```

`on_task` 不接收客户端对象，也不自行发送消息。这样业务代码只负责最终内容，引擎统一保证 A2A 信封、上下文 ID、远端任务 ID、协议头和后续协商仍属于同一次任务交互。

## 加载 PSOP、执行与上报

宿主用同一份编排中心认证加载 PSOP，并从响应中的修订和上报身份创建 reporter。`psop_id` 由宿主按请求选择。每次遍历 `execute_psop()` 启动一次执行，编排中心按 `execution_id` 存储和回放不同运行的步骤、任务及结果。

```python
import asyncio
from workflow_engine import CenterExecutionReporting, execute_psop, load_psop


async def run_and_report(center_url, auth, psop_id, agent_cards, callbacks):
    reporting = CenterExecutionReporting(center_url, auth)
    try:
        workflow = await load_psop(center_url, psop_id, auth_provider=auth)
        async for event in execute_psop(
            workflow, agent_cards, callbacks,
            reporter=reporting.for_psop(workflow),
        ):
            if event["type"] == "start":
                print(event["data"]["execution_id"])
    finally:
        await asyncio.to_thread(reporting.close)
```

`auth` 可使用 `OrchestrationAccountAuth`、`BearerAuth` 或实现 `HttpHeaderProvider` 的提供者。长驻宿主在启动时创建一个上报会话，关闭宿主时释放。上报走 REST，失败会降级且执行继续。默认回放包含节点状态和可读摘要，结构化输出可由宿主按字段启用。 [中文开发指南](https://github.com/project-openan/workflow-engine-sdk-python/blob/main/docs/DEVELOPER_GUIDE_zh.md#11-执行上报与回放)

## 路由规则

- 空条件边：无需调用 `on_route`，默认放行。
- 非空条件边：每条边独立调用一次 `on_route(RouteRequest)`。
- 一个节点可激活 0 到 N 条后继边；全部拒绝表示该分支正常结束。
- 同一节点的全部条件判断完成后才调度后继节点；任一判断异常时不调度任何后继节点。

## 上游结果

引擎不再把前置结果拼成 `Runtime Context` Markdown。回调通过 `request.workflow_input` 获取：

- `runtime_intent`：本次执行的运行时意图；
- `upstream_results`：按步骤分组的上游任务结果；
- 每个任务结果包含有序 `outputs`、来源 Agent/skill、逻辑任务 ID、状态和安全错误信息。

工作流的 `context_from` 控制聚合范围：省略时使用直接前驱，`["*"]` 使用全部祖先，空列表表示不传上游结果，指定名称时仅传对应祖先步骤。

## 独立协议操作

Authorization-T 和 Notification-T 不属于工作流因果链。工作流任务、一次性授权和长订阅应分别持有 `A2ATransport`；协议处理能力可以共用，但 HTTP 通道和生命周期不能共用：

```python
auth_transport = A2ATransport(agent_cards)
notification_transport = A2ATransport(agent_cards)
try:
    authorization = await ExtensionSender(auth_transport).send_authorization(
        agent_name, authorization_content,
    )
finally:
    await auth_transport.close()  # 授权操作结束即释放，不影响订阅

subscription = ExtensionSender(notification_transport).open_notification(
    agent_name, notification_content, on_notification,
)
try:
    ack = await subscription.acknowledgement  # 仅表示订阅已接受，流继续保持
    # 单条通知结果不结束订阅；保持监听，直到明确取消、停机或流异常结束。
    await subscription.completion
finally:
    subscription.close()
    await notification_transport.close()
```

授权或订阅失败不会自动阻断后续工作流。`send_authorization` 会等待授权任务到达终态，集成方通过 `is_success` 判断结果；订阅拒绝会让 `acknowledgement` 抛错，普通消息和 artifact 不算 ACK。订阅确认与长连接结束是两个不同 Future；业务任务终态不会自动关闭独立订阅，持续到达的 SSE 心跳可保持长连接存活。显式关闭、远端 EOF、空闲超时或传输异常会结束流。`heartbeat` 和 `is_healthy(maximum_idle_seconds)` 可用于本地存活性判断。

## 远端任务管理

```python
await client.get_task(agent_name, task_id)
page = await client.list_tasks(agent_name, list_tasks_request)
await client.cancel_task(agent_name, task_id)
await client.subscribe_to_task(agent_name, task_id, on_event)
```

这些是标准 A2A 任务接口；取消任务不等同于 Negotiation-T Abort。

同一个 `WorkflowEngineClient` 同一时刻只能绑定一个工作流执行；并发执行应创建独立 client。协商在本地停止、超时、取消或协议校验失败时，引擎会对已知远端任务做有界的尽力取消，取消失败只记录日志，不覆盖原始错误。

## 认证与 TLS

`A2ATransport` 支持 AgentCard 凭据、自定义 `AuthProvider`、自定义 CA、mTLS 客户端证书、协议偏好和发送超时。HTTP 支持 CRL 校验，gRPC 会拒绝无法执行的 CRL 配置。默认验证服务端证书，指定的证书文件缺失或无效时失败。

仅受控开发环境可显式配置 `ssl_verify=False`。调用方传入的 `httpx.AsyncClient` 仍由调用方关闭；执行引擎只关闭自己创建的客户端资源。

管理面 HTTP 认证独立于 AgentCard 凭据。`load_psop` / `search_psop` 可共享一个
`OrchestrationAccountAuth`：首次请求登录 `/api/v1/auth/token`，缓存 Token，过期时续取，
被 401 拒绝后只重登重试一次。账号只用于指定中心的公开编排 API，不跟随重定向。

```python
import os
from workflow_engine import OrchestrationAccountAuth, load_psop, search_psop

center = "https://center.example:5001"
auth = OrchestrationAccountAuth(
    center, os.environ["HOST_ORCHESTRATION_USERNAME"],
    os.environ["HOST_ORCHESTRATION_PASSWORD"],
)
options = dict(auth_provider=auth, ssl_verify=True, ca_certs_path="/run/secrets/center-ca.pem")
# 服务端要求 mTLS 时，额外传 client_cert_path / client_key_path；
# client_key_password 支持加密私钥。登录和业务请求使用同一套 TLS 身份。
matches = await search_psop(center, "诊断专线投诉", **options)
workflow = await load_psop(center, matches[0].workflow_id, **options)
```

静态 Bearer 场景继续传 `access_token`，与 `auth_provider` 二选一；注册中心使用它自己的
Token 和 TLS 身份，不能复用中心账号或 Agent 登录凭据。

`RegistryClient(..., auth_provider=BearerAuth(token_supplier))` 可在每次请求时读取最新
Bearer Token；OAuth2 的申请、刷新由业务已有认证库完成，也可直接实现异步的
`HttpHeaderProvider.headers(url, client)` 为管理请求和执行上报注入认证头。提供者可选实现
`invalidate(url, rejected_headers) -> bool`，返回 `True` 时，PSOP 读取、搜索或上报批次可在 401 后重试一次。注册中心操作不自动重放。认证头不允许重复名称、换行或覆盖 Host 等传输头。
中心地址支持部署路径前缀，账号令牌仍限定在该前缀下的公开编排 API。

历史版本见 [PyPI](https://pypi.org/project/workflow-exec-engine/#history)，更新记录见 [Changelog](https://github.com/project-openan/workflow-engine-sdk-python/blob/main/CHANGELOG.md)。

## 文档与验证

- [文档索引](https://github.com/project-openan/workflow-engine-sdk-python/tree/main/docs) 提供中英文的设计、开发和接入说明。
- [examples](https://github.com/project-openan/workflow-engine-sdk-python/tree/main/examples) 提供 SDK 接入代码和运行条件。
- [samples](https://github.com/project-openan/workflow-engine-sdk-python/tree/main/samples) 包含 SPN 跨城场景、模拟编排中心、测试数据及场景用例。
- [贡献指南](https://github.com/project-openan/workflow-engine-sdk-python/blob/main/CONTRIBUTING.md) 和 [安全披露](https://github.com/project-openan/workflow-engine-sdk-python/blob/main/SECURITY.md) 提供协作入口。

```bash
python -m pip install -e ".[dev,samples]"
python -m pytest tests samples -q
python -m build
python scripts/check_distribution.py dist
```
