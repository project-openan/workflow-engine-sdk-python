# A2A-T Workflow Engine SDK for Python

[简体中文](../README.md)

An embedded workflow execution SDK for host agents. The engine owns workflow DAG execution, A2A envelopes, task/context correlation, remote-task waiting, the Negotiation-T interaction loop, and lifecycle management. The host owns business-input interpretation, A2A-T content generation and semantic validation, routing, and negotiation decisions.

The Python and Java engines follow the same business contract. This package requires Python 3.12+, `a2a-sdk[grpc]>=1.1.2,<2`, and `a2a-t-sdk>=1.2.0,<2`.

## Installation

```bash
python -m pip install workflow-exec-engine
```

This commit prepares the `1.0.0` 26-winter release; the release workflow publishes it to PyPI when the `v1.0.0` tag is pushed (PyPI currently serves `0.1.2`). Changes after the release are tracked in the [Unreleased changelog section](../CHANGELOG.md#unreleased).

The engine uses the current A2A-T core metadata types for protocol coordination. It does not call an LLM or generate or validate Task-T, Negotiation-T, Authorization-T, or Notification-T business content; the host still invokes `a2a-t-sdk` for those content operations.

## Minimal integration

The callback example uses the workflow, agent cards, and business helpers supplied by the host. [Integration examples and prerequisites](../examples/README.md)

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
        return TaskResult.succeeded(aggregate(request.workflow_input.upstream_results))

    async def on_route(self, request):
        return RouteDecision.allow() if matches(request.condition) else RouteDecision.deny()

    async def on_negotiation(self, request):
        # Host code builds the terminal negotiation reply with a2a-t-sdk.
        generated = generate_terminal_negotiation_reply_with_a2at(request)
        return NegotiationReply.send(
            A2atMessages.from_generated(generated, [Part(text="supplemented content")])
        )


a2at = A2ATClient(env_path=a2at_env_path)
async with A2ATransport(agent_cards=agent_cards) as transport:
    client = WorkflowEngineClient(transport)
    result = await WorkflowExecutor(workflow, BusinessCallbacks(), client).run()
```

`on_task` does not receive a transport client and does not send the message. The host prepares final content; the engine keeps the A2A envelope, context ID, remote task ID, headers, waiting, and subsequent negotiation in one interaction.

## Load, execute, and report a PSOP

Use the same center credential for PSOP retrieval and execution reporting. The host selects `psop_id` for the request, and the center returns the revision and reporting identity needed by the reporter. Each iteration of `execute_psop()` starts one run. The center uses `execution_id` to store and replay each run's steps, tasks, and results.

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

Pass `OrchestrationAccountAuth`, `BearerAuth`, or a `HttpHeaderProvider` as `auth`. In a long-lived host, reuse one reporting session and close it at shutdown. Reporting uses REST and failures leave execution running. By default, replay can include node status and readable summaries. The host can opt in to named structured output fields. [Execution reporting and replay](DEVELOPER_GUIDE.md#11-execution-reporting-and-replay)

## Routing contract

- A blank condition is unconditional, bypasses `on_route`, and is allowed.
- Every nonblank edge gets one independent `on_route(RouteRequest)` call.
- A node may activate zero through N successors; all denied means a normal branch end.
- All decisions for the source node finish before successors are scheduled. If one decision fails, no successor of that source is scheduled.

## Upstream results

The engine no longer renders predecessor output into a `Runtime Context` Markdown string. Callbacks receive `request.workflow_input` with the runtime intent and ordered, step-scoped upstream task results. Each task result carries outputs, source agent/skill, logical task ID, status, and safe failure information.

`context_from` selects the history window: omission selects direct predecessors, `["*"]` selects every ancestor, an empty list selects none, and named entries select only those ancestor steps.

## Independent protocol operations

Run Authorization-T and Notification-T on separate `A2ATransport` instances, apart from workflow traffic.

```python
auth_transport = A2ATransport(agent_cards)
try:
    authorization = await ExtensionSender(auth_transport).send_authorization(
        agent_name, authorization_content,
    )
finally:
    await auth_transport.close()

notification_transport = A2ATransport(agent_cards)
subscription = ExtensionSender(notification_transport).open_notification(
    agent_name, notification_content, on_notification,
)
try:
    await subscription.acknowledgement
    await subscription.completion
finally:
    subscription.close()
    await notification_transport.close()
```

The host decides how authorization or subscription failures affect its workflow. `send_authorization`
waits for a final task state, which the caller checks through `is_success`. A rejected subscription
raises through `acknowledgement`. The subscription stays active after individual notification results
and ends on explicit close, EOF, idle timeout, or a transport error. `acknowledgement` and `completion`
are separate futures; `completion` ends only when the stream ends. Use `heartbeat` and
`is_healthy(maximum_idle_seconds)` for local liveness checks. A new subscription becomes healthy only
after some transport activity, including SSE heartbeats.

## Remote task management

```python
await client.get_task(agent_name, task_id)
page = await client.list_tasks(agent_name, list_tasks_request)
await client.cancel_task(agent_name, task_id)
await client.subscribe_to_task(agent_name, task_id, on_event)
```

These are standard A2A task operations. Task cancellation is not a Negotiation-T Abort.

A `WorkflowEngineClient` can be bound to only one active workflow execution at a time; concurrent executions require separate clients. When negotiation ends locally because of stop, timeout, cancellation, or protocol validation failure, the engine makes a bounded best-effort cancellation of a known remote task without replacing the original error.

## Authentication and TLS

`A2ATransport` supports AgentCard credentials, a host `AuthProvider`, custom CA trust, mTLS client identity, protocol preference, and send timeout. HTTP transports also support CRL checks. The default gRPC transport rejects CRL settings it cannot enforce. Server certificates are verified by default, and missing or invalid configured certificate files fail closed.

Only controlled development environments should use `ssl_verify=False`. A caller-supplied `httpx.AsyncClient` remains caller-owned; the engine closes only resources it creates.

Management HTTP and execution reporting accept `HttpHeaderProvider`. Share `OrchestrationAccountAuth`
between `load_psop` and `search_psop` to acquire a first-party account token lazily,
cache it until expiry and renew once after a 401. Credentials are scoped to that center's
public orchestration API, including any deployment prefix, and to `/api/v1/execution-events`.
Redirects are rejected. Pass the TLS options `ssl_verify`, `ca_certs_path`, `client_cert_path`,
`client_key_path`, `client_key_password`, and `crl_path` to `load_psop`/`search_psop` (and
`RegistryClient`); `OrchestrationAccountAuth` logs in through the same `httpx.AsyncClient`
those calls create, so login and resource requests share that TLS/mTLS policy.

```python
import os
from workflow_engine import OrchestrationAccountAuth, load_psop, search_psop

center = os.environ["ORCH_URL"]
auth = OrchestrationAccountAuth(
    center, os.environ["ORCH_USERNAME"], os.environ["ORCH_PASSWORD"],
)
tls_options = {"ssl_verify": True, "ca_certs_path": "/run/secrets/center-ca.pem"}
matches = await search_psop(center, "diagnose leased line complaint", top_n=5, auth_provider=auth, **tls_options)
workflow = await load_psop(center, matches[0].workflow_id, auth_provider=auth, **tls_options)
```

For registry authentication use `RegistryClient(url, auth_provider=BearerAuth(token_supplier))`
or implement async `headers(url, client)` with your existing OAuth2 library. OAuth2
grants and refresh tokens remain application-owned. The optional
`invalidate(url, rejected_headers) -> bool` hook can return `True` to permit a
single retry of a rejected PSOP read/search or reporting batch after 401. Registry operations are never replayed automatically.
Static `access_token` and `auth_provider` are mutually exclusive. Custom headers are
validated for duplicate names, invalid characters and reserved transport headers.
Registry tokens and TLS identity are independent of the center account and of AgentCard credentials.

## Documentation and verification

- [Documentation index](README.md)
- [Design](DESIGN.md)
- [Developer guide](DEVELOPER_GUIDE.md)
- [examples](../examples/) contains runnable SDK integration examples.
- [samples](../samples/) contains the cross-city SPN scenario, a stub center, fixtures, and scenario tests.
- [Contributing](../CONTRIBUTING.md) and [security reporting](../SECURITY.md).

See [PyPI](https://pypi.org/project/workflow-exec-engine/#history) for published versions and the [Unreleased section](../CHANGELOG.md#unreleased) for changes on the main branch after `1.0.0`.

```bash
python -m pip install -e ".[dev,samples]"
python -m pytest tests samples -q
python -m build
python scripts/check_distribution.py dist
```
