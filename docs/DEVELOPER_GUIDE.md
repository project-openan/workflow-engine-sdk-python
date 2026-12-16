# Developer Guide

[简体中文](DEVELOPER_GUIDE_zh.md) · [Documentation index](README.md)

## 1. Required versions

- Python 3.12 or newer
- `a2a-sdk[grpc]>=1.1.2,<2`
- `a2a-t-sdk>=1.2.0,<2` (the engine uses its core metadata contract; host callbacks use its content APIs; removed state-machine APIs are unsupported)

```bash
python -m pip install -e ".[dev,samples]"
python -m pytest tests samples -q
```

Run `python -m pytest tests -q` for the SDK suite alone. The `samples/` directory
contains the SPN scenario tests and their fixtures. CI and release run both suites
and verify the built distribution in a separate virtual environment.
For release builds, run `python -m build` and `python scripts/check_distribution.py dist`
from the repository root after installing the development extra.

Construct the host's `A2ATClient` with an existing `.env` path. Text-generation and semantic-validation calls need a configured LLM; deterministic negotiation `from_data` generation does not make an LLM call.

## 2. Workflow model

```python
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

`Task.input` may contain natural-language text or JSON-compatible structured data:

```python
Task(agent="domain-a", input=BusinessInput.from_text("diagnose circuit"))
Task(agent="domain-b", input=BusinessInput.from_data({"circuit_id": "C-1"}))
```

When omitted, the task description becomes the text input.

## 3. Implement callbacks

### `on_task(request) -> MessageContent`

The callback receives business data only. Common fields:

| Field | Meaning |
|---|---|
| `execution_id` | local workflow execution identity |
| `task_id` | stable local logical subtask identity |
| `input` | current task text or structured data |
| `agent_name`, `skill` | target business capability |
| `instruction` | current task description only |
| `step_name`, `language` | workflow provenance |
| `workflow_input` | selected upstream history window |

The callback may call the A2A-T SDK and an LLM, then return final A2A parts, metadata, and activated extension URIs:

```python
from a2a_t.client import A2ATClient
from a2a_t.core.standard_templates import PRIVATE_LINE_COMPLAINT_URI

a2at_client = A2ATClient(env_path=a2at_env_path)

class Callbacks(ControlPoint):
    async def on_task(self, request):
        generated = await asyncio.to_thread(
            a2at_client.generate_task_prompt_from_text,
            request.input.text,
            PRIVATE_LINE_COMPLAINT_URI,
        )
        return A2atMessages.from_generated(
            generated,
            [Part(text=request.instruction)],
        )
```

Do not call `WorkflowEngineClient.send_message()` inside this callback. The executor sends the returned content and preserves protocol identity across waiting and negotiation.

### `on_self_task(request) -> TaskResult`

Return zero or more outputs. Outputs may be text or structured JSON values and may contain nested arrays.

```python
async def on_self_task(self, request):
    summaries = [summarize(step) for step in request.workflow_input.upstream_results]
    return TaskResult.succeeded(summaries)
```

Use `TaskResult.failed(code, message)` or raise `BusinessFailure` for a safe business failure.

### `on_route(request) -> RouteDecision`

The engine calls once per nonblank edge. `request.current_results` contains results produced by the source step, while `request.workflow_input` contains the selected upstream window.

```python
async def on_route(self, request):
    if evaluate(request.condition, request.current_results):
        return RouteDecision.allow("condition matched")
    return RouteDecision.deny("condition did not match")
```

Unconditional edges never invoke this callback. Multiple conditional edges may be allowed.

### `on_negotiation(request) -> NegotiationReply`

Use the host's A2A-T SDK to process `request.received` and generate a final reply for the same negotiation. `request.previous_exchanges` is ordered history; `remaining_wait_seconds` is the remaining engine budget.
The snippet assumes `Part` from `a2a.types`, `A2ATExtension`/`A2atMessages`/`NegotiationReply` from
`workflow_engine`, and the host's configured `a2at_client` are already in scope.

```python
async def on_negotiation(self, request):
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

    context = A2atMessages.negotiation_context(request.received)
    metadata = request.received.message.metadata
    remote_prompt = metadata[A2ATExtension.NEGOTIATION_T.uri]
    validated = a2at_client.validate_propose_prompt_and_data_filling(
        remote_prompt,
        context,
        {
            "type": "object",
            "properties": {
                "items": {
                    "type": "array",
                    "items": {"type": "string"},
                    "minItems": 1,
                    "description": "Business fields requested by the delegated agent",
                },
                "relationship": {
                    "type": "string",
                    "nullable": True,
                    "description": "Logical relationship between requested fields",
                },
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
    content = A2atMessages.from_generated(
        generated,
        [Part(text="business-supplied clarification")],
    )
    return NegotiationReply.send(content)
```

The host validates and interprets the proposal before deciding. Generate Reject or Abort with the corresponding current content API. Accept, Reject, and Abort reuse the received `id`, `round`, and `maxRounds`; the SDK stamps only the terminal `performative`. Do not call the removed `start_negotiation`, `receive_negotiation`, or `continue_negotiation` methods, and do not send the legacy `negotiationId/status/extra` shape.

To stop locally without claiming that a protocol Abort was sent:

```python
return NegotiationReply.stop("negotiation.rejected", "Host rejected the proposal")
```

If the remote task already exists, a local stop, timeout, cancellation, or invalid negotiation response triggers a bounded best-effort A2A task cancellation. This cleanup does not manufacture an A2A-T Reject or Abort and never replaces the original workflow failure.

## 4. Execute

Low-level execution keeps transport ownership explicit:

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

The high-level runner yields events and owns only resources that it creates:

```python
async for event in execute_psop(
    workflow,
    agent_cards,
    Callbacks(),
    credentials_config="agent_credentials.json",
    on_finish=persist,
):
    publish(event)
```

If `engine_client` is supplied, the caller must close its transport.

One `WorkflowEngineClient` may be bound to only one active `WorkflowExecutor` at a time. Create separate clients for concurrent workflow executions; transports may be shared only through an adapter that explicitly supports that ownership model.

`WorkflowExecutionClient` describes the dispatch, timeout, and binding methods accepted by `WorkflowExecutor` and `execute_psop`. The host owns any client it passes in. A custom client can implement `map_task_failure(error: BaseException) -> TaskResult | None` to include safe protocol error codes and details in execution history. Return a failed `TaskResult` for recognized errors and `None` to use the executor's default mapping. Clients with no protocol-specific mapping can omit the method.

For standalone error mapping, import `map_task_failure` from `workflow_engine.client` and
`failure_to_task_result` from `workflow_engine.core.failure_mapping`. Pass `map_protocol_failure=map_task_failure` to
`failure_to_task_result()` to keep A2A codes and fall back to the core mapping for other errors.

## 5. Event contract

Runner lifecycle: `start`, `complete`, `error`, `close`.

Executor: `step_start`, `step_complete`, `task_request`, `task_response`, `task_status_changed`, `route_decision`, `workflow_complete`.

Remote interaction: `agent_request`, `agent_response`, `agent_status_update`, `agent_artifact_update`, `agent_message_event`, `negotiation_request`, `negotiation_resolved`, `negotiation_failed`.

Every executor event contains `execution_id`. A `route_decision` event contains source `step`, target `next`, original `condition`, `conditional`, `allowed`, and `reason`.

## 6. Authorization-T and Notification-T

Generate and validate content in host code. `A2atMessages.from_generated` keeps the SDK metadata and activates the generated extension, so the target AgentCard must declare that same URI.

```python
from a2a_t.core.standard_templates import (
    AUTHORIZATION_POLICY_MANAGEMENT_URI,
    SUBSCRIBE_INCIDENT_URI,
)

auth_transport = A2ATransport(agent_cards, auth_provider=provider)
notification_transport = A2ATransport(agent_cards, auth_provider=provider)
auth_sender = ExtensionSender(auth_transport)
notification_sender = ExtensionSender(notification_transport)

generated_auth = a2at_client.generate_auth_prompt_from_text(
    authorization_text,
    AUTHORIZATION_POLICY_MANAGEMENT_URI,
)
auth_content = A2atMessages.from_generated(generated_auth, [Part(text="authorize policy")])
try:
    auth_result = await auth_sender.send_authorization("domain-a", auth_content)
    if not auth_result.is_success:
        record_independent_failure(auth_result.failure_code, auth_result.failure_message)
finally:
    await auth_transport.close()  # The one-shot channel is no longer needed.
```

Notification uses a long-lived handle:

```python
def on_notification(subscription, received):
    process(received)
    # A single result does not end the subscription; later notifications may follow.

generated_notification = a2at_client.generate_notification_prompt_from_text(
    subscription_text,
    SUBSCRIBE_INCIDENT_URI,
)
notification_content = A2atMessages.from_generated(
    generated_notification,
    [Part(text="subscribe to business event")],
)
subscription = notification_sender.open_notification(
    "domain-a", notification_content, on_notification,
)
try:
    await subscription.acknowledgement  # A state-bearing ACK; stream remains open.
    await subscription.completion  # Ends on explicit close, EOF, idle timeout or error.
finally:
    subscription.close()
    await notification_transport.close()
```

Use three transport instances for workflow tasks, Authorization-T, and Notification-T. Authorization-T is one-shot; release its transport after the result. Notification-T keeps its own transport until the subscription ends. A message or artifact without task state is not an ACK, and a failure state rejects the subscription. Host orchestration may log an independent-operation failure, but it must not make workflow execution depend on that result unless explicit business policy says so.

## 7. Existing task operations

```python
from a2a.types.a2a_pb2 import ListTasksRequest

task = await client.get_task(agent, task_id)
tasks = await client.list_tasks(agent, ListTasksRequest(page_size=20))
cancelled = await client.cancel_task(agent, task_id)
latest = await client.subscribe_to_task(agent, task_id, on_task_event)
```

Demo or test cleanup may list and cancel unfinished tasks before a run. This is application behavior; the executor does not cancel unrelated remote tasks automatically.

## 8. Authentication

Credential configuration is keyed by AgentCard name and security-scheme name. A login response token defaults to the `accessSession` body field and may use a configured nested `token_field`. Passwords may use the engine's encrypted `enc:` form.

Repeated credentials may be defined once under `profiles` and bound under `agents`; an agent may supply nested `overrides`. Unknown profiles, malformed configuration, missing explicitly configured files, and encrypted values without a valid key fail during transport construction.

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

Alternatively, supply an `AuthProvider`:

```python
class Provider(AuthProvider):
    def apply_auth(self, agent_name, agent_card, headers):
        token = token_service.get_or_refresh(agent_name)
        headers["Authorization"] = f"Bearer {token}"
```

The provider owns token acquisition. The engine does not read provider-specific usernames, passwords, or login addresses. If configured credentials and the provider produce different values for the same header, the request fails.

## 9. TLS and diagnostics

Default TLS verifies the server with system trust. HTTP accepts `ca_certs_path`, `client_cert_path`, `client_key_path`, `client_key_password`, and `crl_path`. The built-in gRPC transport accepts the CA and mTLS options. A configured CRL rejects the gRPC connection. Use HTTP when CRL enforcement is required. An explicitly preferred protocol must be present on the AgentCard.

Standard SDK installation installs `a2a-sdk[grpc]` and its `grpcio` dependency. HTTP-only clients can import and run the SDK without `grpcio`. Resolve dependencies when upgrading a deployment that uses gRPC.

For encrypted agent credentials, pass `credential_encryption_key=<64-hex-character key>` to `A2ATransport` so each host instance can receive its key from a secret manager. `A2AT_CRED_KEY` remains a fallback when no key is injected. Neither key is logged.

Set `WORKFLOW_ENGINE_PROTOCOL_LOGGING=true` to log pretty-printed final A2A request/response objects. Credential-shaped values in bodies are always redacted. Sensitive headers stay redacted unless the separate sensitive-header flag is explicitly enabled. Protocol logs are diagnostic representations; transport internals may still prevent observation of exact wire bytes.

Remote A2A failures use `a2a.<reason>` or `a2a.http.<status>` when no reason is present. `error_details` follows the Java SDK's `httpStatus`, `code`, `status`, `reason`, `domain`, `details`, and `retryAfter` names. A response stream with no protocol event fails as `a2a.empty_stream`.

`RegistryClient` and `load_psop` accept `connect_timeout_seconds` and `read_timeout_seconds` (both default to 30
seconds). `search_psop` defaults to a 30-second connect timeout and a 120-second read timeout because the center
ranks its catalog with a language model. All timeout values must be positive.

## 10. Workflow retrieval and center authentication

Center authentication is independent from dispatched-agent `AuthProvider` credentials.
The orchestration public API uses the same account as web login: complete the first password
change in the UI, then `POST /api/v1/auth/token` and send the returned Bearer in headers.
Do not reuse registry credentials for the orchestration center, or put tokens in query strings.

```python
import os
import httpx
from workflow_engine.client.ssl_context import create_ssl_context
from workflow_engine.registry.registry_client import RegistryClient, load_psop, search_psop

# The same TLS material/policy must be used for login and resource requests.
tls_options = {"ssl_verify": True, "ca_certs_path": os.environ["CENTER_CA_FILE"]}
verify = create_ssl_context(
    verify_server=tls_options["ssl_verify"], ca_certs_path=tls_options["ca_certs_path"]
)
base_url = os.environ["ORCH_URL"].rstrip("/")
intent = "Find a workflow matching the host request"
async with httpx.AsyncClient(verify=verify, timeout=30, follow_redirects=False) as client:
    response = await client.post(
        base_url + "/api/v1/auth/token",
        json={"username": os.environ["ORCH_USERNAME"], "password": os.environ["ORCH_PASSWORD"]},
    )
    response.raise_for_status()
    session = response.json()
    token = session["access_token"]
    expires_in = session["expires_in"]  # host-owned cache deadline; never log session/token

matches = await search_psop(base_url, intent, top_n=5, access_token=token, **tls_options)
if matches:
    workflow = await load_psop(
        base_url, matches[0].workflow_id, access_token=token, **tls_options
    )

registry = RegistryClient(
    os.environ["REGISTRY_URL"], access_token=os.environ["REGISTRY_API_TOKEN"], **tls_options
)
agent_cards = await registry.fetch_raw_agent_cards()
```

Pass the raw catalogue to `execute_psop` so it selects referenced cards before validating them.
When constructing a transport yourself, use `Workflow.referenced_agent_names()` to scope the catalogue.

The example above is the host-managed path: one session, with the host acquiring and caching the
token itself. The SDK also ships `OrchestrationAccountAuth` (available since 0.1.1), which owns that
lifecycle instead: lazy first login to `/api/v1/auth/token` with the caller's TLS identity, a
cached expiry on a monotonic deadline shorter than `expires_in`, a single renewal after a 401,
and origin/API scoping so credentials never leave that center's public orchestration API.

```python
from workflow_engine import OrchestrationAccountAuth, load_psop, search_psop

auth = OrchestrationAccountAuth(center_url, username, password)
matches = await search_psop(center_url, intent, top_n=5, auth_provider=auth, **tls_options)
```

Both paths follow the same rules: never loop on 401, never refresh on 403/503, and never blindly
replay write or execution requests. A host that already owns an OAuth2 library can instead
implement the asynchronous `HttpHeaderProvider.headers(url, client)` interface for registry, PSOP,
and execution reporting. Providers may also implement `invalidate(url, rejected_headers)` to
allow one retry after a 401 where supported. The `HttpAuthProvider` base provides a default hook
that declines retries. Center accounts and registry tokens stay independent, and registry operations
are never replayed automatically.

Select a PSOP for each request. Use `search_psop` for intent-based discovery and `load_psop` to read
the chosen definition. `Workflow.declared_host()` reads `workflow_host` or the single host inferred
from legacy `SelfLoop` tasks and rejects conflicting host declarations. Follow the runnable
[SPN demo](../examples/README.md) for a ranked search and host-selection example.

Use [PyPI release history](https://pypi.org/project/workflow-exec-engine/#history) to select a release
supported by the consuming center. The [Unreleased changelog](../CHANGELOG.md#unreleased) tracks main
branch changes for the next release.

`ssl_verify=False` is available for controlled development endpoints with untrusted certificates. It is scoped to the clients created for that `A2ATransport`: HTTP certificate checks are disabled for the created HTTP client, and gRPC uses an insecure channel for a non-TLS target (an explicit `https://` or `grpcs://` gRPC target is rejected). It does not change process-wide TLS defaults.

## 11. Execution reporting and replay

For a center-authorized host, create one `CenterExecutionReporting(center_url, auth)` session. Pass
the `ExecutionReporter | None` returned by `reporting.for_psop(workflow)` to `execute_psop` as `reporter`.
The normal host path needs only the center URL and its credential. The loaded PSOP supplies its
published `revision` and `reporting_source`. The runner assigns a fresh `execution_id` to each
invocation, and the SDK sends ordered CloudEvents in REST batches to `POST /api/v1/execution-events`.
Look up the same ID in the center's execution records. The runner's event iterator and independent
Notification-T SSE subscriptions have separate lifecycles from reporting.

```python
from workflow_engine import CenterExecutionReporting
from workflow_engine.observation import ContentCapture

reporting = CenterExecutionReporting(
    center_url, auth, capture=ContentCapture(2000, ("diagnosis",)),
)
```

- The default center session captures node status and readable summaries. `ContentCapture(0, ())` reports
  status only. Beware that `ContentCapture()` (the constructor default) keeps no text but allows every
  non-sensitive structured output key, so name approved keys explicitly or pass an empty tuple when disclosure
  must be limited.
- The first authorized PSOP binds the session to its reporting identity. If a later PSOP supplies
  a different identity, `for_psop` returns `None` and existing runs continue reporting.
- The spool defaults to `~/.openan/execution-events`. `OPENAN_EXECUTION_SPOOL` changes the root.
  Host processes sharing a reporting identity use distinct, stable `OPENAN_EXECUTION_INSTANCE` values
  or separate spool directories.
- The runner delivers execution outcomes even if reporting is unavailable. To confirm delivery, wait
  for `reporter.await_delivery(execution_id, timeout)` in a worker thread. On host shutdown call
  `await asyncio.to_thread(reporting.close)` so credential callbacks can finish on the event loop.
  Before reusing or cleaning the same spool, use `await asyncio.to_thread(reporting.wait_closed, timeout)`
  and check that it returns `True`. The spool stays exclusive until both workers exit. When using
  `ExecutionReporter` directly, `close(timeout)` returns whether the outbox drained within the
  shared budget. The optional `persist_timeout`, `delivery_timeout`, and `shutdown_timeout`
  give each stage its own budget. `wait_persisted(timeout)` confirms the writer has finished
  processing its queue. A restart with the same endpoint, source, and spool root retries pending
  events committed to disk, even if the previous reporter never received their acknowledgement.

`ExecutionReporter` is available for hosts with a separately issued reporting token and source.
The [design notes](DESIGN.md#10-execution-reporting) explain per-run correlation and recovery.
