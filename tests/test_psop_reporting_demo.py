# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# SPDX-License-Identifier: Apache-2.0

"""The PSOP reporting demo: settings, PSOP selection, local agents, and one whole run.

``examples/psop_reporting_demo.py`` is the Python counterpart of the Java ``SpringSpnDemo``. What
it demonstrates is also what a host integrating the SDK has to get right, so these tests cover
each part as a behaviour: where settings come from, which retrieved PSOP a host may execute, the
card and Task-T contract between caller, host and workers, and — end to end against the scenario
stub center — that one complaint is diagnosed, merged, reported and acknowledged before the demo
exits 0.
"""

from __future__ import annotations

import asyncio
import json
import socket
from contextlib import ExitStack
from pathlib import Path

import pytest
from a2a.types import Part, Role, TaskState
from a2a.types.a2a_pb2 import SendMessageRequest
from a2a_t.core.metadata import TASK_T_EXTENSION_URI, TEMPLATE_URI_METADATA_KEY

from examples.psop_reporting_demo import (
    AGENTS,
    DEFAULT_SERVED_HOST,
    DemoControlPoint,
    DemoHostAgent,
    DiagnosisAgent,
    _cancel_task,
    agent_card,
    choose_workflow,
    execution_summary,
    find_env_file,
    load_settings,
    main,
    reporting_auth,
    required,
    serve_agent,
    submit_complaint,
)
from examples.psop_task_t import TASK_CONTEXT, TASK_OBJECT
from samples.stub_center import StubCenter
from workflow_engine import (
    BearerAuth,
    BusinessInput,
    OrchestrationAccountAuth,
    SendMessageResult,
    TaskExecutionResult,
    TaskRequest,
    TaskResult,
    TaskStatus,
    UpstreamStepResult,
    WorkflowInput,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
DATA = REPO_ROOT / "samples" / "data"
INTENT = "跨地市SPN专线故障诊断"
WORKBENCH_PSOP = "psop_spn_workbench_cross_city_diagnosis"
HOST_PSOP = "psop_spn_cross_city_diagnosis"
GENERIC_PSOP = "generated-workflow-0001"


def _fixture(name: str) -> dict:
    return json.loads((DATA / f"{name}.json").read_text(encoding="utf-8"))


def _generic_workflow() -> dict:
    """A workflow that declares no host, which ranking can put ahead of the host's own PSOP."""
    return {
        "id": GENERIC_PSOP,
        "name": "Generated Workflow",
        "description": "A generic workflow generated for the same intent",
        "user_intent": "跨城诊断",
        "steps": [{
            "name": "step1",
            "step_type": "AllSuccess",
            "next": [{"step": "end", "condition": ""}],
            "subtasks": [{"agent": "Some Other Host", "skill": "diagnose", "description": "诊断"}],
        }],
    }


def _catalog() -> dict[str, dict]:
    return {
        WORKBENCH_PSOP: _fixture(WORKBENCH_PSOP),
        HOST_PSOP: _fixture(HOST_PSOP),
        GENERIC_PSOP: _generic_workflow(),
    }


@pytest.fixture(autouse=True)
def isolated_default_spool(tmp_path, monkeypatch):
    """No run in this module reports into the user's own spool directory."""
    monkeypatch.setenv("OPENAN_EXECUTION_SPOOL", str(tmp_path / "execution-events"))


@pytest.fixture
def center():
    """A stub center ranked the way a model could rank it: generic first, workbench last."""
    server = StubCenter(_catalog(), [GENERIC_PSOP, HOST_PSOP, WORKBENCH_PSOP])
    server.start()
    try:
        yield server
    finally:
        server.stop()


@pytest.fixture
def free_ports():
    """Two loopback ports that are free right now, for the demo's two worker agents."""
    sockets = [socket.socket() for _ in range(2)]
    try:
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def _account_auth(center):
    return OrchestrationAccountAuth(center.base_url, center.username, center.password)


# ── settings ────────────────────────────────────────────────────────────────


def test_settings_come_from_dot_env_and_the_environment_wins(tmp_path, monkeypatch):
    """./.env fills in what the process environment does not set, and never overrides it."""
    (tmp_path / ".env").write_text(
        "\n".join([
            "# a comment is not a setting",
            "ORCH_URL=http://127.0.0.1:5001",
            "ORCH_USERNAME=from-dot-env",
            "DEMO_INTENT=跨地市SPN专线故障诊断",
            "UNRELATED=kept-but-unused",
        ]),
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ORCH_USERNAME", "from-environment")
    monkeypatch.setenv("ORCH_PASSWORD", "secret")
    monkeypatch.delenv("ORCH_URL", raising=False)
    monkeypatch.setenv("UNRELATED_ENV", "not a demo setting")

    settings = load_settings()

    assert find_env_file() == tmp_path / ".env"
    assert settings["ORCH_URL"] == "http://127.0.0.1:5001"
    assert settings["DEMO_INTENT"] == "跨地市SPN专线故障诊断"
    # The environment wins over the file.
    assert settings["ORCH_USERNAME"] == "from-environment"
    assert settings["ORCH_PASSWORD"] == "secret"
    # A .env key is carried as written, but only ORCH_/DEMO_ environment variables are added.
    assert settings["UNRELATED"] == "kept-but-unused"
    assert "UNRELATED_ENV" not in settings


def test_dot_env_is_found_in_a_parent_directory(tmp_path, monkeypatch):
    """Starting the demo in a subdirectory still finds the .env of the project it belongs to."""
    (tmp_path / ".env").write_text("ORCH_URL=http://127.0.0.1:5001\n", encoding="utf-8")
    working = tmp_path / "sub" / "deeper"
    working.mkdir(parents=True)
    monkeypatch.chdir(working)

    assert find_env_file() == tmp_path / ".env"
    assert load_settings()["ORCH_URL"] == "http://127.0.0.1:5001"


def test_without_any_dot_env_only_the_environment_is_used(tmp_path, monkeypatch):
    """With no .env above the working directory, the demo runs on the environment alone."""
    monkeypatch.chdir(tmp_path)
    if find_env_file() is not None:  # a stray .env above the temporary directory
        pytest.skip("a .env exists above the temporary directory")
    monkeypatch.setenv("ORCH_URL", "http://127.0.0.1:5001")

    assert load_settings()["ORCH_URL"] == "http://127.0.0.1:5001"


def test_a_required_setting_that_is_missing_stops_the_demo_with_its_name():
    """The demo refuses to start half configured, and says which setting is missing."""
    with pytest.raises(SystemExit, match="missing ORCH_URL"):
        required({}, "ORCH_URL")

    with pytest.raises(SystemExit, match="missing ORCH_URL"):
        required({"ORCH_URL": "   "}, "ORCH_URL")

    assert required({"ORCH_URL": " http://127.0.0.1:5001 "}, "ORCH_URL") == "http://127.0.0.1:5001"


def test_reporting_uses_a_supplied_token_before_the_account_credentials():
    """A bearer token reports as issued; otherwise the configured account logs in at the center."""
    token_auth = reporting_auth(
        {"ORCH_API_TOKEN": " issued-token ", "ORCH_USERNAME": "u", "ORCH_PASSWORD": "p"},
        "http://127.0.0.1:5001",
    )
    assert isinstance(token_auth, BearerAuth)
    assert token_auth.token == "issued-token"

    account_auth = reporting_auth(
        {"ORCH_USERNAME": "u", "ORCH_PASSWORD": "p"}, "http://127.0.0.1:5001",
    )
    assert isinstance(account_auth, OrchestrationAccountAuth)

    with pytest.raises(SystemExit, match="missing ORCH_USERNAME"):
        reporting_auth({"ORCH_PASSWORD": "p"}, "http://127.0.0.1:5001")


# ── cards and Task-T content ────────────────────────────────────────────────


def test_worker_card_advertises_the_task_t_http_json_interface():
    """The card the engine is given names the interface it will call and the Task-T extension."""
    card = agent_card(AGENTS[0][0], AGENTS[0][1], 5021)

    assert card.name == AGENTS[0][0]
    interface = card.supported_interfaces[0]
    assert interface.url == "http://127.0.0.1:5021/a2a/json"
    assert interface.protocol_binding == "HTTP+JSON"
    assert card.capabilities.streaming is True
    assert [extension.uri for extension in card.capabilities.extensions] == [TASK_T_EXTENSION_URI]
    assert card.capabilities.extensions[0].required is True
    assert [skill.id for skill in card.skills] == [AGENTS[0][1]]


def _task_request(agent_name: str, *, execution_id: str = "execution-1") -> TaskRequest:
    return TaskRequest(
        execution_id=execution_id,
        task_id="task-1",
        input=BusinessInput.from_text("跨城诊断"),
        agent_name=agent_name,
        skill="diagnose",
        instruction="跨地市SPN专线故障诊断",
        step_name="diagnosis_city1",
    )


@pytest.mark.asyncio
async def test_control_point_builds_one_complaint_per_worker():
    """Each worker gets a Task-T complaint naming its own city and this run's business context."""
    content = await DemoControlPoint().on_task(_task_request("SPN Domain Agent City1"))

    assert content.extensions == frozenset({TASK_T_EXTENSION_URI})
    assert content.metadata[TEMPLATE_URI_METADATA_KEY]
    slots = {key: value.string_value for key, value in content.parts[0].data.struct_value.fields.items()}
    assert slots[TASK_OBJECT] == "专线业务名称：SPN-DEMO-City1"
    assert "OSS侧事件流水号：execution-1" in slots[TASK_CONTEXT]
    assert "投诉详情：跨地市SPN专线故障诊断" in slots[TASK_CONTEXT]


@pytest.mark.asyncio
async def test_control_point_merges_only_the_readable_answers_of_upstream_tasks():
    """The local merge task reports the diagnostic texts and nothing else upstream returned."""
    city1 = TaskExecutionResult(
        agent_name="SPN Domain Agent City1", skill="diagnose", task_id="t1",
        task_description="diagnose city1", status=TaskStatus.SUCCESS,
        outputs=("City1 链路正常", {"structured": "ignored"}),
    )
    city2 = TaskExecutionResult(
        agent_name="SPN Domain Agent City2", skill="diagnose", task_id="t2",
        task_description="diagnose city2", status=TaskStatus.SUCCESS,
        outputs=("City2 链路正常",),
    )
    request = TaskRequest(
        execution_id="execution-1",
        task_id="task-merge",
        input=BusinessInput.from_text("merge"),
        agent_name=DEFAULT_SERVED_HOST,
        skill="merge",
        instruction="merge",
        step_name="merge_analysis",
        workflow_input=WorkflowInput(
            runtime_intent=INTENT,
            upstream_results=(
                UpstreamStepResult("diagnosis_city1", (city1,)),
                UpstreamStepResult("diagnosis_city2", (city2,)),
            ),
        ),
    )

    result = await DemoControlPoint().on_self_task(request)

    assert result == TaskResult.succeeded(("City1 链路正常\nCity2 链路正常",))


@pytest.mark.asyncio
async def test_control_point_allows_every_unconditional_edge():
    """The demo workflow has no business conditions, so every edge is allowed with a reason."""
    decision = await DemoControlPoint().on_route(object())

    assert decision.allowed is True
    assert decision.reason == "the demo workflow has only unconditional edges"


# ── PSOP selection ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_selection_prefers_the_psop_declared_for_this_host(center):
    """Ranking is only an order: a PSOP declared for this host wins over a higher-ranked generic."""
    selected = await choose_workflow(center.base_url, _account_auth(center), False, INTENT,
                                     DEFAULT_SERVED_HOST)

    assert selected.id == WORKBENCH_PSOP


@pytest.mark.asyncio
async def test_selection_falls_back_to_a_psop_that_declares_no_host(center):
    """When no candidate names this host, one that names nobody may still be executed."""
    only_generic = StubCenter({GENERIC_PSOP: _generic_workflow()}, [GENERIC_PSOP])
    only_generic.start()
    try:
        auth = _account_auth(only_generic)
        selected = await choose_workflow(
            only_generic.base_url, auth, False, INTENT, DEFAULT_SERVED_HOST,
        )
    finally:
        only_generic.stop()

    assert selected.id == GENERIC_PSOP


@pytest.mark.asyncio
async def test_selection_refuses_an_empty_retrieval(center):
    """A center that returns no candidate for the intent is an error, not an empty run."""
    empty = StubCenter({}, [])
    empty.start()
    try:
        with pytest.raises(RuntimeError, match="the centre returned no workflow for intent"):
            await choose_workflow(empty.base_url, _account_auth(empty), False, INTENT, "Nobody")
    finally:
        empty.stop()


@pytest.mark.asyncio
async def test_selection_refuses_when_every_candidate_is_declared_for_another_host(center):
    """Candidates owned by other hosts are skipped, and the demo says which ones and why."""
    catalog = _catalog()
    other = StubCenter(catalog, [HOST_PSOP, WORKBENCH_PSOP])
    other.start()
    try:
        with pytest.raises(RuntimeError, match="no retrieved workflow is executed by this host"):
            await choose_workflow(
                other.base_url, _account_auth(other), False, INTENT, "A Host Nobody Declares",
            )
    finally:
        other.stop()


# ── local agent servers ─────────────────────────────────────────────────────


def test_a_server_that_never_starts_is_reported_and_released(monkeypatch):
    """A local agent that cannot come up fails the demo by name instead of hanging on it."""
    uvicorn = pytest.importorskip("uvicorn", reason="the samples extra provides the server stack")

    class NeverStarted:
        started = False

        def __init__(self, config):
            self.config = config

        def run(self, sockets=None):
            return None

    monkeypatch.setattr(uvicorn, "Server", NeverStarted)
    card = agent_card(AGENTS[0][0], AGENTS[0][1], 0)

    with pytest.raises(RuntimeError, match=f"Agent {AGENTS[0][0]} did not start on port"):
        serve_agent(card, 0)


@pytest.mark.asyncio
async def test_a_worker_reports_a_simulated_diagnosis_for_a_valid_complaint():
    """A worker with the demo's own executor answers the Task-T complaint it was sent."""
    pytest.importorskip("fastapi")
    pytest.importorskip("uvicorn")

    card = agent_card(AGENTS[0][0], AGENTS[0][1], 0)
    server = serve_agent(card, 0)
    try:
        result = await submit_complaint(card, INTENT)
    finally:
        await asyncio.to_thread(server.close)

    assert result.is_success, result.failure_message
    summary = execution_summary(result)
    # A worker answers with its diagnosis, not with a PSOP execution summary.
    assert summary is None
    texts = [part.text for part in result.received_messages[0].artifacts[0].parts]
    assert any("模拟诊断" in text for text in texts)


@pytest.mark.asyncio
async def test_a_worker_fails_a_message_that_is_not_a_task_t_complaint():
    """A worker asked to run plain text reports the task as failed, with the reason."""
    from a2a.server.agent_execution import RequestContext
    from a2a.server.context import ServerCallContext
    from a2a.server.events import EventQueue
    from a2a.types import Message, Part

    message = Message(message_id="message-1", role=Role.ROLE_USER, parts=[Part(text="hello")])
    context = RequestContext(
        ServerCallContext(), request=SendMessageRequest(message=message),
        task_id="task-1", context_id="context-1",
    )
    queue = EventQueue()

    await DiagnosisAgent("SPN Domain Agent City1").execute(context, queue)

    failed = [event for event in _drain(queue) if event.status.state == TaskState.TASK_STATE_FAILED]
    assert failed, "the worker did not report the task as failed"
    text = " ".join(part.text for part in failed[-1].status.message.parts)
    assert "Task-T must be activated" in text


def _drain(queue):
    """Everything an agent executor put on its event queue, in order."""
    events = []
    while not queue.queue.empty():
        events.append(queue.queue.get_nowait())
    return events


@pytest.mark.asyncio
async def test_cancelling_a_task_without_a_current_task_does_nothing():
    """Cancelling a request the worker never started is a no-op, not a crash."""
    from a2a.server.agent_execution import RequestContext
    from a2a.server.context import ServerCallContext
    from a2a.server.events import EventQueue

    context = RequestContext(ServerCallContext())
    queue = EventQueue()

    await _cancel_task(context, queue)

    assert queue.queue.empty()


@pytest.mark.asyncio
async def test_cancelling_a_running_task_reports_it_cancelled():
    """A running task that is cancelled ends in the cancelled state instead of running on."""
    from a2a.server.agent_execution import RequestContext
    from a2a.server.context import ServerCallContext
    from a2a.server.events import EventQueue
    from a2a.helpers.proto_helpers import new_task_from_user_message
    from a2a.types import Message, Part

    message = Message(message_id="message-1", role=Role.ROLE_USER, parts=[Part(text="cancel me")])
    task = new_task_from_user_message(message)
    context = RequestContext(
        ServerCallContext(), task=task, task_id=task.id, context_id=task.context_id,
    )
    queue = EventQueue()

    await _cancel_task(context, queue)

    assert not queue.queue.empty()
    update = queue.queue.get_nowait()
    assert TaskState.Name(update.status.state) == "TASK_STATE_CANCELED"


# ── the whole run ───────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_demo_run_reports_one_complaint_and_exits_zero(center, tmp_path, monkeypatch, free_ports):
    """One complaint: two cities diagnosed, merged, reported, and every event acknowledged."""
    pytest.importorskip("fastapi")
    pytest.importorskip("uvicorn")
    monkeypatch.setenv("ORCH_URL", center.base_url)
    monkeypatch.setenv("ORCH_USERNAME", center.username)
    monkeypatch.setenv("ORCH_PASSWORD", center.password)
    monkeypatch.setenv("ORCH_VERIFY_SERVER", "false")
    monkeypatch.delenv("ORCH_API_TOKEN", raising=False)
    monkeypatch.setenv("OPENAN_EXECUTION_SPOOL", str(tmp_path / "events"))
    monkeypatch.setenv("DEMO_CITY1_PORT", str(free_ports[0]))
    monkeypatch.setenv("DEMO_CITY2_PORT", str(free_ports[1]))

    exit_code = await main()

    assert exit_code == 0
    assert center.requested("POST", "/api/v1/auth/token") >= 1
    assert center.requested("POST", "/api/v1/orchestrate/search") == 1
    assert center.requested("GET", "/api/v1/orchestrate/psop/" + WORKBENCH_PSOP) >= 1
    assert center.requested("POST", "/api/v1/execution-events") >= 1
    events = [event for batch in center.batches for event in batch]
    assert events[0]["type"] == "dev.openan.workflow.execution.started.v1"
    finished = [event for event in events if event["type"].endswith("execution.finished.v1")]
    assert len(finished) == 1
    assert finished[0]["data"]["outcome"] == "succeeded"
    tasks = [event for event in events if event["type"].endswith("task.finished.v1")]
    assert len(tasks) == 3
    assert all(task["data"]["outcome"] == "succeeded" for task in tasks)


@pytest.mark.asyncio
async def test_demo_run_exits_one_when_the_host_returns_no_execution_summary(center, tmp_path, monkeypatch):
    """A reply that carries no execution summary is a failed demo run, and the demo says so."""
    import examples.psop_reporting_demo as demo

    monkeypatch.setenv("ORCH_URL", center.base_url)
    monkeypatch.setenv("ORCH_USERNAME", center.username)
    monkeypatch.setenv("ORCH_PASSWORD", center.password)
    monkeypatch.setenv("OPENAN_EXECUTION_SPOOL", str(tmp_path / "events"))
    monkeypatch.setenv("DEMO_CITY1_PORT", "0")
    monkeypatch.setenv("DEMO_CITY2_PORT", "0")

    class NeverRuns:
        def close(self) -> None:
            pass

    monkeypatch.setattr(demo, "serve_agent", lambda card, port, **kwargs: NeverRuns())

    async def failed_reply(host_card, intent):
        return SendMessageResult(task_state="TASK_STATE_FAILED", failure_message="no execution")

    monkeypatch.setattr(demo, "submit_complaint", failed_reply)

    assert await main() == 1


@pytest.mark.asyncio
async def test_a_host_reply_without_the_demo_artifact_is_not_a_summary():
    """Only a Task-T reply whose data part names an execution id is a PSOP execution summary."""
    assert execution_summary(SendMessageResult()) is None
    assert execution_summary(SendMessageResult(task_state="TASK_STATE_FAILED")) is None


@pytest.mark.asyncio
async def test_a_host_that_cannot_select_a_psop_fails_the_task_with_a_reason(center, tmp_path, monkeypatch):
    """A host whose retrieved PSOP belongs to another host fails the task instead of hanging."""
    pytest.importorskip("fastapi")
    pytest.importorskip("uvicorn")
    only_other_host = StubCenter({HOST_PSOP: _fixture(HOST_PSOP)}, [HOST_PSOP])
    only_other_host.start()
    try:
        card = agent_card(DEFAULT_SERVED_HOST, "cross-city-fault-diagnosis", 0)
        host = DemoHostAgent(card, [], only_other_host.base_url, _account_auth(only_other_host),
                             verify=False)
        with ExitStack() as servers:
            servers.callback(serve_agent(card, 0, executor=host).close)
            try:
                result = await submit_complaint(card, INTENT)
            finally:
                await asyncio.to_thread(host.reporting.close)
    finally:
        only_other_host.stop()

    assert result.is_failure
    assert "Could not complete the demo host task: RuntimeError" in result.failure_message
    assert execution_summary(result) is None


@pytest.mark.asyncio
async def test_a_run_whose_steps_fail_is_reported_as_a_failed_psop_execution(tmp_path, monkeypatch):
    """A workflow that runs but cannot reach its workers ends as a failed PSOP execution."""
    pytest.importorskip("fastapi")
    pytest.importorskip("uvicorn")
    generic_only = StubCenter({GENERIC_PSOP: _generic_workflow()}, [GENERIC_PSOP])
    generic_only.start()
    try:
        card = agent_card(DEFAULT_SERVED_HOST, "cross-city-fault-diagnosis", 0)
        host = DemoHostAgent(card, [], generic_only.base_url, _account_auth(generic_only),
                             verify=False)
        with ExitStack() as servers:
            servers.callback(serve_agent(card, 0, executor=host).close)
            try:
                result = await submit_complaint(card, INTENT)
            finally:
                await asyncio.to_thread(host.reporting.close)
        events = [event for batch in generic_only.batches for event in batch]
    finally:
        generic_only.stop()

    assert result.is_failure
    assert result.failure_message == "PSOP execution failed"
    finished = [event for event in events if event["type"].endswith("execution.finished.v1")]
    assert len(finished) == 1
    assert finished[0]["data"]["outcome"] == "failed"


@pytest.mark.asyncio
async def test_a_worker_cancels_its_task_when_asked(center):
    """The worker's cancel hook ends the task it is running, and does nothing without one."""
    from a2a.server.agent_execution import RequestContext
    from a2a.server.context import ServerCallContext
    from a2a.server.events import EventQueue

    worker = DiagnosisAgent("SPN Domain Agent City1")
    queue = EventQueue()

    await worker.cancel(RequestContext(ServerCallContext()), queue)
    assert _drain(queue) == []


@pytest.mark.asyncio
async def test_a_host_fails_a_message_that_is_not_a_task_t_complaint():
    """A host asked to run plain text reports the task as failed instead of starting a run."""
    from a2a.server.agent_execution import RequestContext
    from a2a.server.context import ServerCallContext
    from a2a.server.events import EventQueue
    from a2a.types import Message, Part

    card = agent_card(DEFAULT_SERVED_HOST, "cross-city-fault-diagnosis", 0)
    host = DemoHostAgent(card, [], "http://127.0.0.1:1", BearerAuth("token"), verify=False)
    message = Message(message_id="message-1", role=Role.ROLE_USER, parts=[Part(text="hello")])
    context = RequestContext(
        ServerCallContext(), request=SendMessageRequest(message=message),
        task_id="task-1", context_id="context-1",
    )
    queue = EventQueue()
    try:
        await host.execute(context, queue)
    finally:
        await asyncio.to_thread(host.reporting.close)

    failed = [event for event in _drain(queue) if event.status.state == TaskState.TASK_STATE_FAILED]
    assert failed, "the host did not report the task as failed"
    assert "Task-T must be activated" in failed[-1].status.message.parts[0].text


@pytest.mark.asyncio
async def test_cancelling_a_host_task_cancels_the_run_it_started():
    """Cancelling a task the host is running cancels that run, not only the A2A task."""
    from a2a.server.agent_execution import RequestContext
    from a2a.server.context import ServerCallContext
    from a2a.server.events import EventQueue

    card = agent_card(DEFAULT_SERVED_HOST, "cross-city-fault-diagnosis", 0)
    host = DemoHostAgent(card, [], "http://127.0.0.1:1", BearerAuth("token"), verify=False)

    class Running:
        cancelled = False

        def cancel(self) -> None:
            self.cancelled = True

    running = Running()
    host._running["task-1"] = running
    queue = EventQueue()
    try:
        await host.cancel(
            RequestContext(ServerCallContext(), task_id="task-1", context_id="context-1"), queue,
        )
        assert running.cancelled is True
        # A task the host never started is left alone: there is nothing to cancel.
        await host.cancel(
            RequestContext(ServerCallContext(), task_id="task-2", context_id="context-1"), queue,
        )
        assert _drain(queue) == []
    finally:
        await asyncio.to_thread(host.reporting.close)


def test_a_server_that_cannot_bind_its_port_fails_loudly(center):
    """A local agent whose port is taken fails the start-up, leaving no listener behind."""
    pytest.importorskip("uvicorn", reason="the samples extra provides the server stack")
    taken = socket.socket()
    taken.bind(("127.0.0.1", 0))
    taken.listen()
    port = taken.getsockname()[1]
    card = agent_card(AGENTS[0][0], AGENTS[0][1], port)
    try:
        with pytest.raises(OSError):
            serve_agent(card, port)
    finally:
        taken.close()


@pytest.mark.asyncio
async def test_a_run_still_executes_when_reporting_is_unavailable(center):
    """Reporting is a side channel: a closed session never stops the PSOP from running."""
    pytest.importorskip("fastapi")
    pytest.importorskip("uvicorn")
    workers, servers = [], []
    for name, skill in AGENTS:
        worker = agent_card(name, skill, 0)
        workers.append(worker)
        servers.append(serve_agent(worker, 0))
    card = agent_card(DEFAULT_SERVED_HOST, "cross-city-fault-diagnosis", 0)
    host = DemoHostAgent(card, workers, center.base_url, _account_auth(center), verify=False)
    host.reporting.close()  # the host shut its reporting session down before the complaint
    try:
        summary = await host._run_workflow(INTENT)
    finally:
        for server in servers:
            await asyncio.to_thread(server.close)

    assert summary["outcome"] == "succeeded"
    assert summary["centre_acknowledged"] is False
    assert summary["execution_id"]
    # Nothing was reported, and the run still completed.
    assert center.requested("POST", "/api/v1/execution-events") == 0


def test_a_task_t_artifact_without_the_demo_template_is_not_a_summary():
    """A Task-T reply for another scenario is ignored: only the demo's own result is a summary."""
    from workflow_engine import ReceivedArtifact, ReceivedMessage

    artifact = ReceivedArtifact(
        name="task-t-result",
        parts=(Part(text="answer"),),
        metadata={TASK_T_EXTENSION_URI: "answer"},
        extensions=(TASK_T_EXTENSION_URI,),
    )
    result = SendMessageResult(received_messages=(ReceivedMessage(artifacts=(artifact,)),))

    assert execution_summary(result) is None
