# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# SPDX-License-Identifier: Apache-2.0

import asyncio
import json
import os
from pathlib import Path
from queue import Empty
import subprocess
import sys
from threading import Event, Thread
from types import SimpleNamespace
from uuid import uuid4
from unittest.mock import AsyncMock

import httpx
import pytest

from workflow_engine.observation._credentials import _Credential, _ProviderCredential, _on_host_loop
from workflow_engine.observation import (
    CenterExecutionReporting,
    INSTANCE_VARIABLE,
    LIFECYCLE_EVENTS,
    LIFECYCLE_RESERVE,
    PREFIX,
    RECEIVE_WINDOW,
    SPOOL_VARIABLE,
    ExecutionReporter,
    default_spool,
)
from workflow_engine.observation_content import ContentCapture
from workflow_engine.observation_spool import SpoolInUseError
from workflow_engine.registry.http_auth import BearerAuth, OrchestrationAccountAuth


ENDPOINT = "http://127.0.0.1:17000/api/v1/execution-events"
SOURCE = "urn:openan:host:reporter-test"


def _reporter(tmp_path, monkeypatch, handler, endpoint=ENDPOINT, capture=None):
    client = httpx.Client
    transport = httpx.MockTransport(handler)
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: client(transport=transport, **kwargs))
    # ``capture`` goes through the public constructor, so tests never poke at private fields.
    return ExecutionReporter(endpoint, "synthetic-token", SOURCE, tmp_path, capture=capture)


#: Everything a task produced, within one event's size budget.
EVERYTHING = ContentCapture.all()


def _run(reporter, execution_id):
    workflow = SimpleNamespace(id="fixture", revision="a" * 64, steps=[])
    return reporter.begin(workflow, execution_id)


def _batch(request):
    return json.loads(request.content)


def _ack(events, contiguous, *, duplicates=0, missing_ranges=()):
    return httpx.Response(200, json={
        "execution_id": events[0]["subject"],
        "accepted": len(events) - duplicates,
        "duplicates": duplicates,
        "contiguous_through": str(contiguous),
        "missing_ranges": list(missing_ranges),
    })


@pytest.mark.asyncio
async def test_close_immediately_after_start_reports_cancellation_and_releases_owned_client(tmp_path, monkeypatch):
    from workflow_engine import ControlPoint, StubWorkflowEngineClient, Workflow, execute_psop
    from workflow_engine import runner

    stored = []

    def center(request):
        events = _batch(request)
        stored.extend(events)
        return _ack(events, events[-1]["seq"])

    reporter = _reporter(tmp_path, monkeypatch, center)
    owned_client = StubWorkflowEngineClient()
    close = AsyncMock()
    monkeypatch.setattr(owned_client, "close", close)
    monkeypatch.setattr(runner, "A2ATransport", lambda **_: object())
    monkeypatch.setattr(runner.WorkflowEngineClient, "owning", lambda *_, **__: owned_client)
    workflow = Workflow(id="immediate-close", name="Immediate close", revision="a" * 64, steps=[])
    stream = execute_psop(workflow, [], ControlPoint(), reporter=reporter)
    try:
        started = await anext(stream)
        assert started["type"] == "start"
        await stream.aclose()
        assert await asyncio.to_thread(reporter.await_delivery, started["data"]["execution_id"], 5)
        close.assert_awaited_once()
    finally:
        await asyncio.to_thread(reporter.close)
    assert [item["type"] for item in stored] == [
        PREFIX + "execution.started.v1", PREFIX + "execution.finished.v1",
    ]
    assert stored[-1]["data"]["outcome"] == "cancelled"


@pytest.mark.asyncio
async def test_unusable_spool_does_not_prevent_a_workflow_using_the_public_binding(tmp_path):
    from workflow_engine import ControlPoint, MessageContent, StubWorkflowEngineClient, Workflow, execute_psop
    from workflow_engine.core.models import JumpCondition, Task, WorkflowStep

    class Decisions(ControlPoint):
        async def on_task(self, request):
            return MessageContent.text(f"run {request.agent_name}")

    blocked = tmp_path / "blocked"
    blocked.write_text("not a directory")
    reporting = CenterExecutionReporting("http://127.0.0.1:17000", "test-token", spool=blocked)
    workflow = Workflow(
        id="unreported", name="Unreported", revision="a" * 64,
        reporting_source="urn:openan:host:identity-" + "e" * 64,
        steps=[WorkflowStep(
            name="diagnose", subtasks=[Task(agent="A", description="run diagnosis")],
            next=[JumpCondition(step="endNode")],
        )],
    )
    client = StubWorkflowEngineClient()
    try:
        events = [event async for event in execute_psop(
            workflow, [], Decisions(), engine_client=client, reporter=reporting.for_psop(workflow),
        )]
        assert [event["type"] for event in events][-2:] == ["complete", "close"]
        assert any(event["type"] == "task_response" for event in events)
        assert not reporting.is_enabled()
    finally:
        await client.close()
        reporting.close()


def test_spool_ownership_outlives_a_timed_out_close_and_is_visible_to_another_process(tmp_path, monkeypatch):
    entered, release = Event(), Event()

    def center(request):
        entered.set()
        assert release.wait(5)
        events = _batch(request)
        return _ack(events, events[-1]["seq"])

    reporter = _reporter(tmp_path, monkeypatch, center)
    contender = (
        "import sys; from pathlib import Path; "
        "from workflow_engine.observation_spool import SpoolLease; "
        "SpoolLease(Path(sys.argv[1])).close()"
    )
    contender_command = [sys.executable, "-c", contender, str(reporter._spool)]
    project_root = Path(__file__).resolve().parents[1]
    try:
        _run(reporter, str(uuid4())).finish("succeeded")
        assert entered.wait(3)
        assert not reporter.close(timeout=0.01)
        assert not reporter.wait_closed(timeout=0)
        with pytest.raises(SpoolInUseError):
            ExecutionReporter(ENDPOINT, "test-token", SOURCE, tmp_path)
        rejected = subprocess.run(contender_command, cwd=project_root, capture_output=True, timeout=5)
        assert rejected.returncode != 0 and b"SpoolInUseError" in rejected.stderr
    finally:
        release.set()
        reporter.close()
    assert reporter.wait_closed(timeout=0)
    subprocess.run(contender_command, cwd=project_root, check=True, timeout=5)
    with_reporter = ExecutionReporter(ENDPOINT, "test-token", SOURCE, tmp_path)
    assert with_reporter.close()


def test_reporting_session_waits_for_worker_exit_even_when_delivery_cannot_drain(tmp_path, monkeypatch):
    entered, release = Event(), Event()

    def unavailable(_request):
        entered.set()
        assert release.wait(5)
        return httpx.Response(503)

    client = httpx.Client
    transport = httpx.MockTransport(unavailable)
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: client(transport=transport, **kwargs))
    session = CenterExecutionReporting("http://127.0.0.1:17000", "synthetic-token", spool=tmp_path)
    assert not session.wait_closed(timeout=0)
    reporter = session.for_psop(_reporting_identity())
    assert reporter is not None
    try:
        _run(reporter, str(uuid4())).finish("succeeded")
        assert entered.wait(3)
        session.close(timeout=0.01)
        assert session.active_reporter() is None
        assert not session.wait_closed(timeout=0)
    finally:
        release.set()
        session.close()
    assert session.wait_closed(timeout=5)
    assert list(tmp_path.glob("*/*/*.json")), "undelivered events remain available for replay"


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires POSIX fork")
def test_forked_descendant_cannot_keep_the_exited_owners_spool_locked(tmp_path):
    from workflow_engine.observation_spool import SpoolLease

    owner_script = """
import os
from pathlib import Path
import sys
from workflow_engine.observation_spool import SpoolLease

lease = SpoolLease(Path(sys.argv[1]))
if os.fork():
    os._exit(0)
os.read(0, 1)
os._exit(0)
"""
    with subprocess.Popen([sys.executable, "-c", owner_script, str(tmp_path)],
                          stdin=subprocess.PIPE) as owner:
        assert owner.wait(timeout=5) == 0
        SpoolLease(tmp_path).close()


def test_close_timeout_does_not_wait_for_acknowledgement_filesystem_io(tmp_path, monkeypatch):
    accepting, release, closed = Event(), Event(), Event()
    acknowledge = ExecutionReporter._acknowledge

    def delayed_acknowledge(self, paths):
        accepting.set()
        assert release.wait(5)
        return acknowledge(self, paths)

    monkeypatch.setattr(ExecutionReporter, "_acknowledge", delayed_acknowledge)
    reporter = _reporter(tmp_path, monkeypatch, lambda request: _ack(_batch(request), _batch(request)[-1]["seq"]))
    results = []

    def close():
        results.append(reporter.close(0.05))
        closed.set()

    closer = Thread(target=close, daemon=True)
    try:
        _run(reporter, str(uuid4())).finish("succeeded")
        assert accepting.wait(5)
        closer.start()
        assert closed.wait(0.5)
        assert results == [False]
        assert not reporter.wait_closed(0)
    finally:
        release.set()
        if closer.ident is not None:
            closer.join(5)
        reporter.close()
        assert reporter.wait_closed(5)


def test_wait_for_late_ack_after_close_requests_sender_stop(tmp_path, monkeypatch):
    entered, release = Event(), Event()

    def center(request):
        events = _batch(request)
        if events[-1]["type"] == PREFIX + "execution.finished.v1":
            entered.set()
            assert release.wait(5)
        return _ack(events, events[-1]["seq"])

    reporter = _reporter(tmp_path, monkeypatch, center)
    execution_id = str(uuid4())
    answers = []
    waiting, done = Event(), Event()

    def wait_for_ack():
        waiting.set()
        answers.append(reporter.await_delivery(execution_id, 5))
        done.set()

    waiter = Thread(target=wait_for_ack, daemon=True)
    try:
        _run(reporter, execution_id).finish("succeeded")
        assert entered.wait(5)
        assert not reporter.close(0.02)
        waiter.start()
        assert waiting.wait(5)
        assert not done.wait(0.15)
    finally:
        release.set()
        reporter.close(timeout=0)
        assert reporter.wait_closed(5)
        if waiter.ident is not None:
            waiter.join(5)
    assert answers == [True]


def test_writer_timeout_retains_the_lease_and_finishes_writing_the_queue(tmp_path, monkeypatch):
    writing, release = Event(), Event()
    persist = ExecutionReporter._persist

    def delayed_persist(self, path, event, **kwargs):
        writing.set()
        assert release.wait(5)
        return persist(self, path, event, **kwargs)

    monkeypatch.setattr(ExecutionReporter, "_persist", delayed_persist)
    reporter = _reporter(tmp_path, monkeypatch, lambda _: httpx.Response(503))
    execution_id = str(uuid4())
    try:
        _run(reporter, execution_id).finish("succeeded")
        assert writing.wait(5)
        assert not reporter.close(persist_timeout=0.01, delivery_timeout=0, shutdown_timeout=0.01)
        assert not reporter.wait_persisted(0)
        assert not reporter.wait_closed(0)
        with pytest.raises(SpoolInUseError):
            ExecutionReporter(ENDPOINT, "synthetic-token", SOURCE, tmp_path)
    finally:
        release.set()
        assert reporter.wait_persisted(5)
        assert reporter.wait_closed(5)
    events = [json.loads(path.read_text(encoding="utf-8"))
              for path in sorted((reporter._spool / execution_id).glob("*.json"))]
    assert [event["seq"] for event in events] == ["1", "2"]


def test_delivery_wait_is_per_execution_and_closed_batch_leaves_outbox(tmp_path, monkeypatch):
    old, current = str(uuid4()), str(uuid4())
    old_requests = []

    def center(request):
        events = _batch(request)
        if events[0]["subject"] == old:
            old_requests.append(events)
            return httpx.Response(410, json={"code": "EXECUTION_CLOSED"})
        return _ack(events, events[-1]["seq"])

    reporter = _reporter(tmp_path, monkeypatch, center)
    try:
        _run(reporter, old).finish("failed")
        _run(reporter, current).finish("succeeded")
        assert reporter.await_delivery(current, 5)
        assert not reporter.await_delivery(old, 1)
        assert (reporter._quarantined / old).is_dir()
        assert not (reporter._spool / old).exists()
        assert len(old_requests) == 1
    finally:
        assert reporter.close()


def test_close_sends_events_that_were_still_in_writer_queue(tmp_path, monkeypatch):
    writing = Event()
    release_writer = Event()
    received = []
    persist = ExecutionReporter._persist

    def delayed_persist(self, path, event, **kwargs):
        if event["type"] == PREFIX + "execution.started.v1":
            writing.set()
            assert release_writer.wait(5)
        return persist(self, path, event, **kwargs)

    def center(request):
        events = _batch(request)
        received.extend(events)
        return _ack(events, events[-1]["seq"])

    monkeypatch.setattr(ExecutionReporter, "_persist", delayed_persist)
    reporter = _reporter(tmp_path, monkeypatch, center)
    execution_id = str(uuid4())
    run = _run(reporter, execution_id)
    run.finish("succeeded")
    results = []
    thread = Thread(target=lambda: results.append(reporter.close()))
    assert writing.wait(5)
    thread.start()
    try:
        assert reporter._closing.wait(5)
    finally:
        release_writer.set()
        thread.join(8)
    assert results == [True]
    assert [event["type"] for event in received] == [
        PREFIX + "execution.started.v1", PREFIX + "execution.finished.v1",
    ]
    assert reporter.await_delivery(execution_id, 0)


def test_spool_replay_fills_window_without_overwriting_locally_present_event(tmp_path, monkeypatch):
    # Batch recovery creates over a thousand files; this tests ordering independently of disk latency.
    monkeypatch.setattr(os, "fsync", lambda _: None)
    execution_id = str(uuid4())
    stored = {1: PREFIX + "execution.started.v1"}
    contiguous = 1
    rejected_windows = []
    middle = RECEIVE_WINDOW // 2 + 1
    terminal = RECEIVE_WINDOW + 2

    def center(request):
        nonlocal contiguous
        events = _batch(request)
        for event in events:
            seq = int(event["seq"])
            if seq > contiguous + RECEIVE_WINDOW:
                rejected_windows.append(seq)
                return httpx.Response(409, json={
                    "code": "SEQUENCE_WINDOW",
                    "contiguous_through": str(contiguous),
                    "missing_ranges": [[str(contiguous + 1), str(contiguous + RECEIVE_WINDOW)]],
                })
        duplicates = sum(int(event["seq"]) in stored for event in events)
        stored.update({int(event["seq"]): event["type"] for event in events})
        while contiguous + 1 in stored:
            contiguous += 1
        return _ack(events, contiguous, duplicates=duplicates)

    reporter = _reporter(tmp_path, monkeypatch, center)
    assert reporter.close()
    folder = reporter._spool / execution_id
    folder.mkdir()
    for seq, kind, data in (
        (middle, "step.started", {"step_ref": "s0"}),
        (terminal, "execution.finished", {"outcome": "succeeded"}),
    ):
        event = {"id": str(uuid4()), "subject": execution_id, "seq": str(seq),
                 "type": PREFIX + kind + ".v1", "data": data}
        (folder / f"{seq:016d}.json").write_text(json.dumps(event), encoding="utf-8")

    isolated = ExecutionReporter(ENDPOINT.replace("17000", "17001"), "synthetic-token", SOURCE, tmp_path)
    assert isolated.close()
    assert rejected_windows == []
    assert len(list(folder.glob("*.json"))) == 2

    replay = ExecutionReporter(ENDPOINT, "synthetic-token", SOURCE, tmp_path)
    try:
        assert replay.await_delivery(execution_id, 20)
        assert rejected_windows == [terminal]
        assert contiguous == terminal
        assert stored[middle] == PREFIX + "step.started.v1"
        assert stored[terminal] == PREFIX + "execution.finished.v1"
        assert stored[2] == PREFIX + "execution.gap.declared.v1"
    finally:
        assert replay.close()


def _steps_workflow():
    return SimpleNamespace(id="fixture", revision="a" * 64, steps=[
        SimpleNamespace(name="diagnose"), SimpleNamespace(name="merge")])


def test_finished_task_carries_its_answers_and_every_output(tmp_path, monkeypatch):
    from workflow_engine import MessageContent

    received = []

    def center(request):
        events = _batch(request)
        received.extend(events)
        return _ack(events, events[-1]["seq"])

    reporter = _reporter(tmp_path, monkeypatch, center, capture=EVERYTHING)
    try:
        run = reporter.begin(_steps_workflow(), str(uuid4()))
        identity = {"step": "diagnose", "subtask_index": 0, "task_id": "task-1", "agent": "City1"}
        run.observe("task_request", identity)
        run.observe("agent_request", {**identity, "content": MessageContent.text("Inspect RX")})
        run.observe("agent_artifact_update", {
            "agent": "City1", "task_id": "wire-id", "logical_task_id": "task-1", "text": "RX has no light (LOS)",
        })
        run.observe("agent_artifact_update", {
            "agent": "City1", "task_id": "wire-id", "logical_task_id": "task-1", "text": "RX has no light (LOS)",
        })
        # A legacy event without a task ID can still be matched to a single in-flight task.
        run.observe("agent_status_update", {"agent": "City1", "state": "TASK_STATE_COMPLETED", "text": "Completed"})
        run.observe("task_response", {
            **identity, "status": "success", "task": "SPN private line diagnosis",
            "outputs": [{"conclusion": "fault on City1", "nested": {"port": "P499037"}, "score": 7}],
        })
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 5)
    finally:
        assert reporter.close()

    finished = next(e for e in received if e["type"] == PREFIX + "task.finished.v1")
    result = finished["data"]["result"]
    assert result["outputs"] == {"conclusion": "fault on City1", "nested": {"port": "P499037"}, "score": 7}
    assert "RX has no light (LOS)" in result["summary"] and "Completed" in result["summary"]
    assert result["summary"].count("RX has no light (LOS)") == 1
    assert result["summary"].startswith("agent: City1\ntask: SPN private line diagnosis\nresponse:")
    progress = [e for e in received if e["type"] == PREFIX + "task.progressed.v1"]
    assert [e["data"]["task_ref"] for e in progress] == ["s0/t0"] * 4
    assert progress[0]["data"]["input_summary"] == "Inspect RX"
    assert all("interaction" not in e["data"] for e in progress[1:]), "content progress has no phase label"


def test_status_only_reporter_keeps_content_out_of_the_record(tmp_path, monkeypatch):
    received = []

    reporter = _reporter(tmp_path, monkeypatch, lambda request: (
        received.extend(_batch(request)) or _ack(_batch(request), _batch(request)[-1]["seq"])))
    try:
        run = reporter.begin(_steps_workflow(), str(uuid4()))
        # The agent is bound at task_request, so the answer that carries no task id finds its task.
        run.observe("task_request", {"step": "diagnose", "subtask_index": 0, "task_id": "task-1",
                                     "agent": "City1"})
        run.observe("agent_status_update", {"agent": "City1", "text": "secret diagnosis"})
        run.observe("task_response", {"step": "diagnose", "task_id": "task-1", "status": "success",
                                      "outputs": [{"conclusion": "fault"}]})
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 5)
    finally:
        assert reporter.close()

    finished = next(e for e in received if e["type"] == PREFIX + "task.finished.v1")
    assert "result" not in finished["data"] and "summary" not in finished["data"]
    assert not [e for e in received if e["type"] == PREFIX + "task.progressed.v1"]


def test_refused_batch_logs_the_centers_reason_and_is_retried(tmp_path, monkeypatch):
    from loguru import logger

    attempts = []

    def center(request):
        events = _batch(request)
        attempts.append(request.headers["Authorization"])
        if len(attempts) == 1:
            return httpx.Response(429, json={"code": "RATE_LIMIT"}, headers={"Retry-After": "0"})
        return _ack(events, events[-1]["seq"])

    messages = []
    sink = logger.add(messages.append, format="{message}")
    reporter = _reporter(tmp_path, monkeypatch, center)
    try:
        run = _run(reporter, str(uuid4()))
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 5)
    finally:
        assert reporter.close()
        logger.remove(sink)
    refused = [m for m in messages if "refused a workflow observation batch" in m]
    assert len(refused) == 1 and "status=429 code=RATE_LIMIT" in refused[0]
    assert len(attempts) == 2, "the batch must be retried, not dropped"


def test_a_session_needs_nothing_but_the_account_that_loaded_it(tmp_path, monkeypatch):
    import asyncio

    logins = []
    reported_with = []
    token = "account-" + "t" * 40

    def center(request):
        if request.url.path == "/api/v1/auth/token":
            logins.append(json.loads(request.content))
            return httpx.Response(200, json={"access_token": token, "token_type": "Bearer", "expires_in": 43200})
        events = _batch(request)
        reported_with.append(request.headers["Authorization"])
        return _ack(events, events[-1]["seq"])

    async def scenario():
        # Load the PSOP the way a host does: on the event loop, through the account provider.
        auth = OrchestrationAccountAuth("http://127.0.0.1:15001", "admin", "synthetic-password")
        async with httpx.AsyncClient() as client:
            await auth.headers("http://127.0.0.1:15001/api/v1/orchestrate/psop/x", client)
        source = "urn:openan:host:identity-" + "b" * 64
        # No endpoint, token or source is configured: all of it comes from the PSOP and account.
        reporting = CenterExecutionReporting(auth.base_url, auth, spool=tmp_path)
        reporter = reporting.for_psop(
            SimpleNamespace(revision="a" * 64, reporting_source=source, steps=[]))
        try:
            run = _run(reporter, str(uuid4()))
            run.finish("succeeded")
            assert await asyncio.to_thread(reporter.await_delivery, run.execution_id, 5)
        finally:
            await asyncio.to_thread(reporting.close)
        return reporter, source

    client = httpx.Client
    aclient = httpx.AsyncClient
    transport, atransport = httpx.MockTransport(center), httpx.MockTransport(center)
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: client(transport=transport, **kwargs))
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: aclient(transport=atransport, **kwargs))
    reporter, source = asyncio.run(scenario())

    assert logins == [{"username": "admin", "password": "synthetic-password"}], \
        "reporting must reuse the session that loaded the PSOP, not log in a second time"
    assert reported_with == [f"Bearer {token}"], "events carry the account token"
    assert reporter._endpoint == "http://127.0.0.1:15001/api/v1/execution-events"
    assert reporter._source == source
    # Automatic reporting keeps the readable answer but never guesses at structured outputs: the
    # centre's contract requires the application to name the keys it will share.
    assert reporter._capture.content_chars == ContentCapture.MAX_CONTENT_CHARS
    assert reporter._capture.outputs({"outputs": [{"anything": 1}]}) == {}

    # A center that offers no identity yields no reporter, and the session says so.
    auth = OrchestrationAccountAuth("http://127.0.0.1:15001", "admin", "synthetic-password")
    off = CenterExecutionReporting(auth.base_url, auth, spool=tmp_path)
    assert off.for_psop(SimpleNamespace(revision="a" * 64, reporting_source=None, steps=[])) is None
    assert not off.is_enabled()

def test_a_conflict_no_retry_can_resolve_is_set_aside_once(tmp_path, monkeypatch):
    """A permanent conflict must not be retried forever: that would hold the spool hostage."""
    attempts = []
    run_id = str(uuid4())

    def center(request):
        events = _batch(request)
        attempts.append(events[0]["subject"])
        # The center already holds a different event under this sequence for the same run.
        return httpx.Response(409, json={"code": "SEQUENCE_OR_EVENT_ID_CONFLICT", "event_index": 0})

    reporter = _reporter(tmp_path, monkeypatch, center)
    try:
        _run(reporter, run_id).finish("succeeded")
        assert not reporter.await_delivery(run_id, 5)
    finally:
        assert reporter.close()

    assert attempts == [run_id], "one attempt, then the run is set aside"
    assert (reporter._quarantined / run_id).is_dir(), "its events are kept for inspection"
    assert not (reporter._spool / run_id).exists(), "and no longer occupy the active outbox"

def _account(source=None):
    from workflow_engine.registry.http_auth import BearerAuth, OrchestrationAccountAuth

    return OrchestrationAccountAuth("http://127.0.0.1:15001", "admin", "synthetic-password"), SimpleNamespace(
        id="fixture", revision="a" * 64, steps=[],
        reporting_source=source or "urn:openan:host:identity-" + "b" * 64)


def test_a_failed_renewal_stops_the_batch_but_not_the_sender(tmp_path, monkeypatch):
    """One bad login must cost one batch, not every run the host reports afterwards."""
    import asyncio

    logins = []
    reported = []

    def center(request):
        if request.url.path == "/api/v1/auth/token":
            logins.append(request)
            # The first login is the host loading its PSOP; the reporter's first renewal fails.
            if len(logins) == 2:
                return httpx.Response(500, json={})
            return httpx.Response(200, json={"access_token": "renewed-" + "t" * 40,
                                             "token_type": "Bearer", "expires_in": 43200})
        events = _batch(request)
        reported.append(events)
        return _ack(events, events[-1]["seq"])

    async def scenario():
        auth, workflow = _account()
        async with httpx.AsyncClient() as client:
            await auth.headers("http://127.0.0.1:15001/api/v1/orchestrate/psop/x", client)
        # No valid token is held, so the reporter's first send has to renew on this event loop.
        own = "http://127.0.0.1:15001/api/v1/execution-events"
        auth.cached_token(own, invalidate=auth.cached_token(own))
        reporting = CenterExecutionReporting(auth.base_url, auth, spool=tmp_path)
        reporter = reporting.for_psop(workflow)
        assert reporter is not None
        run_id = str(uuid4())
        try:
            reporter.begin(workflow, run_id).finish("succeeded")
            assert await asyncio.to_thread(reporter.await_delivery, run_id, 15)
        finally:
            await asyncio.to_thread(reporting.close)

    async_client, client = httpx.AsyncClient, httpx.Client
    transport = httpx.MockTransport(center)
    # Both clients: the host loads the PSOP asynchronously, the reporter sends synchronously.
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: async_client(transport=transport, **kw))
    monkeypatch.setattr(httpx, "Client", lambda **kw: client(transport=transport, **kw))
    asyncio.run(scenario())

    assert len(logins) >= 2, "the first renewal failed, so a later batch renewed again"
    assert reported, "the sender survived the failed renewal and delivered the run"


def test_a_token_supplier_that_raises_costs_one_batch_not_the_sender(tmp_path, monkeypatch):
    """A host's token callable may raise anything; the sender must outlive it and retry."""
    attempts = []
    received = []

    def token_source():
        attempts.append(1)
        if len(attempts) == 1:
            raise KeyError("TOKEN")
        return "synthetic-token"

    def center(request):
        events = _batch(request)
        received.extend(events)
        return _ack(events, events[-1]["seq"])

    transport = httpx.MockTransport(center)
    client = httpx.Client
    monkeypatch.setattr(httpx, "Client", lambda **kw: client(transport=transport, **kw))
    reporter = ExecutionReporter(ENDPOINT, token_source, SOURCE, tmp_path)
    run_id = str(uuid4())
    try:
        _run(reporter, run_id).finish("succeeded")
        assert reporter.await_delivery(run_id, 15), "the sender survived and delivered the run"
    finally:
        reporter.close()

    assert len(attempts) >= 2, "the failed batch was retried"
    assert received, "the run's events reached the center"


def _sent_events(tmp_path, monkeypatch, capture=None):
    """A reporter whose center accepts everything, plus its run and the events it received."""
    received = []

    def center(request):
        events = _batch(request)
        received.extend(events)
        return _ack(events, events[-1]["seq"])

    reporter = _reporter(tmp_path, monkeypatch, center, capture=capture)
    run = reporter.begin(_steps_workflow(), str(uuid4()))
    return reporter, run, received


def test_an_oversized_event_is_trimmed_to_the_size_limit(tmp_path, monkeypatch):
    """A talkative agent must not make its whole task unreportable: content is trimmed, not lost."""
    reporter, run, received = _sent_events(tmp_path, monkeypatch, capture=EVERYTHING)
    try:
        identity = {"step": "diagnose", "subtask_index": 0, "task_id": str(uuid4()), "agent": "A"}
        run.observe("task_request", identity)
        # Three 30 KB values make the event about 90 KB: clearly over the center's 64 KB limit.
        run.observe("task_response", {
            **identity, "status": "success", "task": "big",
            "outputs": [{"blob_one": "y" * 30000}, {"blob_two": "z" * 30000},
                        {"blob_three": "w" * 30000}, {"conclusion": "fault on City1"}],
        })
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 5)
    finally:
        assert reporter.close()

    finished = next(e for e in received if e["type"] == PREFIX + "task.finished.v1")
    assert len(json.dumps(finished).encode()) <= 64 * 1024, "one event must fit the center's limit"
    # Identity survives untouched, and a small business result survives; only bulk gives way.
    data = finished["data"]
    assert data["task_id"] == identity["task_id"]
    assert data["task_ref"] == "s0/t0"
    assert data["result"]["outputs"]["conclusion"] == "fault on City1"


def test_trimming_one_event_does_not_touch_the_next_one(tmp_path, monkeypatch):
    """Trimming works on the queued copy: the same output reported later must arrive whole."""
    reporter, first, received = _sent_events(tmp_path, monkeypatch, capture=EVERYTHING)
    try:
        identity = {"step": "diagnose", "subtask_index": 0, "task_id": str(uuid4()), "agent": "A"}
        first.observe("task_request", identity)
        first.observe("task_response", {**identity, "status": "success",
                                        "outputs": [{"blob": "y" * 70000, "conclusion": "kept"}]})
        first.finish("succeeded")
        # The second run shares the reporter but nothing else: same step names, its own tasks.
        second = reporter.begin(_steps_workflow(), str(uuid4()))
        identity2 = {"step": "diagnose", "subtask_index": 0, "task_id": str(uuid4()), "agent": "B"}
        second.observe("task_request", identity2)
        # A small event afterwards must carry its own content in full.
        second.observe("task_response", {**identity2, "status": "success", "outputs": [{"ok": 1}]})
        second.finish("succeeded")
        assert reporter.await_delivery(first.execution_id, 5)
        assert reporter.await_delivery(second.execution_id, 5)
    finally:
        assert reporter.close()

    small = next(e for e in received
                 if e["type"] == PREFIX + "task.finished.v1" and e["subject"] == second.execution_id)
    assert small["data"]["result"]["outputs"] == {"ok": 1}


def test_spool_quota_rejects_new_events_but_reserves_room_for_lifecycle(tmp_path, monkeypatch):
    """A full disk must not lose the end of a run: lifecycle events keep a reserved margin."""
    reporter, run, _ = _sent_events(tmp_path, monkeypatch)
    reporter._max_spool_bytes = 2000  # tiny quota, so the test does not have to write 256 MiB
    try:
        for _ in range(40):  # far more than 2000 bytes of ordinary events
            run.observe("task_request", {"step": "diagnose", "subtask_index": 0,
                                         "task_id": str(uuid4()), "agent": "A"})
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 5), "the terminal event still gets through"
    finally:
        assert reporter.close()

@pytest.mark.parametrize("code", [
    "EXECUTION_CLOSED", "OWNER_MISMATCH", "PSOP_FORBIDDEN", "SOURCE_MISMATCH",
    "EVENT_ID_CONFLICT", "SEQUENCE_OR_EVENT_ID_CONFLICT", "TERMINAL_SEQUENCE_CONFLICT",
    "START_REQUIRED", "REVISION_NOT_FOUND",
])
def test_every_final_conflict_sets_the_run_aside_once(tmp_path, monkeypatch, code):
    """Whatever the centre's final reason, the run is never retried forever.

    The list is spelled out here on purpose: reading it from the module would let a code that
    is dropped from ``FINAL_CONFLICTS`` silently drop its own test case with it.
    """
    attempts = []
    run_id = str(uuid4())

    def center(request):
        events = _batch(request)
        attempts.append(events[0]["subject"])
        return httpx.Response(409, json={"code": code, "event_index": 0})

    reporter = _reporter(tmp_path, monkeypatch, center)
    try:
        _run(reporter, run_id).finish("succeeded")
        assert not reporter.await_delivery(run_id, 5)
    finally:
        assert reporter.close()
    assert attempts == [run_id], f"{code}: one attempt, then the run is set aside"
    assert (reporter._quarantined / run_id).is_dir()


def test_tracing_and_business_reference_travel_only_when_well_formed(tmp_path, monkeypatch):
    """Tracing headers and the business reference are optional; malformed ones are dropped."""
    received = []

    def center(request):
        events = _batch(request)
        received.extend(events)
        return _ack(events, events[-1]["seq"])

    reporter = _reporter(tmp_path, monkeypatch, center)
    good_trace = "00-" + "1" * 32 + "-" + "2" * 16 + "-01"
    try:
        run = reporter.begin(
            _steps_workflow(), str(uuid4()), business_ref="order-42",
            traceparent=good_trace, tracestate="vendor=abc")
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 5)

        bad = reporter.begin(
            _steps_workflow(), str(uuid4()), business_ref="x" * 200,
            traceparent="not-a-trace", tracestate="bad value\n")
        bad.finish("succeeded")
        assert reporter.await_delivery(bad.execution_id, 5)
    finally:
        assert reporter.close()

    good = next(e for e in received if e["type"] == PREFIX + "execution.started.v1"
                and e["subject"] == run.execution_id)
    assert good["traceparent"] == good_trace and good["tracestate"] == "vendor=abc"
    assert good["data"]["business_ref"] == "order-42"

    rejected = next(e for e in received if e["type"] == PREFIX + "execution.started.v1"
                    and e["subject"] == bad.execution_id)
    assert "traceparent" not in rejected and "tracestate" not in rejected
    assert "business_ref" not in rejected["data"], "an over-long reference is dropped, not sent"


@pytest.mark.parametrize("malformed", [b"not json at all", b"[1, 2, 3]", b'"a string"', b""])
@pytest.mark.parametrize("status", [200, 503])
def test_a_malformed_center_response_never_stops_the_sender(tmp_path, monkeypatch, malformed, status):
    """The center answering garbage must cost one batch, not the reporting thread.

    Both paths are covered: a 200 whose body is not an acknowledgement, and a refusal whose
    body is not a problem document (that path reads the reason code straight from the body).
    """
    calls = []
    run_id = str(uuid4())

    def center(request):
        events = _batch(request)
        calls.append(events[0]["subject"])
        if len(calls) == 1:
            return httpx.Response(status, content=malformed,
                                  headers={"Content-Type": "application/json"})
        return _ack(events, events[-1]["seq"])

    reporter = _reporter(tmp_path, monkeypatch, center)
    try:
        _run(reporter, run_id).finish("succeeded")
        assert reporter.await_delivery(run_id, 10), "the next attempt recovers and delivers"
    finally:
        assert reporter.close()
    assert len(calls) >= 2 and calls[0] == run_id


def test_a_crowded_queue_drops_ordinary_events_but_never_the_lifecycle_ones(tmp_path, monkeypatch):
    """When the queue is nearly full, ordinary events give way so a run can still end.

    Only the queueing decision is under test, so nothing is written to disk: the queue is
    replaced by one that reports whatever fill level the test asks for. That keeps this fast
    and independent of disk speed.
    """
    queued = []

    class FillableQueue:
        """Stands in for the reporter's queue: holds nothing, reports the level it is told to.

        ``get`` keeps the real writer thread waiting, as it would on an empty queue, so the
        test never leaves a crashed thread behind.
        """

        maxsize = ExecutionReporter.QUEUE_CAPACITY

        level = 0

        def qsize(self):
            return self.level

        def put_nowait(self, item):
            queued.append(item[1]["type"])

        def get(self, timeout=None):
            raise Empty

        def task_done(self):
            pass

        def empty(self):
            return True

    reporter, run, _ = _sent_events(tmp_path, monkeypatch)
    monkeypatch.setattr(reporter, "_queue", FillableQueue())
    try:
        run.observe("task_request", {"step": "diagnose", "subtask_index": 0, "task_id": "t1"})
        # Now only the reserve is left: ordinary events are dropped ...
        FillableQueue.level = FillableQueue.maxsize - LIFECYCLE_RESERVE
        run.observe("task_request", {"step": "diagnose", "subtask_index": 0, "task_id": "t2"})
        assert run.degraded, "a dropped event is reported as such, not silently lost"
        # ... while the run's end still goes through.
        run.finish("succeeded")
    finally:
        assert reporter.close()

    assert queued == [PREFIX + "task.started.v1", PREFIX + "execution.finished.v1"]
    assert run.execution_id not in reporter._completed, "dropping ordinary events is not a failed delivery"


def test_a_refused_lifecycle_event_marks_the_run_undelivered(tmp_path, monkeypatch):
    """If a run's end cannot even be queued, the run is reported as not delivered."""
    from threading import Event

    reporter, run, _ = _sent_events(tmp_path, monkeypatch)
    closing = Event()
    closing.set()  # every event is refused from now on
    monkeypatch.setattr(reporter, "_closing", closing)
    try:
        run.finish("succeeded")
    finally:
        monkeypatch.setattr(reporter, "_closing", Event())
        assert reporter.close()
    assert reporter._completed[run.execution_id] is False

def test_outputs_refuse_standard_credential_names_and_mask_their_values():
    """A caller may name output keys, but never the standard credential names."""
    capture = ContentCapture(12000, ("password", "api_key", "conclusion", "detail"))
    selected = capture.outputs({"outputs": [{
        "password": "hunter2", "api_key": "abc123", "conclusion": "fault on City1",
        "detail": "token=abc123 rest"}]})

    assert set(selected) == {"conclusion", "detail"}
    assert selected["conclusion"] == "fault on City1"
    assert "abc123" not in selected["detail"], "a credential-shaped value is masked"


def test_an_oversized_task_still_carries_its_identity_and_outcome():
    """A task reporting far more than one event may carry is trimmed, never rejected."""
    capture = ContentCapture.all()
    outputs = [{f"field_{i}": "x" * 10_000} for i in range(16)]
    outputs.append({"conclusion": "fault on City1"})
    event = {
        "specversion": "1.0", "id": "event-1", "source": "urn:openan:host:x",
        "type": PREFIX + "task.finished.v1", "subject": "execution-1", "seq": "7",
        "datacontenttype": "application/json",
        "data": {"step_ref": "s0", "task_ref": "s0/t0", "task_id": "task-1", "attempt": 1,
                 "outcome": "succeeded",
                 "result": {"outputs": capture.outputs({"outputs": outputs}),
                            "summary": "fault on City1"}},
    }

    payload = capture.encode(event)

    assert len(payload) <= capture.EVENT_BYTES_GUARD, "the center must never see an oversized event"
    data = json.loads(payload)["data"]
    assert data["step_ref"] == "s0" and data["task_id"] == "task-1"
    assert data["outcome"] == "succeeded", "a node always keeps its terminal state"


def test_a_cancelled_task_is_reported_as_cancelled(tmp_path, monkeypatch):
    """A task the engine cancelled is not passed off as a failed one."""
    reporter, run, received = _sent_events(tmp_path, monkeypatch)
    try:
        identity = {"step": "diagnose", "subtask_index": 0, "task_id": "task-1", "agent": "A"}
        run.observe("task_request", identity)
        # What the engine reports for a task that was cancelled while it was working.
        run.observe("task_response", {**identity, "status": "cancelled", "outputs": []})
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 5)
    finally:
        assert reporter.close()

    finished = next(e for e in received if e["type"] == PREFIX + "task.finished.v1")
    assert finished["data"]["outcome"] == "cancelled"


def test_an_answer_is_not_guessed_between_two_tasks_one_agent_runs_at_once(tmp_path, monkeypatch):
    """A streaming answer names its agent, not its task; with two in flight it could be either's."""
    reporter, run, received = _sent_events(tmp_path, monkeypatch, capture=ContentCapture.all())
    first = {"step": "diagnose", "subtask_index": 0, "task_id": "t-first", "agent": "A"}
    second = {"step": "diagnose", "subtask_index": 1, "task_id": "t-second", "agent": "A"}
    try:
        run.observe("task_request", first)
        run.observe("task_request", second)
        run.observe("agent_response", {"agent": "A", "response": "could be either task"})
        run.observe("task_response", {**first, "status": "success"})
        run.observe("agent_response", {"agent": "A", "response": "only the second is left"})
        run.observe("task_response", {**second, "status": "success"})
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 5)
    finally:
        assert reporter.close()

    progressed = [e["data"] for e in received if e["type"] == PREFIX + "task.progressed.v1"]
    assert [p["task_id"] for p in progressed] == ["t-second"], "the ambiguous answer was dropped, not guessed"
    finished = {e["data"]["task_id"]: json.dumps(e) for e in received
                if e["type"] == PREFIX + "task.finished.v1"}
    assert "could be either task" not in finished["t-first"]
    assert "could be either task" not in finished["t-second"]
    assert "only the second is left" in finished["t-second"]


def test_renewal_borrows_the_reporting_tls_settings(monkeypatch):
    """A private CA trusted for reporting must also be trusted when the account renews."""
    seen = {}

    class Recorder:
        def __init__(self, **kwargs):
            seen.update(kwargs)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *error):
            return False

    class Auth:
        async def headers(self, endpoint, client):
            return {"Authorization": "Bearer renewed-token"}

    trust = object()
    monkeypatch.setattr(httpx, "AsyncClient", Recorder)
    credential = _ProviderCredential(Auth(), ENDPOINT, None, trust)

    assert asyncio_run(credential._request()) == {"Authorization": "Bearer renewed-token"}
    assert seen.get("verify") is trust, "renewal must reuse the reporting client's trust"


def asyncio_run(coroutine):
    import asyncio
    return asyncio.run(coroutine)


def test_the_default_spool_follows_its_environment(monkeypatch, tmp_path):
    """Nothing has to be configured to get a durable queue, and one instance can still isolate."""
    monkeypatch.delenv(SPOOL_VARIABLE, raising=False)
    monkeypatch.delenv(INSTANCE_VARIABLE, raising=False)
    assert default_spool() == Path.home() / ".openan" / "execution-events"

    monkeypatch.setenv(SPOOL_VARIABLE, str(tmp_path))
    assert default_spool() == tmp_path

    monkeypatch.setenv(INSTANCE_VARIABLE, "host-a")
    assert default_spool() == tmp_path / "host-a", "a stable name, so a restart replays its queue"


def test_a_session_needs_no_spool_directory(tmp_path, monkeypatch):
    """The session is usable with only the account that loaded the PSOP."""
    monkeypatch.setenv(SPOOL_VARIABLE, str(tmp_path))
    monkeypatch.delenv(INSTANCE_VARIABLE, raising=False)
    auth = OrchestrationAccountAuth("http://127.0.0.1:15001", "admin", "synthetic-password")
    workflow = SimpleNamespace(id="fixture", revision="a" * 64, steps=[],
                               reporting_source="urn:openan:host:identity-" + "b" * 64)

    reporting = CenterExecutionReporting(auth.base_url, auth)
    reporter = reporting.for_psop(workflow)

    assert reporter is not None
    try:
        assert str(tmp_path) in str(reporter._spool), "the queue defaults under the spool root"
    finally:
        reporting.close()

CENTER_A = "https://center-a.example"
CENTER_B = "https://center-b.example"
EVENTS_A = CENTER_A + "/api/v1/execution-events"


def test_a_session_refuses_an_account_from_another_center(tmp_path):
    """An account belongs to the center it logs in to: naming another is refused, not reported to."""
    auth = OrchestrationAccountAuth(CENTER_A, "admin", "synthetic-password")

    with pytest.raises(ValueError):
        CenterExecutionReporting(CENTER_B, auth, spool=tmp_path)
    with pytest.raises(ValueError):
        # Another deployment prefix is another place as well.
        CenterExecutionReporting(CENTER_A + "/other", auth, spool=tmp_path)
    # The account's own center is accepted, and needs no reporter to be closed cleanly.
    CenterExecutionReporting(CENTER_A, auth, spool=tmp_path).close()


def test_a_held_token_is_never_lent_for_another_center():
    """Lending a token the account already holds checks the target like every other use does."""
    token = "account-" + "t" * 40
    auth = OrchestrationAccountAuth(CENTER_A, "admin", "synthetic-password")

    async def load_like_a_host():
        async with httpx.AsyncClient(transport=httpx.MockTransport(
                lambda request: httpx.Response(200, json={"access_token": token, "token_type": "Bearer",
                                                          "expires_in": 43200}))) as client:
            await auth.headers(CENTER_A + "/api/v1/orchestrate/psop/x", client)

    asyncio.run(load_like_a_host())
    assert auth.cached_token(EVENTS_A) == token

    for target in (CENTER_B + "/api/v1/execution-events", CENTER_A + "/other/api/v1/execution-events"):
        with pytest.raises(ValueError):
            auth.cached_token(target)
        with pytest.raises(ValueError):
            # Forgetting a refused token names its target too, and leaves the held one alone.
            auth.cached_token(target, invalidate=token)
    assert auth.cached_token(EVENTS_A) == token


@pytest.mark.asyncio
async def test_an_auth_provider_supplies_its_own_headers(tmp_path, monkeypatch):
    """Whatever reaches the rest of the center API reaches its reporting: headers are not rewritten."""
    seen = []

    def center(request):
        seen.append((request.headers.get("X-Api-Key"), request.headers.get("Authorization")))
        events = _batch(request)
        return _ack(events, events[-1]["seq"])

    class Provider:
        async def headers(self, url, client):
            return {"X-Api-Key": "provider-key"}

    client = httpx.Client
    transport = httpx.MockTransport(center)
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: client(transport=transport, **kwargs))
    base = ENDPOINT.rsplit("/api/v1/", 1)[0]
    reporting = await asyncio.to_thread(CenterExecutionReporting, base, Provider(), spool=tmp_path)
    try:
        reporter = reporting.for_psop(_reporting_identity())
        run = reporter.begin(_reporting_identity(), str(uuid4()))
        run.finish("succeeded")
        assert await asyncio.to_thread(reporter.await_delivery, run.execution_id, 5)
    finally:
        reporting.close()

    assert seen and seen[0] == ("provider-key", None)


@pytest.mark.asyncio
async def test_a_refused_provider_credential_is_asked_again_once(tmp_path, monkeypatch):
    """On a refusal the provider decides whether a retry may differ, and is asked at most once more."""
    seen = []

    def center(request):
        authorization = request.headers["Authorization"]
        seen.append(authorization)
        if authorization == "Bearer stale":
            return httpx.Response(401, json={"code": "INVALID_HOST_CREDENTIAL"})
        events = _batch(request)
        return _ack(events, events[-1]["seq"])

    class Provider:
        versions = iter(["stale", "fresh"])
        refused = []

        async def headers(self, url, client):
            return {"Authorization": f"Bearer {next(self.versions)}"}

        def invalidate(self, url, rejected_headers):
            self.refused.append((url, rejected_headers["Authorization"]))
            return True

    client = httpx.Client
    transport = httpx.MockTransport(center)
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: client(transport=transport, **kwargs))
    base = ENDPOINT.rsplit("/api/v1/", 1)[0]
    provider = Provider()
    reporting = CenterExecutionReporting(base, provider, spool=tmp_path)
    try:
        reporter = reporting.for_psop(_reporting_identity())
        run = reporter.begin(_reporting_identity(), str(uuid4()))
        run.finish("succeeded")
        assert await asyncio.to_thread(reporter.await_delivery, run.execution_id, 5)
    finally:
        reporting.close()

    assert seen == ["Bearer stale", "Bearer fresh"], "one retry, no more"
    assert provider.refused == [(ENDPOINT, "Bearer stale")], "the refusal names what was sent where"

IDENTITY = "urn:openan:host:identity-" + "e" * 64


def _reporting_identity(revision="a" * 64, source=IDENTITY):
    return SimpleNamespace(id="fixture", revision=revision, reporting_source=source, steps=[])


@pytest.mark.parametrize("rotating", [False, True])
def test_a_configured_bearer_token_is_enough_to_report(tmp_path, monkeypatch, rotating):
    """A host that reaches the center with a token reports exactly like one that logs in."""
    seen = []
    received = []
    tokens = ["configured-host-token"]

    def center(request):
        seen.append(request.headers.get("Authorization"))
        if rotating and len(seen) == 1:
            tokens[0] = "updated-host-token"
            return httpx.Response(401)
        events = _batch(request)
        received.extend(events)
        return _ack(events, events[-1]["seq"])

    client = httpx.Client
    transport = httpx.MockTransport(center)
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: client(transport=transport, **kwargs))
    base = ENDPOINT.rsplit("/api/v1/", 1)[0]
    credential = BearerAuth(lambda: tokens[0]) if rotating else BearerAuth(tokens[0])
    reporting = CenterExecutionReporting(base, credential, spool=tmp_path)
    try:
        workflow = _reporting_identity()
        reporter = reporting.for_psop(workflow)
        assert reporter is not None and reporting.is_enabled()

        run = reporter.begin(workflow, str(uuid4()))
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 5)
    finally:
        reporting.close()

    assert seen and seen[0] == "Bearer configured-host-token"
    if rotating:
        assert seen[1:] and all(header == "Bearer updated-host-token" for header in seen[1:])
    assert {event["subject"] for event in received} == {run.execution_id}
    assert not reporting.is_enabled()


def test_one_reporting_session_serves_every_run(tmp_path, monkeypatch):
    """The session keeps one queue and one pair of threads, like the Java SDK's class."""
    calls, authorizations = [], []

    def center(request):
        events = _batch(request)
        calls.append(events)
        authorizations.append(request.headers.get("Authorization"))
        return _ack(events, events[-1]["seq"])

    client = httpx.Client
    transport = httpx.MockTransport(center)
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: client(transport=transport, **kwargs))
    base = ENDPOINT.rsplit("/api/v1/", 1)[0]
    reporting = CenterExecutionReporting(base, "token-value", spool=tmp_path, capture=ContentCapture.summaries())
    try:
        workflow = _reporting_identity()
        first = reporting.for_psop(workflow)
        second = reporting.for_psop(workflow)
        assert first is second, "a session reuses its reporter"
        assert reporting.active_reporter() is first

        run = first.begin(workflow, str(uuid4()))
        run.finish("succeeded")
        assert first.await_delivery(run.execution_id, 5)
    finally:
        reporting.close()
    assert reporting.active_reporter() is None
    assert calls and calls[0][0]["subject"] == run.execution_id
    assert authorizations[0] == "Bearer token-value"


def test_a_reporting_session_is_off_without_an_identity(tmp_path, monkeypatch):
    base = ENDPOINT.rsplit("/api/v1/", 1)[0]
    reporting = CenterExecutionReporting(base, "token-value", spool=tmp_path)
    try:
        assert reporting.for_psop(_reporting_identity(source=None)) is None
        assert reporting.for_psop(_reporting_identity(revision=None)) is None
        assert reporting.for_psop(_reporting_identity(source="urn:openan:host:not-an-identity")) is None
        assert not reporting.is_enabled()
    finally:
        reporting.close()


def test_changed_identity_keeps_existing_runs_reportable(tmp_path, monkeypatch):
    delivered = []

    def center(request):
        events = _batch(request)
        delivered.extend(events)
        return _ack(events, events[-1]["seq"])

    client = httpx.Client
    transport = httpx.MockTransport(center)
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: client(transport=transport, **kwargs))
    base = ENDPOINT.rsplit("/api/v1/", 1)[0]
    reporting = CenterExecutionReporting(base, "token-value", spool=tmp_path)
    try:
        workflow = _reporting_identity()
        first = reporting.for_psop(workflow)
        runs = [first.begin(workflow, str(uuid4())) for _ in range(2)]
        other = reporting.for_psop(_reporting_identity(source="urn:openan:host:identity-" + "f" * 64))
        for run in runs:
            run.finish("succeeded")
        assert other is None
        assert reporting.active_reporter() is first
        assert reporting.for_psop(workflow) is first
        assert all(first.await_delivery(run.execution_id, 5) for run in runs)
    finally:
        reporting.close()
    for run in runs:
        events = [event for event in delivered if event["subject"] == run.execution_id]
        assert [event["type"] for event in events] == [
            PREFIX + "execution.started.v1", PREFIX + "execution.finished.v1",
        ]
        assert [event["seq"] for event in events] == ["1", "2"]

@pytest.mark.asyncio
async def test_an_async_auth_provider_is_asked_for_its_headers(tmp_path, monkeypatch):
    """An application that owns an async token source configures it the same way."""

    class Provider:
        asked = 0

        async def headers(self, url, client):
            Provider.asked += 1
            return {"Authorization": "Bearer provider-token"}

    seen = []

    def center(request):
        seen.append(request.headers.get("Authorization"))
        events = _batch(request)
        return _ack(events, events[-1]["seq"])

    client = httpx.Client
    transport = httpx.MockTransport(center)
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: client(transport=transport, **kwargs))
    base = ENDPOINT.rsplit("/api/v1/", 1)[0]
    reporting = CenterExecutionReporting(base, Provider(), spool=tmp_path)
    try:
        workflow = _reporting_identity()
        reporter = reporting.for_psop(workflow)
        run = reporter.begin(workflow, str(uuid4()))
        run.finish("succeeded")
        # The provider is asked on the host's loop, so the wait must not block that loop.
        assert await asyncio.to_thread(reporter.await_delivery, run.execution_id, 5)
    finally:
        reporting.close()

    assert seen and seen[0] == "Bearer provider-token"
    assert Provider.asked >= 1


class _FailingRun:
    """A reporting handle whose named call fails, standing in for any defect in reporting.

    It has no ``degraded`` to write to: whether a run is degraded is the reporter's own state,
    and the execution must never reach into it.
    """

    __slots__ = ("_failing", "observes", "finishes")

    def __init__(self, failing):
        self._failing = failing
        self.observes = 0
        self.finishes = 0

    def observe(self, event_type, data):
        self.observes += 1
        if "observe" in self._failing:
            raise RuntimeError("reporting observe failed")

    def finish(self, outcome):
        self.finishes += 1
        if "finish" in self._failing:
            raise RuntimeError("reporting finish failed")


class _FailingReporter:
    def __init__(self, failing):
        self._failing = failing
        self.begins = 0
        self.run = None

    def begin(self, *args, **kwargs):
        self.begins += 1
        if "begin" in self._failing:
            raise RuntimeError("reporting begin failed")
        self.run = _FailingRun(self._failing)
        return self.run

    def reached(self, name):
        """Whether the named reporting call was actually made."""
        if name == "begin":
            return self.begins > 0
        run = self.run
        return run is not None and (run.observes if name == "observe" else run.finishes) > 0


@pytest.mark.asyncio
async def test_reporting_failures_never_change_the_run_or_its_events():
    """Reporting is a cross-cutting concern: the run and its events must be exactly as without it."""
    from workflow_engine import ControlPoint, StubWorkflowEngineClient, execute_psop
    from workflow_engine.core.models import (
        JumpCondition, MessageContent, StepType, Task, Workflow, WorkflowStep,
    )

    class LocalTask(ControlPoint):
        async def on_task(self, request):
            return MessageContent.text(f"done:{request.agent_name}")

    def workflow():
        return Workflow(name="isolation", steps=[WorkflowStep(
            name="s1", step_type=StepType.ALL_SUCCESS,
            subtasks=[Task(agent="A", description="do A")],
            next=[JumpCondition(step="endNode", condition="")], layer=0)])

    async def run(reporter):
        return [entry["type"] async for entry in execute_psop(
            workflow(), [], LocalTask(), engine_client=StubWorkflowEngineClient(),
            reporter=reporter)]

    baseline = await asyncio.wait_for(run(None), timeout=60)
    assert "complete" in baseline, baseline

    for failing in ("begin", "observe", "finish"):
        reporter = _FailingReporter(failing)
        # Bounded: a broken completion chain must fail the test, not hang the suite.
        observed = await asyncio.wait_for(run(reporter), timeout=60)
        assert observed == baseline, (
            f"reporting failed in '{failing}' and changed the run's event stream")
        assert reporter.reached(failing), (
            f"the failing '{failing}' call was made, so the guard was exercised")

def test_output_extraction_runs_on_the_writer_not_the_execution(tmp_path, monkeypatch):
    """Walking and redacting outputs is writer work: the execution thread never pays for it."""
    import threading

    threads = set()

    class RecordingList(list):
        """Records which thread walks it, so the deferral is observable."""

        def __iter__(self):
            threads.add(threading.current_thread().name)
            return super().__iter__()

    reporter, run, received = _sent_events(tmp_path, monkeypatch, capture=ContentCapture.all())
    try:
        identity = {"step": "diagnose", "subtask_index": 0, "task_id": str(uuid4()), "agent": "A"}
        run.observe("task_request", identity)
        outputs = RecordingList([{"conclusion": "fault on City1"}])
        run.observe("task_response", {**identity, "status": "success", "outputs": outputs})
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 10)
    finally:
        assert reporter.close()

    finished = next(e for e in received if e["type"] == PREFIX + "task.finished.v1")
    assert finished["data"]["result"]["outputs"]["conclusion"] == "fault on City1"
    assert threads == {"execution-event-spool"}, (
        f"outputs were walked on {threads}; only the writer thread may do that work")


# ── what a report says about a task, and how it is trimmed to the size limit ──


def test_status_only_capture_keeps_no_task_text():
    """The default policy reports status only: no summary, no text, nothing to disclose."""
    capture = ContentCapture()

    assert capture.enabled is False
    assert capture.summary("fault on City1") == ""
    assert capture.task_summary("fault on City1") == ""


def test_a_summary_is_cut_to_its_budget_with_an_ellipsis():
    """A budget shorter than the text keeps exactly that many characters and marks the cut."""
    capture = ContentCapture(10)

    assert capture.summary("abcdefghijklmnop") == "abcdefghi…"
    assert capture.summary("short") == "short"
    assert ContentCapture(11).task_summary("x" * 40) == "x" * 10 + "…"


def test_a_task_t_request_is_reported_from_its_prompt_metadata():
    """A Task-T request is reported from the prompt it carries, not from its parts."""
    from a2a.types import Part
    from workflow_engine import MessageContent
    from workflow_engine.client.extensions import A2ATExtension

    request = MessageContent(
        (Part(text="this part is not what the center reads"),),
        {A2ATExtension.TASK_T.uri: "rendered Task-T prompt"},
        frozenset(),
    )

    assert ContentCapture.summaries().request_summary(request) == "rendered Task-T prompt"


def test_a_plain_request_is_reported_from_its_parts():
    """Without Task-T metadata the readable parts are joined, and structured parts become JSON."""
    from a2a.types import Part
    from google.protobuf.struct_pb2 import Struct, Value
    from workflow_engine import MessageContent

    capture = ContentCapture.summaries()
    plain = MessageContent((Part(text="plain request"),), {}, frozenset())
    assert capture.request_summary(plain) == "plain request"

    slots = Struct()
    slots.update({"task_object": "SPN-DEMO", "region": "City1"})
    structured = MessageContent((Part(data=Value(struct_value=slots)),), {}, frozenset())
    # JSON object key order is not part of the contract (protobuf Struct does not
    # guarantee it across CPython versions), so compare the decoded mappings.
    summary = json.loads(capture.request_summary(structured))
    assert summary == {"task_object": "SPN-DEMO", "region": "City1"}


def test_outputs_accept_a_single_mapping_as_well_as_a_list():
    """Both shapes a task result may have are reported: one outputs mapping, or a list of them."""
    capture = ContentCapture.all()

    assert capture.outputs({"outputs": {"conclusion": "fault on City1"}}) == {
        "conclusion": "fault on City1"
    }
    assert capture.outputs({"outputs": [{"a": 1}, {"b": 2}]}) == {"a": 1, "b": 2}


def test_a_named_whitelist_reports_only_the_named_output_keys():
    """A host that opts into structured replay names its keys; everything else stays hidden."""
    capture = ContentCapture(12000, ("conclusion",))

    assert capture.outputs({"outputs": [{"conclusion": "fault", "customer": "10086"}]}) == {
        "conclusion": "fault"
    }
    assert ContentCapture.summaries().outputs({"outputs": [{"conclusion": "fault"}]}) == {}


def _oversized_event(data: dict) -> dict:
    """One CloudEvent whose data is far over the per-event size limit."""
    return {
        "specversion": "1.0", "id": "event-1", "source": SOURCE,
        "type": PREFIX + "task.finished.v1", "subject": "execution-1", "seq": "2",
        "datacontenttype": "application/json", "data": data,
    }


def test_an_oversized_event_shortens_a_long_result_summary():
    """A summary beyond the per-field cap is shortened before any other content is given up."""
    event = _oversized_event({
        "step_ref": "s0", "task_ref": "s0/t0", "outcome": "succeeded",
        "result": {"summary": "f" * 70000},
    })

    encoded = ContentCapture.all().encode(event)

    assert len(encoded) <= ContentCapture.EVENT_BYTES_GUARD
    summary = json.loads(encoded)["data"]["result"]["summary"]
    assert len(summary) == ContentCapture.SUMMARY_LIMIT
    assert summary.endswith("…")


def test_an_oversized_event_gives_up_its_outputs_before_its_identity():
    """Each bulk value goes first; when only small outputs are left, all of them go together."""
    event = _oversized_event({
        "step_ref": "s0", "task_ref": "s0/t0", "outcome": "succeeded",
        # Twelve 8 KB values: none is bulk on its own, but together they blow the event up.
        "result": {"outputs": {f"k{index}": "v" * 8000 for index in range(12)}},
    })

    encoded = ContentCapture.all().encode(event)
    data = json.loads(encoded)["data"]

    assert len(encoded) <= ContentCapture.EVENT_BYTES_GUARD
    assert "outputs" not in data["result"]
    # Identity and outcome always survive so the center can still project the node.
    assert (data["step_ref"], data["task_ref"], data["outcome"]) == ("s0", "s0/t0", "succeeded")


def test_an_oversized_event_gives_up_a_short_result_summary_last():
    """An unexpected bulk field inside a result costs the readable summary, then the result."""
    event = _oversized_event({
        "step_ref": "s0", "outcome": "succeeded",
        "result": {"summary": "short conclusion", "raw": "z" * 70000},
    })

    encoded = ContentCapture.all().encode(event)
    data = json.loads(encoded)["data"]

    assert len(encoded) <= ContentCapture.EVENT_BYTES_GUARD
    assert "result" not in data
    assert data["step_ref"] == "s0"


def test_an_oversized_event_shortens_then_drops_its_top_level_summary_hint():
    """The top-level summary is a hint: it is cut to a trace first, and dropped when already short."""
    long_hint = _oversized_event({"summary": "h" * 70000})
    encoded = json.loads(ContentCapture.all().encode(long_hint))["data"]
    assert len(encoded["summary"]) == ContentCapture.SUMMARY_HINT_LENGTH
    assert encoded["summary"].endswith("…")

    short_hint = _oversized_event({"summary": "a hint", "note": "n" * 70000})
    encoded = json.loads(ContentCapture.all().encode(short_hint))["data"]
    assert "summary" not in encoded


def test_an_event_that_outgrows_the_trimming_rounds_falls_back_in_order(monkeypatch):
    """The trimming loop is bounded; a defect that keeps producing content still gets trimmed.

    ``MAX_TRIM_ROUNDS`` only exists to stop a defect from spinning, so the graded fallback is
    what has to hold then: outputs go, the result summary is shortened, the result and the
    summary hint give way last. Identity and outcome are never among the fallbacks.
    """
    from loguru import logger

    monkeypatch.setattr(ContentCapture, "MAX_TRIM_ROUNDS", 2)
    messages = []
    handler = logger.add(lambda message: messages.append(str(message)), level="WARNING")
    event = _oversized_event({
        "step_ref": "s0", "outcome": "succeeded",
        # 70 KB outside any content field: nothing the trimming loop can remove.
        "note": "n" * 70000,
        "summary": "h" * 300,
        "result": {"summary": "s" * 300, "outputs": {f"k{i}": "v" * 30000 for i in range(5)}},
    })
    try:
        content = ContentCapture.all().encode(event)
    finally:
        logger.remove(handler)

    data = json.loads(content)["data"]
    # Every fallback that could apply ran, and the oversized field is not content.
    assert "result" not in data and "summary" not in data
    assert (data["step_ref"], data["outcome"]) == ("s0", "succeeded")
    assert any("exceeds" in message for message in messages), messages


def test_outputs_mask_credentials_and_refuse_values_the_center_could_not_take():
    """Only JSON-shaped, non-secret, finite values are reported; the rest is dropped."""
    outputs = ContentCapture.all().outputs({"outputs": [{
        "infinity": float("inf"),
        "not_a_number": float("nan"),
        "finite": 1.5,
        "password": "hunter2",
        1: "a non-string key",
        "items": [1, "text", {"api_key": "secret", "ok": True}, None],
    }]})

    assert outputs == {"finite": 1.5, "items": [1, "text", {"ok": True}]}


def test_an_over_deep_output_is_dropped_rather_than_walked():
    """A structure deeper than the output depth limit is cut there, not walked to the bottom."""
    value = "bottom"
    for _ in range(ContentCapture.MAX_OUTPUT_DEPTH + 4):
        value = {"level": value}

    outputs = ContentCapture.all().outputs({"outputs": [{"deep": value}]})

    assert "bottom" not in json.dumps(outputs)
    assert "deep" in outputs  # the surviving shape is reported, only its depth is bounded


# ── the delivery side: spool, batching, credentials, and the sender's survival ──


def _accepting_center(received):
    """A center that accepts every batch and records the events it was sent."""

    def center(request):
        events = _batch(request)
        received.extend(events)
        return _ack(events, events[-1]["seq"])

    return center


def _run_with_steps(reporter, execution_id=None):
    """A run of the two-step fixture workflow, whose steps and tasks can then be observed."""
    return reporter.begin(_steps_workflow(), execution_id or str(uuid4()))


def test_a_vanished_event_file_is_skipped_when_loading_a_batch(tmp_path, monkeypatch):
    """A spooled event deleted between listing and reading costs only itself, never the batch."""
    from workflow_engine.observation._delivery import _Batch

    folder = tmp_path / "run"
    folder.mkdir()
    (folder / "0000000000000001.json").write_text(
        json.dumps({"subject": "run-1", "seq": "1"}), encoding="utf-8")
    (folder / "0000000000000002.json").write_text(
        json.dumps({"subject": "run-1", "seq": "2"}), encoding="utf-8")
    readable = Path.read_bytes

    def read_bytes(self):
        if self.name == "0000000000000001.json":
            raise FileNotFoundError(self)
        return readable(self)

    monkeypatch.setattr(Path, "read_bytes", read_bytes)

    batch = _Batch.load(folder)

    assert [event["seq"] for event in batch.events] == ["2"]


def test_a_batch_stops_at_the_bytes_limit(tmp_path, monkeypatch):
    """One request carries a bounded amount: later events wait for the next batch."""
    from workflow_engine.observation._delivery import _Batch

    folder = tmp_path / "run"
    folder.mkdir()
    for seq in (1, 2, 3):
        (folder / f"{seq:016d}.json").write_text(
            json.dumps({"subject": "run-1", "seq": str(seq), "pad": "x" * 100}), encoding="utf-8",
        )
    monkeypatch.setattr(_Batch, "MAX_BYTES", 150)  # room for one 120-byte event, not for two

    batch = _Batch.load(folder)

    assert [event["seq"] for event in batch.events] == ["1"]


def test_a_reporter_refuses_plain_http_outside_localhost(tmp_path):
    """A token would travel in the clear: only HTTPS, or loopback for a local center."""
    with pytest.raises(ValueError, match="requires HTTPS outside localhost"):
        ExecutionReporter("http://center.example.com/api/v1/execution-events", "token", SOURCE,
                          tmp_path)

    loopback = ExecutionReporter("http://127.0.0.1:17999/api/v1/execution-events", "token", SOURCE,
                                 tmp_path)
    assert loopback.close()


def test_a_reporter_that_cannot_start_its_threads_releases_its_spool(tmp_path, monkeypatch):
    """A reporter that never ran must not keep the spool owned: the next host start can have it."""
    import time

    writing = Thread.start

    def start(self):
        if self.name == "execution-event-http":
            raise RuntimeError("cannot start thread")
        return writing(self)

    monkeypatch.setattr(Thread, "start", start)
    with pytest.raises(RuntimeError, match="cannot start thread"):
        ExecutionReporter(ENDPOINT, "token", SOURCE, tmp_path)

    monkeypatch.setattr(Thread, "start", writing)
    deadline = time.monotonic() + 10
    while True:
        try:
            second = ExecutionReporter(ENDPOINT, "token", SOURCE, tmp_path)
            break
        except SpoolInUseError:
            assert time.monotonic() < deadline, "the failed reporter kept the spool owned"
            time.sleep(0.02)
    assert second.close()


def test_begin_refuses_a_psop_without_a_published_revision(tmp_path, monkeypatch):
    """An unpublishable revision cannot be reported: nothing is sent for that run."""
    attempts = []
    reporter = _reporter(tmp_path, monkeypatch,
                         lambda request: attempts.append(request) or httpx.Response(200, json={}))
    try:
        for revision in (None, "", "not-a-published-revision"):
            workflow = SimpleNamespace(id="fixture", revision=revision, steps=[])
            assert reporter.begin(workflow, str(uuid4())) is None
    finally:
        assert reporter.close()
    assert attempts == []


def test_begin_refuses_an_execution_id_the_center_would_not_accept(tmp_path, monkeypatch):
    """Only a canonical UUIDv4 names a run: anything else is not reported under a made-up id."""
    attempts = []
    reporter = _reporter(tmp_path, monkeypatch,
                         lambda request: attempts.append(request) or httpx.Response(200, json={}))
    try:
        workflow = _steps_workflow()
        for execution_id in (None, "not-a-uuid", str(uuid4()).replace("-", ""),
                             str(uuid_version_1())):
            assert reporter.begin(workflow, execution_id) is None
    finally:
        assert reporter.close()
    assert attempts == []


def uuid_version_1():
    """A v1 UUID: well formed, but not the v4 the center issues."""
    from uuid import uuid1

    return uuid1()


def test_the_delivery_memory_keeps_only_the_most_recent_runs(tmp_path, monkeypatch):
    """A long-lived host forgets old runs instead of growing its acknowledgement memory forever."""
    reporter = _reporter(tmp_path, monkeypatch, lambda request: httpx.Response(200, json={}))
    try:
        for index in range(2049):
            reporter._mark_delivery(f"run-{index}", True)
        assert "run-0" not in reporter._completed, "the oldest confirmed run was forgotten"
        assert len(reporter._completed) == 2048
        assert reporter._completed["run-2048"] is True
    finally:
        assert reporter.close()


def test_content_that_cannot_be_captured_degrades_the_run(tmp_path, monkeypatch):
    """One event whose content cannot be built marks the run degraded; the run still reports."""
    received = []
    reporter = _reporter(tmp_path, monkeypatch, _accepting_center(received))
    try:
        run = _run(reporter, str(uuid4()))

        def broken_content():
            raise ValueError("this content cannot be built")

        run.emit("task.progressed", {"step_ref": "s0"}, content=broken_content)
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 5)
    finally:
        assert reporter.close()

    finished = next(e for e in received if e["type"] == PREFIX + "execution.finished.v1")
    assert finished["data"] == {"outcome": "succeeded", "capture_status": "degraded"}


def test_events_of_a_quarantined_run_are_not_reported(tmp_path, monkeypatch):
    """A run already set aside as rejected is not rewritten or re-sent by the writer."""
    received = []
    reporter = _reporter(tmp_path, monkeypatch, _accepting_center(received))
    try:
        run_id = str(uuid4())
        (reporter._quarantined / run_id).mkdir(parents=True)
        run = _run(reporter, run_id)
        run.finish("succeeded")
        assert not reporter.await_delivery(run_id, 1)
    finally:
        assert reporter.close()
    assert received == [], "an event of a quarantined run reached the center"


def test_a_full_spool_marks_the_run_undelivered(tmp_path, monkeypatch):
    """Without room on disk the run cannot be reported; waiting for it must end, and say so."""
    attempts = []
    reporter = _reporter(tmp_path, monkeypatch,
                         lambda request: attempts.append(request) or httpx.Response(200, json={}))
    reporter._max_spool_bytes = 0  # no room at all, not even for the lifecycle events
    try:
        run = _run(reporter, str(uuid4()))
        run.finish("succeeded")
        assert not reporter.await_delivery(run.execution_id, 5)
    finally:
        assert reporter.close()
    assert attempts == []


def test_a_corrupt_spooled_event_costs_one_batch_not_the_sender(tmp_path, monkeypatch):
    """A single unreadable spooled file must not take the only thread every later run has."""
    received = []
    reporter = _reporter(tmp_path, monkeypatch, _accepting_center(received))
    try:
        folder = reporter._spool / str(uuid4())
        folder.mkdir()
        (folder / "0000000000000001.json").write_text("{not json", encoding="utf-8")

        run = _run(reporter, str(uuid4()))
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 10), "the sender survived the bad file"
    finally:
        assert reporter.close()
    assert {event["subject"] for event in received} == {run.execution_id}


def test_an_unavailable_spool_does_not_stop_the_sender(tmp_path, monkeypatch):
    """While the spool directory cannot be listed the sender waits; it never dies on it."""
    import time
    from loguru import logger

    messages = []
    handler = logger.add(lambda message: messages.append(str(message)), level="WARNING")
    received = []
    reporter = _reporter(tmp_path, monkeypatch, _accepting_center(received))
    spool = reporter._spool
    readable = Path.iterdir

    def iterdir(self):
        if self == spool:
            # The situation a permission error or a vanished mount produces on a host.
            raise OSError("the spool is unreadable")
        return readable(self)

    monkeypatch.setattr(Path, "iterdir", iterdir)
    try:
        deadline = time.monotonic() + 10
        while not any("spool is unavailable" in message for message in messages):
            assert time.monotonic() < deadline, messages
            time.sleep(0.05)
        monkeypatch.setattr(Path, "iterdir", readable)
        # The sender is still there: a run reported afterwards is delivered.
        run = _run(reporter, str(uuid4()))
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 10)
    finally:
        monkeypatch.setattr(Path, "iterdir", readable)
        logger.remove(handler)
        assert reporter.close()
    assert received


def test_a_spool_folder_holding_no_events_is_ignored(tmp_path, monkeypatch):
    """A run whose events were all acknowledged leaves nothing to send, not an empty batch."""
    received = []
    reporter = _reporter(tmp_path, monkeypatch, _accepting_center(received))
    try:
        (reporter._spool / "already-delivered").mkdir()
        run = _run(reporter, str(uuid4()))
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 5)
    finally:
        assert reporter.close()
    assert received and all(received), "the empty folder never produced a request"


def test_a_batch_that_never_reaches_the_center_is_retried(tmp_path, monkeypatch):
    """A center that cannot be reached is retried, and delivery is not claimed for the run."""
    attempts = []

    def unreachable(request):
        attempts.append(request)
        raise httpx.ConnectError("center unreachable", request=request)

    reporter = _reporter(tmp_path, monkeypatch, unreachable)
    try:
        run = _run(reporter, str(uuid4()))
        run.finish("succeeded")
        assert not reporter.await_delivery(run.execution_id, 1)
    finally:
        # The batch is still spooled, so the close is not a clean drain: that is the point.
        reporter.close()
    assert len(attempts) >= 2, "the unsent batch was retried"


def test_a_malformed_event_is_replaced_by_a_declared_gap(tmp_path, monkeypatch):
    """One event the center cannot parse is replaced by a gap, so the rest of the run gets through."""
    batches = []

    def center(request):
        events = _batch(request)
        batches.append(events)
        already_declared = any(
            event["type"] == PREFIX + "execution.gap.declared.v1" for event in events)
        ordinary = [index for index, event in enumerate(events)
                    if event["type"] not in LIFECYCLE_EVENTS]
        if ordinary and not already_declared:
            return httpx.Response(422, json={"code": "MALFORMED_EVENT", "event_index": ordinary[0]})
        return _ack(events, events[-1]["seq"])

    reporter = _reporter(tmp_path, monkeypatch, center)
    try:
        run = _run_with_steps(reporter)
        identity = {"step": "diagnose", "subtask_index": 0, "task_id": str(uuid4()), "agent": "A"}
        run.observe("task_request", identity)
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 10)
    finally:
        assert reporter.close()

    gaps = [event for batch in batches for event in batch
            if event["type"] == PREFIX + "execution.gap.declared.v1"]
    assert len(gaps) == 1
    assert gaps[0]["data"] == {"reason_code": "permanent_rejection"}
    assert gaps[0]["subject"] == run.execution_id
    # The gap takes the rejected event's place in the sequence, so no number is reused.
    assert gaps[0]["seq"] == "2"
    assert gaps[0]["id"] not in {event["id"] for batch in batches for event in batch
                                 if event["type"] != PREFIX + "execution.gap.declared.v1"}


def test_a_terminal_event_waits_for_the_confirmed_prefix(tmp_path, monkeypatch):
    """The run is handed to the center once, and only once its end is inside the confirmed prefix.

    A gap in what the center confirmed means the end of the run is not acknowledged yet: it stays
    spooled, and a batch that confirms nothing is retried instead of being dropped.
    """
    batches = []

    def center(request):
        events = _batch(request)
        batches.append(events)
        if len(batches) == 1:
            # All events arrived, but the center only confirms through the second sequence.
            return _ack(events, 2)
        if len(batches) == 2:
            # A stale prefix that does not even cover this batch's first event.
            return _ack(events, int(events[0]["seq"]) - 1)
        return _ack(events, events[-1]["seq"])

    reporter = _reporter(tmp_path, monkeypatch, center)
    try:
        run = _run_with_steps(reporter)
        identity = {"step": "diagnose", "subtask_index": 0, "task_id": str(uuid4()), "agent": "A"}
        run.observe("task_request", identity)
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 15)
    finally:
        assert reporter.close()

    # The terminal event was only ever sent again while it was outside the confirmed prefix.
    finished = [(index, event) for index, batch in enumerate(batches) for event in batch
                if event["type"] == PREFIX + "execution.finished.v1"]
    assert len(finished) >= 2
    assert batches[-1][-1]["type"] == PREFIX + "execution.finished.v1"


def test_an_event_that_cannot_be_translated_degrades_the_run(tmp_path, monkeypatch):
    """One unreadable engine event costs its own report, never the execution."""
    received = []
    reporter = _reporter(tmp_path, monkeypatch, _accepting_center(received))
    try:
        run = _run_with_steps(reporter)
        run.observe("task_request", None)  # no event data at all
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 5)
    finally:
        assert reporter.close()

    finished = next(e for e in received if e["type"] == PREFIX + "execution.finished.v1")
    assert finished["data"]["capture_status"] == "degraded"


def test_step_events_are_reported_as_step_started_and_finished(tmp_path, monkeypatch):
    """A step's start and its end are reported per step, and an error ends it as failed."""
    received = []
    reporter = _reporter(tmp_path, monkeypatch, _accepting_center(received))
    try:
        run = _run_with_steps(reporter)
        run.observe("step_start", {"step": "diagnose"})
        run.observe("step_complete", {"step": "diagnose"})
        run.observe("error", {"step": "merge", "error": "merge failed"})
        run.finish("failed")
        assert reporter.await_delivery(run.execution_id, 5)
    finally:
        assert reporter.close()

    steps = [event["data"] for event in received
             if event["type"] in {PREFIX + "step.started.v1", PREFIX + "step.finished.v1"}]
    assert steps == [
        {"step_ref": "s0"},
        {"step_ref": "s0", "outcome": "succeeded"},
        {"step_ref": "s1", "outcome": "failed"},
    ]


def test_a_phase_label_is_reported_without_a_summary(tmp_path, monkeypatch):
    """When no content is captured, a phase event still tells the center where the task is."""
    received = []
    reporter = _reporter(tmp_path, monkeypatch, _accepting_center(received))
    try:
        run = _run_with_steps(reporter)
        identity = {"step": "diagnose", "subtask_index": 0, "task_id": str(uuid4()), "agent": "A"}
        run.observe("task_request", identity)
        # A request the capture policy cannot read, so only the phase label is reported.
        run.observe("agent_request", {**identity, "content": "not message content"})
        run.finish("succeeded")
        assert reporter.await_delivery(run.execution_id, 5)
    finally:
        assert reporter.close()

    progress = [event["data"] for event in received
                if event["type"] == PREFIX + "task.progressed.v1"]
    assert len(progress) == 1
    assert progress[0]["interaction"] == {"kind": "agent_call", "phase": "sent"}
    assert "summary" not in progress[0]


def test_a_failed_task_summary_names_its_error(tmp_path, monkeypatch):
    """A failure an operator has to read: the task's error and code are part of its summary."""
    received = []
    reporter = _reporter(tmp_path, monkeypatch, _accepting_center(received), capture=EVERYTHING)
    try:
        run = _run_with_steps(reporter)
        identity = {"step": "diagnose", "subtask_index": 0, "task_id": str(uuid4()), "agent": "A"}
        run.observe("task_request", identity)
        run.observe("task_response", {
            **identity, "status": "failed", "error": "agent timed out", "errorCode": "E_TIMEOUT",
        })
        run.finish("failed")
        assert reporter.await_delivery(run.execution_id, 5)
    finally:
        assert reporter.close()

    finished = next(e for e in received if e["type"] == PREFIX + "task.finished.v1")
    assert finished["data"]["outcome"] == "failed"
    assert finished["data"]["result"]["summary"] == (
        "agent: A\nerror: agent timed out\nerrorCode: E_TIMEOUT"
    )


def test_a_closed_session_offers_no_reporter(tmp_path, monkeypatch):
    """Closing a session refuses every later PSOP, and closing twice is a no-op."""
    base = ENDPOINT.rsplit("/api/v1/", 1)[0]
    reporting = CenterExecutionReporting(base, "token-value", spool=tmp_path)
    workflow = _reporting_identity()
    assert reporting.for_psop(workflow) is not None

    reporting.close()

    assert reporting.for_psop(workflow) is None
    assert not reporting.is_enabled()
    reporting.close()  # idempotent: nothing to release a second time


def test_the_credential_contract_cannot_be_answered_silently():
    """The adapter must be given something that authenticates: it never sends an empty header set."""
    credential = _Credential()
    with pytest.raises(NotImplementedError):
        credential.headers()
    with pytest.raises(NotImplementedError):
        credential.refused({"Authorization": "Bearer sent"})


def test_an_async_provider_cannot_be_asked_without_the_hosts_event_loop():
    """A provider that only answers on a loop is not guessed at from the sender thread."""
    with pytest.raises(RuntimeError, match="needs the host's event loop"):
        _on_host_loop(lambda: None, None)


def test_a_provider_that_cannot_drop_a_refused_credential_stops_the_batch():
    """A provider that fails while invalidating cannot be retried: the retry would reuse a refusal."""
    class Provider:
        def invalidate(self, endpoint, sent):
            raise ValueError("this provider cannot forget a token")

    credential = _ProviderCredential(Provider(), ENDPOINT, None)

    with pytest.raises(RuntimeError, match="could not refresh its credentials"):
        credential.refused({"Authorization": "Bearer refused"})


@pytest.mark.parametrize("problem", [
    # An event index that is not an index at all.
    {"code": "MALFORMED_EVENT", "event_index": "1"},
    # An index past the batch: nothing to replace.
    {"code": "MALFORMED_EVENT", "event_index": 99},
    # A lifecycle event is never replaced: a run cannot start or end with a gap.
    {"code": "MALFORMED_EVENT", "event_index": 0},
])
def test_a_gap_is_only_declared_for_an_ordinary_event_the_center_named(tmp_path, monkeypatch, problem):
    """When the center's rejection cannot be turned into a gap declaration, the batch is retried."""
    attempts = []

    def center(request):
        attempts.append(_batch(request))
        return httpx.Response(422, json=problem)

    reporter = _reporter(tmp_path, monkeypatch, center)
    try:
        run = _run_with_steps(reporter)
        identity = {"step": "diagnose", "subtask_index": 0, "task_id": str(uuid4()), "agent": "A"}
        run.observe("task_request", identity)
        run.finish("succeeded")
        assert not reporter.await_delivery(run.execution_id, 1)
    finally:
        reporter.close()

    assert len(attempts) >= 2, "a rejection that cannot be declared as a gap is retried"
    declared = [event for batch in attempts for event in batch
                if event["type"] == PREFIX + "execution.gap.declared.v1"]
    assert declared == []



def test_reporter_finishes_once_and_ignores_events_after_the_terminal(tmp_path, monkeypatch):
    received = []

    def center(request):
        events = _batch(request)
        received.extend(events)
        return _ack(events, events[-1]["seq"])

    reporter = _reporter(tmp_path, monkeypatch, center)
    try:
        run = reporter.begin(_steps_workflow(), str(uuid4()))
        run.finish("succeeded")
        run.observe("step_start", {"step": "diagnose"})
        run.finish("failed")
        assert reporter.await_delivery(run.execution_id, 5)
    finally:
        assert reporter.close()

    assert [event["type"] for event in received] == [
        PREFIX + "execution.started.v1",
        PREFIX + "execution.finished.v1",
    ]
    assert received[-1]["data"]["outcome"] == "succeeded"


def test_reporter_renders_structured_terminal_artifact_like_java(tmp_path, monkeypatch):
    from a2a.types import Part
    from google.protobuf.struct_pb2 import Value

    from workflow_engine import ReceivedArtifact, ReceivedMessage

    received = []

    def center(request):
        events = _batch(request)
        received.extend(events)
        return _ack(events, events[-1]["seq"])

    report = _reporter(tmp_path, monkeypatch, center, capture=ContentCapture.summaries())
    payload = Value()
    payload.struct_value.update({"diagnosis": "firmware fault"})
    evidence = ReceivedMessage(artifacts=(ReceivedArtifact(
        artifact_id="diagnosis", parts=(Part(data=payload),),
    ),))
    try:
        run = report.begin(_steps_workflow(), str(uuid4()))
        identity = {"step": "diagnose", "subtask_index": 0, "task_id": "task-1", "agent": "worker"}
        run.observe("task_request", identity)
        run.observe("agent_response", {**identity, "received_messages": (evidence,)})
        run.observe("task_response", {**identity, "status": "success"})
        run.finish("succeeded")
        assert report.await_delivery(run.execution_id, 5)
    finally:
        assert report.close()

    progress = next(event["data"] for event in received if event["type"] == PREFIX + "task.progressed.v1")
    finished = next(event["data"] for event in received if event["type"] == PREFIX + "task.finished.v1")
    assert json.loads(progress["summary"]) == {"diagnosis": "firmware fault"}
    assert "firmware fault" in finished["result"]["summary"]
    assert "outputs" not in finished["result"]



def test_reporting_package_preserves_existing_imports():
    import workflow_engine
    from workflow_engine import observation
    from workflow_engine import observation_content, observation_spool
    from workflow_engine.observation import content, spool

    assert workflow_engine.ExecutionReporter is observation.ExecutionReporter
    assert workflow_engine.CenterExecutionReporting is observation.CenterExecutionReporting
    assert observation.ContentCapture is content.ContentCapture is observation_content.ContentCapture
    assert spool.SpoolInUseError is observation_spool.SpoolInUseError
    assert spool.SpoolLease is observation_spool.SpoolLease


def test_observation_transport_replacement_reaches_the_sender(tmp_path, monkeypatch):
    from workflow_engine import observation

    opened = Event()

    def open_client(**kwargs):
        opened.set()
        return httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(503)), **kwargs)

    monkeypatch.setattr(observation, "httpx", SimpleNamespace(Client=open_client, URL=httpx.URL))
    reporter = ExecutionReporter(ENDPOINT, "synthetic-token", SOURCE, tmp_path)
    try:
        assert opened.wait(3)
    finally:
        reporter.close()
