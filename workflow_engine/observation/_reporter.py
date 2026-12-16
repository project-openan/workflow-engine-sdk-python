# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# SPDX-License-Identifier: Apache-2.0

"""Opt-in CloudEvents reporting for Python workflow hosts."""

from collections import OrderedDict
from collections.abc import Callable, Iterable
from hashlib import sha256
import json
import os
from pathlib import Path
from queue import Empty, Full, Queue
import re
from ssl import SSLContext
from threading import Condition, Event, Lock, Thread
import time
from uuid import UUID, uuid4

import httpx
from loguru import logger

from workflow_engine.core.models import Workflow
from workflow_engine.registry.http_auth import HttpHeaderProvider, OrchestrationAccountAuth, service_base_url

from ._credentials import (
    _Credential, _TokenCredential, _credential_for, _host_loop,
)
from ._delivery import (
    FINAL_CONFLICTS, _Batch, _NOT_SENT, _body, _retry_after, _valid_ack, post_batch,
)
from ._events import LIFECYCLE_EVENTS, PREFIX, RUN_BOUNDARY_EVENTS, _Run
from .content import ContentCapture
from .spool import SpoolLease, persist_event


EVENTS_PATH = "/api/v1/execution-events"
#: Relocates the default spool root.
SPOOL_VARIABLE = "OPENAN_EXECUTION_SPOOL"
#: Gives one host process its own spool under the default root.
INSTANCE_VARIABLE = "OPENAN_EXECUTION_INSTANCE"
RECEIVE_WINDOW = 1024
# Queue slots kept free for a run's two lifecycle events, which it can never be reported without.
LIFECYCLE_RESERVE = 64


def default_spool() -> Path:
    """The spool root a host gets without configuring one.

    ``OPENAN_EXECUTION_SPOOL`` relocates it, and ``OPENAN_EXECUTION_INSTANCE`` gives one host
    process its own directory under it. Two processes reporting as the same center account share
    one reporting identity, so by default they would share one spool and the second would find it
    already owned; the instance name separates them and, unlike a random suffix, survives restarts
    so that instance replays what it still owes the center.
    """
    configured = os.environ.get(SPOOL_VARIABLE)
    root = Path(configured) if configured else Path.home() / ".openan" / "execution-events"
    instance = os.environ.get(INSTANCE_VARIABLE)
    return root / instance if instance else root


class ExecutionReporter:
    """Own the reporter for the lifetime of a host, with a persistent spool directory.

    This is the entry for a host that reports under an independently issued source. A host that
    reaches the center with its own account or token builds :class:`CenterExecutionReporting`
    instead: the center names the reporting identity in the PSOP response, so nothing beyond the
    address and the credential has to be configured.

    Args:
        endpoint: The center's execution-events URL.
        token: A host token, or a callable that returns the current one.
        source: The reporting identity (``urn:openan:host:...``) this host reports as.
        spool: Root of the durable event queue; defaults to :func:`default_spool`. One
            directory belongs to one host process: sharing it makes two hosts replay each
            other's pending events.
        verify: Whether to verify the center's TLS certificate.
        capture: What task content to keep (:class:`ContentCapture`). Defaults to status only.
        max_spool_bytes: Ceiling on the queue's size on disk.
        output_keys, content_chars: Shorthands for the two halves of a capture policy.

    Raises:
        ValueError: If ``endpoint`` is not HTTPS outside localhost.
    """

    #: Queue slots, shared by every run this reporter serves.
    QUEUE_CAPACITY = 2048
    #: Default ceiling on the queue's size on disk.
    DEFAULT_MAX_SPOOL_BYTES = 256 * 1024 * 1024

    def __init__(
        self,
        endpoint: str | httpx.URL,
        token: str | Callable[[], str] | _Credential,
        source: str,
        spool: str | Path | None = None,
        *,
        verify: bool | str | SSLContext = True,
        capture: ContentCapture | None = None,
        max_spool_bytes: int = DEFAULT_MAX_SPOOL_BYTES,
        output_keys: Iterable[str] | None = (),
        content_chars: int = 0,
    ) -> None:
        url = httpx.URL(endpoint)
        if url.scheme != "https" and not (url.scheme == "http" and url.host in {"localhost", "127.0.0.1", "::1"}):
            raise ValueError("The execution reporter requires HTTPS outside localhost")
        self._endpoint = str(url)
        # A host token is the public form; a session hands in the credential built for its provider.
        self._credential = token if isinstance(token, _Credential) else _TokenCredential(token)
        self._source = source
        namespace = sha256(f"{source}\0{self._endpoint}".encode()).hexdigest()[:24]
        self._spool = (default_spool() if spool is None else Path(spool)) / namespace
        self._spool.mkdir(parents=True, exist_ok=True)
        self._disk_lock = Lock()
        self._max_spool_bytes = max_spool_bytes
        self._verify = verify
        self._capture = capture if capture is not None else ContentCapture(content_chars, output_keys)
        self._queue = Queue(maxsize=self.QUEUE_CAPACITY)
        self._state = Condition()
        self._completed = OrderedDict()
        self._quarantined = self._spool / "rejected"
        self._closing = Event()
        self._stop_sender = Event()
        self._sender_finished = Event()
        self._outbox_empty = Event()
        self._writer = Thread(target=self._run_worker, args=(self._write,),
                              name="execution-event-spool", daemon=True)
        self._sender = Thread(target=self._run_worker, args=(self._send,), kwargs={"sender": True},
                              name="execution-event-http", daemon=True)
        self._lease = SpoolLease(self._spool)
        self._active_workers = 2
        try:
            self._spool_bytes = sum(path.stat().st_size for path in self._spool.glob("*/*.json"))
            self._update_outbox_status()
            self._writer.start()
            self._sender.start()
        except BaseException:
            self._closing.set()
            self._stop_sender.set()
            for worker in (self._writer, self._sender):
                if worker.ident is None:
                    self._worker_stopped(sender=worker is self._sender)
            raise

    def _run_worker(self, work, *, sender=False):
        try:
            work()
        finally:
            self._worker_stopped(sender=sender)

    def _worker_stopped(self, *, sender):
        with self._state:
            if sender:
                self._sender_finished.set()
                self._state.notify_all()
            self._active_workers -= 1
            last_worker = self._active_workers == 0
        if last_worker:
            self._lease.close()

    def begin(
        self,
        workflow: Workflow,
        execution_id: str,
        *,
        business_ref: str | None = None,
        traceparent: str | None = None,
        tracestate: str | None = None,
    ) -> _Run | None:
        if not workflow.revision or not re.fullmatch(r"[0-9a-f]{64}", workflow.revision):
            logger.warning("Execution reporting skipped because the PSOP revision is unavailable")
            return None
        try:
            identifier = UUID(execution_id)
        except (TypeError, ValueError, AttributeError):
            identifier = None
        if not identifier or identifier.version != 4 or str(identifier) != execution_id:
            logger.warning("Execution reporting skipped because the execution ID is invalid")
            return None
        tracing = traceparent if traceparent and re.fullmatch(
            r"00-(?!0{32})[0-9a-f]{32}-(?!0{16})[0-9a-f]{16}-[0-9a-f]{2}", traceparent
        ) else None
        tracing_fields = {"traceparent": tracing} if tracing else {}
        if tracing and isinstance(tracestate, str) and re.fullmatch(r"[ -~]{1,512}", tracestate):
            tracing_fields["tracestate"] = tracestate
        session = _Run(
            workflow, execution_id, tracing_fields, source=self._source,
            capture=self._capture, enqueue=self._enqueue,
        )
        data = {"psop_id": workflow.id, "psop_revision": workflow.revision}
        if isinstance(business_ref, str) and 0 < len(business_ref) <= 128:
            data["business_ref"] = business_ref
        session.emit("execution.started", data)
        return session

    def _enqueue(self, run, event, content):
        boundary = event["type"] in RUN_BOUNDARY_EVENTS
        with self._state:
            try:
                crowded = self._queue.maxsize - self._queue.qsize() <= LIFECYCLE_RESERVE
                if self._closing.is_set() or (not boundary and crowded):
                    raise Full
                self._queue.put_nowait((run, event, content))
            except Full:
                if boundary:
                    self._mark_delivery(run.execution_id, False)
                logger.warning("Execution reporter queue is full or closed")
                return False
        return True

    def await_delivery(self, execution_id: str, timeout: float) -> bool:
        """Wait for the center's acknowledgement of this execution's complete sequence."""
        deadline = time.monotonic() + max(0, timeout)
        with self._state:
            self._state.wait_for(
                lambda: execution_id in self._completed or self._sender_finished.is_set(),
                timeout=max(0, deadline - time.monotonic()),
            )
            return self._completed.get(execution_id, False)

    def close(
        self, timeout: float = 7, *,
        persist_timeout: float | None = None,
        delivery_timeout: float | None = None,
        shutdown_timeout: float | None = None,
    ) -> bool:
        """Request shutdown and report whether the pending queue drained within the budget.

        By default all stages share ``timeout``. An explicit stage timeout gives that stage
        its own budget. A writer timeout skips delivery waiting, but the writer continues
        processing accepted events. Only events committed to disk can replay after process exit.
        """
        deadline = time.monotonic() + max(0, timeout)

        def budget(stage_timeout):
            return max(0, deadline - time.monotonic()) if stage_timeout is None else max(0, stage_timeout)

        with self._state:
            self._closing.set()
        persisted = self.wait_persisted(budget(persist_timeout))
        with self._state:
            if persisted:
                self._state.wait_for(
                    lambda: (self._outbox_empty.is_set() or self._sender_finished.is_set()
                             or self._stop_sender.is_set()),
                    timeout=budget(delivery_timeout),
                )
            drained = persisted and self._outbox_empty.is_set()
            self._stop_sender.set()
            self._state.notify_all()
        self.wait_closed(budget(shutdown_timeout))
        return drained

    def wait_persisted(self, timeout: float | None = None) -> bool:
        """After requesting shutdown, wait for the writer to process its accepted queue."""
        self._writer.join(None if timeout is None else max(0, timeout))
        return not self._writer.is_alive()

    def wait_closed(self, timeout: float | None = None) -> bool:
        """Wait for both workers to exit and release the spool lease after shutdown."""
        deadline = None if timeout is None else time.monotonic() + max(0, timeout)
        for worker in (self._writer, self._sender):
            worker.join(None if deadline is None else max(0, deadline - time.monotonic()))
        return not self._writer.is_alive() and not self._sender.is_alive()

    def _update_outbox_status(self):
        if self._spool_bytes == 0:
            self._outbox_empty.set()
        else:
            self._outbox_empty.clear()

    def _mark_delivery(self, execution_id, confirmed):
        with self._state:
            self._completed[execution_id] = confirmed
            self._completed.move_to_end(execution_id)
            if len(self._completed) > 2048:
                self._completed.popitem(last=False)
            self._state.notify_all()

    def _write(self):
        while not self._closing.is_set() or not self._queue.empty():
            try:
                run, event, content = self._queue.get(timeout=.2)
            except Empty:
                continue
            if content is not None:
                try:
                    event["data"].update(content())
                except Exception:  # noqa: BLE001 -- one event's content is not worth the run
                    run.degraded = True
                    logger.warning("Execution observation could not capture this event's content")
            try:
                if (self._quarantined / event["subject"]).exists():
                    continue
                folder = self._spool / event["subject"]
                path = folder / f"{int(event['seq']):016d}.json"
                if run.degraded and event["type"] == PREFIX + "execution.finished.v1":
                    event["data"]["capture_status"] = "degraded"
                self._persist(path, event)
            except (OSError, TypeError, ValueError):
                run.degraded = True
                if event["type"] in (PREFIX + "execution.started.v1", PREFIX + "execution.finished.v1"):
                    self._mark_delivery(event["subject"], False)
                logger.warning("Could not persist workflow observation event")
            finally:
                self._queue.task_done()

    def _persist(self, path, event, *, replace=True):
        """Write one event to the spool atomically; return False if it must not be written.

        Lifecycle events may use the whole quota, so that a full disk never loses the start or
        the end of a run; ordinary events can only use the non-reserved share.
        """
        content = self._capture.encode(event)
        with self._disk_lock:
            self._spool_bytes, written = persist_event(
                path, event, content, self._quarantined, self._spool_bytes,
                self._max_spool_bytes, replace=replace,
            )
            self._update_outbox_status()
            return written

    def _acknowledge(self, paths):
        if not paths:
            return
        with self._disk_lock:
            for path in paths:
                if path.exists():
                    size = path.stat().st_size
                    path.unlink()
                    self._spool_bytes -= size
            try:
                paths[0].parent.rmdir()
            except OSError:
                pass
            self._update_outbox_status()

    def _set_aside(self, folder, code):
        """Stop reporting a run the center will never accept; keep its events for inspection."""
        with self._disk_lock:
            self._quarantined.mkdir(exist_ok=True)
            # Keep the rejected batch for inspection outside the active outbox.
            size = sum(path.stat().st_size for path in folder.glob("*.json"))
            folder.rename(self._quarantined / folder.name)
            self._spool_bytes -= size
            self._update_outbox_status()
        self._mark_delivery(folder.name, False)
        logger.warning("Execution {} was set aside as rejected ({}); its pending observations are "
                       "kept under {}", folder.name, code, self._quarantined)

    def _send(self):
        failures = {}
        # Resolve the package binding at sender startup so a scoped replacement
        # does not have to patch the global HTTP client used by the rest of the SDK.
        from . import httpx as transport

        with transport.Client(verify=self._verify, timeout=5, follow_redirects=False) as client:
            while not self._stop_sender.is_set():
                try:
                    for folder in sorted(self._spool.iterdir()):
                        if self._stop_sender.is_set():
                            break
                        if (folder == self._quarantined or not folder.is_dir()
                                or failures.get(folder, (0, 0))[0] > time.monotonic()):
                            continue
                        try:
                            delay = self._send_batch(client, folder)
                        except RuntimeError as error:
                            # A failed account renewal must stop this batch, never the sender
                            # thread: every later run would otherwise be lost without a trace.
                            # It is usually transient, so it backs off like any other failure.
                            delay = 1
                            logger.warning("Execution reporting could not authenticate ({})", error)
                        except (OSError, ValueError, TypeError):
                            delay = 1
                            logger.warning("Execution observation batch is temporarily unavailable")
                        except Exception as error:  # noqa: BLE001 -- keep the sender alive
                            # Anything a host's credential or a spooled event raises (KeyError from
                            # os.environ, AttributeError from a custom provider) must cost this
                            # batch, not the sender: it is the only thread every later run has.
                            delay = 1
                            logger.warning(
                                "Execution reporting failed for {} ({}); retrying later",
                                folder.name, type(error).__name__)
                        if delay is None:
                            failures.pop(folder, None)
                        else:
                            backoff = max(delay, min(30, 2 * failures.get(folder, (0, .5))[1]))
                            failures[folder] = (time.monotonic() + backoff, backoff)
                except (OSError, ValueError, TypeError):
                    logger.warning("Execution observation spool is unavailable")
                self._stop_sender.wait(.2)

    def _send_batch(self, client, folder):
        """Send one run's oldest events; return the retry delay in seconds, or None when done."""
        batch = _Batch.load(folder)
        if not batch.events:
            return None
        response = post_batch(client, self._endpoint, self._credential, batch)
        if response is _NOT_SENT:
            return 1
        # One parse serves both paths: the acknowledgement on success, the problem document
        # (which names its reason in ``code``) on refusal.
        body = _body(response)
        if response.status_code == 200:
            return self._accept(folder, batch, body)
        code = body.get("code")
        if response.status_code == 409 and code == "SEQUENCE_WINDOW":
            return None if self._record_missing(
                folder, batch.events[0], body, int(body.get("contiguous_through"))) else 1
        if code in FINAL_CONFLICTS:
            # No retry can make the center accept this run. Set it aside once, with the reason.
            self._set_aside(folder, code)
            return None
        if response.status_code in (413, 422) and self._declare_gap(folder, batch, body):
            return None
        # Everything else is retried later; name the reason so a host maintainer can act on it.
        logger.warning("The center refused a workflow observation batch ({} execution={} status={} code={})",
                       len(batch.events), batch.execution_id, response.status_code, code or "none")
        # Credentials and permissions are a host configuration problem: back off, but do not spin.
        return 30 if response.status_code in (401, 403) else _retry_after(response)

    def _accept(self, folder, batch, ack):
        """Apply the centre's acknowledgement to the spool; return the retry delay or None."""
        if not _valid_ack(ack, batch):
            return 1
        contiguous = int(ack.get("contiguous_through"))
        acknowledged, terminal_confirmed = [], False
        for path, event in zip(batch.paths, batch.events):
            # Keep the terminal event and its stable ID until the center confirms the complete prefix.
            if event["type"] == PREFIX + "execution.finished.v1":
                if int(event["seq"]) > contiguous:
                    continue
                terminal_confirmed = True
            acknowledged.append(path)
        self._record_missing(folder, batch.events[0], ack, contiguous)
        self._acknowledge(acknowledged)
        if terminal_confirmed:
            self._mark_delivery(batch.execution_id, True)
        else:
            with self._state:
                self._state.notify_all()
        if not acknowledged and contiguous < int(batch.events[0]["seq"]):
            return 1
        if terminal_confirmed:
            logger.info("Execution reporting confirmed by the center, execution_id={}",
                        batch.execution_id)
        return None

    def _declare_gap(self, folder, batch, problem):
        """Replace the one event the center rejected as malformed by a declared gap.

        A malformed event can never be accepted; declaring the gap lets the rest of the run
        through. Lifecycle events are never replaced. Returns whether a gap was declared.
        """
        index = problem.get("event_index")
        if type(index) is not int or not 0 <= index < len(batch.events):
            return False
        bad = batch.events[index]
        if bad["type"] in LIFECYCLE_EVENTS:
            return False
        gap = bad | {"id": str(uuid4()), "type": PREFIX + "execution.gap.declared.v1",
                     "data": {"reason_code": "permanent_rejection"}}
        self._persist(batch.paths[index], gap)
        logger.warning("A workflow event the center rejected ({} seq={}) was replaced "
                       "in the spool by a gap declaration", problem.get("code"), bad.get("seq"))
        return True

    def _record_missing(self, folder, example, ack, contiguous):
        written = 0
        for low, high in ack.get("missing_ranges", [])[:100]:
            low, high = int(low), int(high)
            for seq in range(max(2, contiguous + 1, low), min(high, contiguous + RECEIVE_WINDOW) + 1):
                path = folder / f"{seq:016d}.json"
                gap = example | {
                    "id": str(uuid4()), "seq": str(seq), "type": PREFIX + "execution.gap.declared.v1",
                    "data": {"reason_code": "spool_loss"},
                }
                written += self._persist(path, gap, replace=False)
        return written


class CenterExecutionReporting:
    """Execution reporting for one center connection, shared by every run of a host.

    Mirrors the Java SDK's class of the same name, and is the entry a host uses when it already
    reaches the center: build it once from the center address and that credential -- an account
    session, a bearer token, or any :class:`HttpHeaderProvider` -- ask it for the reporter a loaded
    PSOP authorizes, and close it when the host shuts down. One reporter serves the whole session,
    so a host running many workflows keeps one durable queue and one pair of threads.

    The address and the credential are one connection. An account session is refused for a center
    other than the one it belongs to, and a provider is always asked for headers bound to this
    endpoint, so no credential is ever sent where it was not issued. The center names the
    reporting identity in the PSOP response, so nothing else has to be configured. A host that
    reports under an independently issued source builds :class:`ExecutionReporter` directly.

    Args:
        base_url: The center's base URL, the same one the credential reaches.
        auth: What authenticates the host to that center.
        verify: Whether to verify the center's TLS certificate.
        spool: Root of the durable event queue; defaults to :func:`default_spool`.
        capture: What task content to keep; defaults to :meth:`ContentCapture.summaries`.

    Raises:
        ValueError: If ``base_url`` is not a valid HTTP(S) base URL, or ``auth`` is an account
            session that belongs to another center.
    """

    def __init__(
        self,
        base_url: str,
        auth: str | HttpHeaderProvider,
        *,
        verify: bool | str | SSLContext = True,
        spool: str | Path | None = None,
        capture: ContentCapture | None = None,
    ) -> None:
        self._endpoint = service_base_url(base_url) + EVENTS_PATH
        if isinstance(auth, OrchestrationAccountAuth):
            # Refuse the mismatch here, before anything could carry the account's token there.
            auth.check_scope(self._endpoint)
        self._auth = auth
        self._verify = verify
        self._spool = spool
        self._capture = capture
        self._reporter = None
        self._source = None
        self._closed = False
        self._lock = Lock()
        self._loop = _host_loop()

    def for_psop(self, workflow: Workflow) -> ExecutionReporter | None:
        """Bind a reporter to an authorized PSOP, or return ``None`` if unavailable."""
        source = getattr(workflow, "reporting_source", None)
        if source is None or not getattr(workflow, "revision", None):
            logger.info("Execution reporting is off: the center did not offer a reporting "
                        "identity for this PSOP")
            return None
        if not isinstance(source, str) or not re.fullmatch(r"urn:openan:host:identity-[0-9a-f]{64}", source):
            logger.warning("The center returned an invalid execution reporting source")
            return None
        with self._lock:
            if self._closed:
                logger.info("Execution reporting is off: this reporting session is closed")
                return None
            if self._reporter is not None:
                if self._source == source:
                    return self._reporter
                logger.warning("The center reporting identity changed during the host session")
                return None
            try:
                self._reporter = ExecutionReporter(
                    self._endpoint,
                    _credential_for(self._auth, self._endpoint, _host_loop() or self._loop, self._verify),
                    source,
                    self._spool,
                    verify=self._verify,
                    capture=self._capture if self._capture is not None else ContentCapture.summaries(),
                )
            except (OSError, RuntimeError, ValueError) as error:
                logger.warning("Execution reporting unavailable: {}. The workflow can continue.",
                               type(error).__name__)
                return None
            self._source = source
            logger.info("Execution reporting enabled: endpoint={} source={}", self._endpoint, source)
            return self._reporter

    def active_reporter(self) -> ExecutionReporter | None:
        """Return the shared reporter, if authorized and the session is open."""
        with self._lock:
            return None if self._closed else self._reporter

    def is_enabled(self) -> bool:
        """Whether this session reports its runs."""
        return self.active_reporter() is not None

    def close(
        self, timeout: float = 7, *,
        persist_timeout: float | None = None,
        delivery_timeout: float | None = None,
        shutdown_timeout: float | None = None,
    ) -> None:
        """Request reporter shutdown. Use :meth:`wait_closed` to confirm lease release."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            reporter = self._reporter
            self._source = None
        if reporter is not None:
            reporter.close(timeout, persist_timeout=persist_timeout,
                           delivery_timeout=delivery_timeout, shutdown_timeout=shutdown_timeout)

    def wait_persisted(self, timeout: float | None = None) -> bool:
        """Wait for the writer after this session has requested shutdown."""
        with self._lock:
            if not self._closed:
                return False
            reporter = self._reporter
        return reporter is None or reporter.wait_persisted(timeout)

    def wait_closed(self, timeout: float | None = None) -> bool:
        """Wait for this session's reporter to stop and release its spool lease."""
        with self._lock:
            if not self._closed:
                return False
            reporter = self._reporter
        return reporter is None or reporter.wait_closed(timeout)
