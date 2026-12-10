# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# SPDX-License-Identifier: Apache-2.0

"""Translate one workflow execution into replayable CloudEvents."""

from datetime import datetime, timezone
from uuid import uuid4

from loguru import logger

from workflow_engine.core.models import MessageContent
from .content import response_text, text_of


PREFIX = "dev.openan.workflow."
RUN_BOUNDARY_EVENTS = frozenset(PREFIX + name + ".v1" for name in (
    "execution.started", "execution.finished",
))
LIFECYCLE_EVENTS = RUN_BOUNDARY_EVENTS | {PREFIX + "execution.gap.declared.v1"}
MAX_REPLY_FRAGMENTS = 64
# How an engine task's end maps onto the reported outcome; anything else is a failure.
TASK_OUTCOMES = {"success": "succeeded", "cancelled": "cancelled"}

INTERACTIONS = {
    "negotiation_request": ("negotiation", "requested"),
    "negotiation_resolved": ("negotiation", "resolved"),
    "negotiation_failed": ("negotiation", "failed"),
    "agent_request": ("agent_call", "sent"),
    "agent_response": ("agent_call", "received"),
}
# Events that carry an agent's own answer text. They are reported as progress with a summary
# but without an interaction label: the phase is not what an operator needs to read.
CONTENT_EVENTS = frozenset({"agent_status_update", "agent_artifact_update", "agent_message_event"})


class _Run:
    """One execution's events, translated from engine events to the center's CloudEvents.

    Holds the run's step and task identity and the content gathered so far; delivery itself
    belongs to the enclosing reporter.
    """

    def __init__(self, workflow, execution_id, tracing, *, source, capture, enqueue):
        self._source = source
        self._enqueue = enqueue
        self.execution_id = execution_id
        self.tracing = tracing
        self.capture = capture
        self.steps = {step.name: f"s{i}" for i, step in enumerate(workflow.steps)}
        self.tasks = {}
        self.sequence = 0
        self._terminal = False
        self.degraded = False
        # Both agent/task directions are learned from task_request: streaming answers later
        # arrive on status/artifact events that carry the agent name but no logical task id.
        self.task_agent = {}
        self.agent_tasks = {}
        self.task_text = {}
        self.task_chars = {}
        self.agent_replies = {}

    def emit(self, kind, data, content=None):
        """Queue one event for the writer thread.

        ``content`` computes the expensive part of the payload -- walking outputs, redacting
        values, joining and truncating text -- and runs on the writer thread. Reporting never
        spends the execution's time on content that may not even be sent.

        Lifecycle events always find queue room; any other event is dropped, and the run marked
        degraded, when only the reserve is left.
        """
        event = {
            "specversion": "1.0", "id": str(uuid4()), "source": self._source,
            "type": PREFIX + kind + ".v1", "subject": self.execution_id,
            "time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "datacontenttype": "application/json", "seq": str(self.sequence + 1), "data": data,
        }
        event.update(self.tracing)
        if self._enqueue(self, event, content):
            self.sequence += 1
        else:
            self.degraded = True

    def observe(self, kind, data):
        """Translate one engine event into the center's vocabulary for this run.

        An event that cannot be translated costs its own report, never the run: the run is marked
        degraded here, where that state is kept, and the execution is not involved.
        """
        if self._terminal:
            return
        try:
            self._translate(kind, data)
        except Exception:  # noqa: BLE001 -- one event's report is not worth the run's
            self.degraded = True
            logger.warning("Workflow observation could not capture an event")

    def _translate(self, kind, data):
        step = self.steps.get(data.get("step"))
        if step and kind in ("step_start", "step_complete", "error"):
            if kind == "step_start":
                self.emit("step.started", {"step_ref": step})
            else:
                self.emit("step.finished", {"step_ref": step, "outcome": "failed" if kind == "error" else "succeeded"})
            return
        agent = data.get("agent")
        if kind == "task_request" and step and data.get("task_id"):
            task = {"step_ref": step, "task_ref": f"{step}/t{data['subtask_index']}",
                    "task_id": data["task_id"], "attempt": 1}
            self.tasks[task["task_id"]] = task
            if agent:
                self.task_agent[task["task_id"]] = agent
                self.agent_tasks.setdefault(agent, []).append(task["task_id"])
            self.emit("task.started", task)
            return
        # The transport can return a different task ID; use the workflow ID attached by the
        # dispatch that received the event. Older clients may only identify the agent.
        in_flight = self.agent_tasks.get(agent, ())
        task_id = data.get("logical_task_id") or data.get("task_id") or (
            in_flight[0] if len(in_flight) == 1 else None)
        task = self.tasks.get(task_id) if task_id else None
        if task is None:
            return
        if kind in INTERACTIONS or kind in CONTENT_EVENTS:
            self._progress(kind, data, task)
        elif kind == "task_response":
            self._finish_task(data, task)

    def _progress(self, kind, data, task):
        """Report a phase label, an intermediate answer, or both, as one progress event."""
        event = dict(task)
        if kind in INTERACTIONS:
            interaction, phase = INTERACTIONS[kind]
            event["interaction"] = {"kind": interaction, "phase": phase}
        if kind == "agent_request" and self.capture.enabled:
            request = data.get("content")
            if isinstance(request, MessageContent):
                self.emit("task.progressed", event, content=lambda: {
                    "input_summary": summary,
                } if (summary := self.capture.request_summary(request)) else {})
                return
        if kind == "agent_response" and self.capture.enabled and not text_of(data):
            if data.get("received_messages"):
                replies = self.agent_replies.setdefault(task["task_id"], [])
                if len(replies) < MAX_REPLY_FRAGMENTS:
                    replies.append(data["received_messages"])
                self.emit("task.progressed", event, content=lambda: {
                    "summary": summary,
                } if (summary := self.capture.summary(response_text(data["received_messages"]))) else {})
                return
        text = self._remember(data, task["task_id"])
        if text:
            self.emit("task.progressed", event,
                      content=lambda: {"summary": self.capture.summary(text)})
        elif "interaction" in event:
            self.emit("task.progressed", event)

    def _remember(self, data, task_id):
        """Keep an answer for its task's final summary.

        Only the fragment reference is stored here: joining and truncating it happens on the
        writer thread. Storing stops once a task's budget is spent, so one talkative agent cannot
        grow the run beyond what the center would accept anyway.
        """
        text = text_of(data) if self.capture.enabled else ""
        if not text:
            return ""
        stored = self.task_chars.get(task_id, 0)
        if stored < self.capture.content_chars:
            answers = self.task_text.setdefault(task_id, [])
            # A peer can repeat its artifact on both the task snapshot and
            # terminal response. Keep the original progress events intact.
            if text not in answers:
                answers.append(text)
                self.task_chars[task_id] = stored + len(text)
        return text

    def _finish_task(self, data, task):
        """Report the task's outcome; its content is assembled on the writer thread."""
        task_id = task["task_id"]
        event = task | {"outcome": TASK_OUTCOMES.get(data.get("status"), "failed")}
        remembered = tuple(self.task_text.get(task_id, ()))
        replies = tuple(self.agent_replies.pop(task_id, ()))
        final_text = text_of(data)
        self.emit("task.finished", event,
                  content=lambda: self._finished_content(data, remembered, final_text, replies))
        # The task is over: forget its bindings so a later task on the same agent starts clean.
        agent = self.task_agent.pop(task_id, None)
        if agent is not None:
            remaining = [pending for pending in self.agent_tasks.get(agent, ()) if pending != task_id]
            if remaining:
                self.agent_tasks[agent] = remaining
            else:
                self.agent_tasks.pop(agent, None)
        self.task_text.pop(task_id, None)
        self.task_chars.pop(task_id, None)
        self.tasks.pop(task_id, None)

    def _finished_content(self, data, remembered, final_text, replies):
        """The finished task's payload. Runs on the writer thread, never on the execution's."""
        content = {}
        outputs = self.capture.outputs(data)
        if outputs:
            content["result"] = {"outputs": outputs}
        if not final_text and self.capture.enabled:
            for evidence in replies:
                final_text = response_text(evidence)
                if final_text:
                    break
        text = self._conclusion(data, remembered, final_text)
        if text:
            result = content.setdefault("result", {})
            # result.summary carries the readable task content; the top-level summary stays
            # within the center's per-field cap.
            result["summary"] = self.capture.task_summary(text)
            content["summary"] = self.capture.summary(text)
        return content

    def _conclusion(self, data, remembered, final_text):
        """The readable content of one finished task, or ``""`` when capture is disabled.

        Structured outputs are reported separately in ``result.outputs``. A local task can
        instead return plain text, which is its conclusion when no answer was streamed.
        """
        if not self.capture.enabled:
            return ""
        lines = [f"{label}: {data[label].strip()}" for label in ("agent", "task")
                 if isinstance(data.get(label), str) and data[label].strip()]
        # The agent's answers were collected on its progress events; task_response does not
        # always repeat the agent name, so the binding learned at task_request is the reliable key.
        # It sometimes repeats the final answer verbatim: keep it only when it says something new.
        answers = remembered if final_text in "\n".join(remembered) else [*remembered, final_text]
        answers = [answer for answer in answers if answer]
        if not answers and isinstance(data.get("outputs"), (list, tuple)):
            answers = [value for value in data["outputs"] if isinstance(value, str) and value.strip()]
        if answers:
            lines.append("response:\n" + "\n\n".join(answers))
        for label in ("error", "errorCode"):
            if isinstance(data.get(label), str) and data[label].strip():
                lines.append(f"{label}: {data[label].strip()}")
        return "\n".join(lines)

    def finish(self, outcome):
        """Report the run's terminal event."""
        if self._terminal:
            return
        self._terminal = True
        data = {"outcome": outcome}
        if self.degraded:
            data["capture_status"] = "degraded"
        self.emit("execution.finished", data)
