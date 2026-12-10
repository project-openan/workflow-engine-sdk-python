# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# SPDX-License-Identifier: Apache-2.0

"""Project A2A wire events and reduce a single task response stream."""

from dataclasses import replace
from typing import Any, Dict, Optional

from google.protobuf.json_format import MessageToDict

try:
    from a2a.types import TaskState
except ImportError:
    pass

from workflow_engine.control.control_points import EventType
from workflow_engine.core.models import (
    A2AStreamEvent, MessageContent, ReceivedArtifact, ReceivedMessage, SendMessageResult,
)


def parse_stream_event(response) -> A2AStreamEvent:
    """Convert one A2A SDK response to the engine's public stream model."""
    if response.HasField("task"):
        task = response.task
        state = _extract_task_state(task)
        return A2AStreamEvent(
            event_type="task",
            task_id=task.id,
            context_id=task.context_id,
            task_state=state,
            is_final=_is_terminal_state(state),
            message=_message_content(task.status.message),
            artifacts=tuple(_received_artifact(item) for item in task.artifacts),
            metadata=_extract_task_metadata(task),
        )
    if response.HasField("message"):
        message = response.message
        return A2AStreamEvent(
            event_type="message",
            task_id=message.task_id,
            context_id=message.context_id,
            message=_message_content(message),
            metadata=_struct_dict(message.metadata),
        )
    if response.HasField("status_update"):
        update = response.status_update
        state = (
            _extract_task_state(update)
        )
        return A2AStreamEvent(
            event_type="status_update",
            task_id=update.task_id,
            context_id=update.context_id,
            task_state=state,
            is_final=_is_terminal_state(state),
            message=_message_content(update.status.message),
            metadata=_struct_dict(update.metadata),
        )
    if response.HasField("artifact_update"):
        update = response.artifact_update
        return A2AStreamEvent(
            event_type="artifact_update",
            task_id=update.task_id,
            context_id=update.context_id,
            artifacts=(_received_artifact(update.artifact),),
            metadata=_struct_dict(update.metadata),
        )
    raise ValueError("A2A stream response contains no supported payload")


def _struct_dict(value) -> Dict[str, Any]:
    if not value:
        return {}
    if isinstance(value, dict):
        return dict(value)
    return MessageToDict(value, preserving_proto_field_name=True)


def _message_content(message) -> Optional[MessageContent]:
    if message is None or not getattr(message, "parts", None):
        return None
    return MessageContent(
        parts=tuple(message.parts),
        metadata=_struct_dict(getattr(message, "metadata", None)),
        extensions=frozenset(getattr(message, "extensions", ()) or ()),
    )


def _received_artifact(artifact) -> ReceivedArtifact:
    return ReceivedArtifact(
        artifact_id=getattr(artifact, "artifact_id", "") or "",
        name=getattr(artifact, "name", "") or "",
        description=getattr(artifact, "description", "") or "",
        parts=tuple(getattr(artifact, "parts", ()) or ()),
        metadata=_struct_dict(getattr(artifact, "metadata", None)),
        extensions=tuple(getattr(artifact, "extensions", ()) or ()),
    )


def _merge_task_metadata(task, current: Dict[str, Any]) -> Dict[str, Any]:
    """Merge task-level AND each artifact's metadata into the result map."""
    result = dict(current) if current else {}
    md = task.metadata
    if md:
        if isinstance(md, dict):
            result.update(md)
        else:
            try:
                result.update(MessageToDict(md, preserving_proto_field_name=True))
            except Exception:
                pass
    artifacts = task.artifacts if hasattr(task, "artifacts") else None
    if artifacts:
        for artifact in artifacts:
            am = getattr(artifact, "metadata", None)
            if am:
                if isinstance(am, dict):
                    result.update(am)
                else:
                    try:
                        result.update(MessageToDict(am, preserving_proto_field_name=True))
                    except Exception:
                        pass
    return result


def _extract_task_text(task, current_text: Optional[str]) -> Optional[str]:
    if not task.artifacts:
        return current_text
    for artifact in task.artifacts:
        if artifact.parts:
            for part in artifact.parts:
                if part.text:
                    current_text = (current_text or "") + part.text
    return current_text


def _text_from_artifacts(task_artifacts) -> Optional[str]:
    """Concatenate the text of a merged artifact map in first-seen order.

    Reading the merged map instead of one event's payload keeps snapshot and
    ``artifact_update`` streams on the same code path, so an agent that only
    streams artifacts still produces response text.
    """
    text: Optional[str] = None
    for artifact in task_artifacts.values():
        for part in artifact.parts or ():
            if getattr(part, "text", ""):
                text = (text or "") + part.text
    return text


def _extract_task_state(task) -> str:
    if not (task.status and task.status.state):
        return ""
    try:
        return TaskState.Name(task.status.state)
    except Exception:
        return str(task.status.state)


def _is_terminal_state(state: str) -> bool:
    return state in {
        "TASK_STATE_COMPLETED", "TASK_STATE_FAILED", "TASK_STATE_CANCELED",
        "TASK_STATE_REJECTED",
    }


def _failure_from_state(state: str, message: Optional[MessageContent] = None):
    codes = {
        "TASK_STATE_FAILED": "a2a.task_failed",
        "TASK_STATE_CANCELED": "a2a.task_canceled",
        "TASK_STATE_REJECTED": "a2a.task_rejected",
    }
    code = codes.get(state)
    if code is None:
        return None, None
    text = ""
    if message is not None:
        for part in message.parts:
            if getattr(part, "text", ""):
                text += part.text
    return code, text or state


def _extract_task_metadata(task) -> Dict[str, Any]:
    if not task.metadata:
        return {}
    md = task.metadata
    if isinstance(md, dict):
        return md
    return MessageToDict(md, preserving_proto_field_name=True)


def _extract_message_text(message, current_text: Optional[str]) -> Optional[str]:
    if not message.parts:
        return current_text
    for part in message.parts:
        if part.text:
            current_text = (current_text or "") + part.text
    return current_text


def _result_from_task(task) -> SendMessageResult:
    state = _extract_task_state(task)
    status_message = _message_content(task.status.message)
    failure_code, failure_message = _failure_from_state(state, status_message)
    received = ReceivedMessage(
        message=status_message,
        task_metadata=_extract_task_metadata(task),
        artifacts=tuple(_received_artifact(artifact) for artifact in task.artifacts),
    )
    return SendMessageResult(
        text=_extract_task_text(task, None) or "",
        task=task,
        metadata=_extract_task_metadata(task),
        task_state=state,
        failure_code=failure_code,
        failure_message=failure_message,
        received_messages=(received,),
    )


def _artifact_key(artifact: ReceivedArtifact, origin: str, index: int) -> tuple[str, str | int]:
    if artifact.artifact_id.strip():
        return "id", artifact.artifact_id
    if artifact.name and artifact.name.strip():
        return "name", artifact.name
    return origin, index


class StreamResult:
    """Accumulate canonical evidence from snapshots and streamed changes."""

    def __init__(self, *, deduplicate_messages: bool):
        self.task = None
        self.state = ""
        self.metadata = {}
        self.status_message = None
        self._artifacts = {}
        self._streamed_keys = set()
        self.messages = []
        self._message_indexes = {} if deduplicate_messages else None

    def on_task(self, response):
        task = response.task
        self.task = task
        self.state = _extract_task_state(task) or self.state
        self.status_message = _message_content(task.status.message)
        self.metadata = _merge_task_metadata(task, self.metadata)
        accepted_artifacts = []
        for index, raw_artifact in enumerate(task.artifacts):
            artifact = _received_artifact(raw_artifact)
            key = _artifact_key(artifact, "snapshot", index)
            if key in self._streamed_keys:
                continue
            self._artifacts[key] = artifact
            accepted_artifacts.append(artifact)
        return accepted_artifacts

    def on_message(self, message):
        received = ReceivedMessage(message=_message_content(message))
        if self._message_indexes is not None and message.message_id:
            index = self._message_indexes.setdefault(message.message_id, len(self.messages))
            if index < len(self.messages):
                self.messages[index] = received
                return
        self.messages.append(received)

    def on_status(self, update):
        self.state = _extract_task_state(update) or self.state
        self.status_message = _message_content(update.status.message)
        self.metadata.update(_struct_dict(update.metadata))
        self.metadata.update(_struct_dict(update.status.message.metadata))

    def on_artifact(self, update):
        chunk = _received_artifact(update.artifact)
        key = _artifact_key(chunk, "stream", len(self._streamed_keys))
        previous = self._artifacts.get(key)
        artifact = chunk
        if update.append and previous is not None:
            artifact = replace(
                chunk,
                name=chunk.name or previous.name,
                description=chunk.description or previous.description,
                parts=previous.parts + chunk.parts,
                metadata={**previous.metadata, **chunk.metadata},
                extensions=chunk.extensions or previous.extensions,
            )
        self._artifacts[key] = artifact
        self._streamed_keys.add(key)
        return chunk

    def result(self):
        artifacts = self._artifacts
        received = list(self.messages)
        if self.task is not None or artifacts or self.status_message is not None:
            received.append(ReceivedMessage(
                message=self.status_message,
                task_metadata=_extract_task_metadata(self.task) if self.task is not None else {},
                artifacts=tuple(artifacts.values()),
            ))
        fallback = "".join(
            _extract_message_text(item.message, None) or "" for item in self.messages if item.message
        )
        failure_code, failure_message = _failure_from_state(self.state, self.status_message)
        return SendMessageResult(
            text=_text_from_artifacts(artifacts) or fallback,
            task=self.task,
            metadata=self.metadata,
            task_state=self.state,
            failure_code=failure_code,
            failure_message=failure_message,
            received_messages=tuple(received),
        )

    def send_events(self, response, agent_name):
        if response.HasField("task"):
            artifacts = self.on_task(response)
            task = response.task
            yield EventType.AGENT_STATUS_UPDATE, {
                "agent": agent_name, "task_id": task.id, "context_id": task.context_id,
                "state": self.state, "is_final": _is_terminal_state(self.state),
                "text": _text_from_artifacts(self._artifacts) or "",
                "metadata": dict(self.metadata),
            }
            for artifact in artifacts:
                yield EventType.AGENT_ARTIFACT_UPDATE, self.artifact_event(
                    artifact, agent_name, append=False, last_chunk=True,
                )
        elif response.HasField("message"):
            message = response.message
            self.on_message(message)
            role_enum = getattr(type(message), "Role", None)
            try:
                role = role_enum.Name(message.role) if role_enum is not None else str(message.role)
            except ValueError:
                role = str(message.role)
            yield EventType.AGENT_MESSAGE_EVENT, {
                "agent": agent_name,
                "role": role,
                "text": _extract_message_text(message, None) or "",
                "metadata": _struct_dict(message.metadata),
            }
        elif response.HasField("status_update"):
            update = response.status_update
            self.on_status(update)
            yield EventType.AGENT_STATUS_UPDATE, {
                "agent": agent_name, "task_id": update.task_id, "context_id": update.context_id,
                "state": self.state, "is_final": _is_terminal_state(self.state),
                "text": _extract_message_text(update.status.message, None) or "",
                "metadata": _struct_dict(update.metadata),
            }
        elif response.HasField("artifact_update"):
            update = response.artifact_update
            artifact = self.on_artifact(update)
            event = self.artifact_event(artifact, agent_name, update.append, update.last_chunk)
            event.update(task_id=update.task_id, context_id=update.context_id)
            yield EventType.AGENT_ARTIFACT_UPDATE, event
        else:
            from workflow_engine.client.remote_error import EmptyA2AStreamError

            raise EmptyA2AStreamError("A2A response stream contained an empty event")

    @staticmethod
    def artifact_event(artifact, agent_name, append, last_chunk):
        return {
            "agent": agent_name, "artifact_id": artifact.artifact_id, "artifact_name": artifact.name,
            "append": append, "last_chunk": last_chunk,
            "text": _text_from_artifacts({artifact.artifact_id: artifact}) or "",
            "metadata": dict(artifact.metadata),
        }

    def subscription_event(self, response, agent_name):
        event = {"agent": agent_name}
        if response.HasField("task"):
            self.on_task(response)
            return event | {"type": "task", "state": self.state}
        if response.HasField("message"):
            self.on_message(response.message)
            return event | {"type": "message", "text": _extract_message_text(response.message, None) or ""}
        if response.HasField("status_update"):
            self.on_status(response.status_update)
            return event | {"type": "status", "state": self.state}
        if response.HasField("artifact_update"):
            artifact = self.on_artifact(response.artifact_update)
            return event | {"type": "artifact", "artifact_id": artifact.artifact_id}
        return event | {"type": "update"}
