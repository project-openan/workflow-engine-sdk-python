# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# SPDX-License-Identifier: Apache-2.0

"""Task-T wire content: the complaint the demo's caller, host and workers exchange.

``examples/psop_task_t.py`` owns both directions of the wire format: it builds the Task-T
message a caller sends, and it re-checks a received one so a worker only executes a complaint
that is a well-formed, activated Task-T request whose rendered prompt matches its own data.
These tests pin down the accepted shape and every rejection the host relies on.
"""

from __future__ import annotations

import pytest
from a2a.server.agent_execution import RequestContext
from a2a.server.context import ServerCallContext
from a2a.types import Message, Part, Role
from a2a.types.a2a_pb2 import SendMessageRequest
from a2a_t.core.metadata import TASK_T_EXTENSION_URI, TEMPLATE_URI_METADATA_KEY
from a2a_t.core.standard_templates import PRIVATE_LINE_COMPLAINT_URI
from google.protobuf.struct_pb2 import Struct, Value

from examples.psop_task_t import (
    TASK_CONTEXT,
    TASK_OBJECT,
    ComplaintTask,
    _data_part,
    _render,
    publish_result,
    result_message,
)
from workflow_engine import A2atMessages, MessageContent


def _request_context(content: MessageContent, *, extensions=None, requested=None):
    """A server-side request context carrying ``content`` the way the A2A transport delivers it."""
    message = Message(
        message_id="message-1",
        role=Role.ROLE_USER,
        parts=list(content.parts),
        extensions=list(content.extensions if extensions is None else extensions),
    )
    message.metadata.update(content.metadata)
    return RequestContext(
        ServerCallContext(
            requested_extensions=(
                set(content.extensions) if requested is None else set(requested)
            )
        ),
        request=SendMessageRequest(message=message),
        task_id="task-1",
        context_id="context-1",
    )


def _task_t_content(*, slots=None, prompt=None):
    """Task-T content whose rendered prompt and structured slots can be set independently."""
    from examples.psop_task_t import _metadata

    data = slots if slots is not None else {TASK_OBJECT: "任务对象", TASK_CONTEXT: "任务上下文"}
    text = prompt if prompt is not None else _render(dict(data))
    return A2atMessages.from_generated(_metadata(text), (_data_part(dict(data)),))


def test_complaint_builds_one_task_t_message_carrying_its_slots():
    """A complaint is one Task-T metadata message with exactly one structured data part."""
    content = ComplaintTask("  专线业务名称：SPN-DEMO  ", "投诉详情：链路中断").to_content()

    assert content.extensions == frozenset({TASK_T_EXTENSION_URI})
    assert content.metadata[TEMPLATE_URI_METADATA_KEY] == PRIVATE_LINE_COMPLAINT_URI
    assert len(content.parts) == 1
    slots = {key: value for key, value in content.parts[0].data.struct_value.fields.items()}
    # Surrounding whitespace is trimmed, so the rendered prompt and the data agree.
    values = {key: value.string_value for key, value in slots.items()}
    assert values == {TASK_OBJECT: "专线业务名称：SPN-DEMO", TASK_CONTEXT: "投诉详情：链路中断"}


@pytest.mark.parametrize(
    ("task_object", "context"),
    [("任务对象", "   "), ("", "任务上下文")],
)
def test_complaint_with_a_blank_slot_is_refused(task_object, context):
    """A complaint missing either slot never reaches the wire; the caller is told why."""
    with pytest.raises(ValueError, match="requires both a task object and context"):
        ComplaintTask(task_object, context).to_content()


def test_worker_accepts_an_activated_task_t_request_and_reads_its_slots():
    """The receiving side recovers exactly the slots the caller put on the wire."""
    context = _request_context(ComplaintTask("任务对象", "任务上下文").to_content())

    complaint = ComplaintTask.from_request(context)

    assert complaint == ComplaintTask("任务对象", "任务上下文")


def test_worker_refuses_a_request_without_the_task_t_extension():
    """A plain A2A message is not a Task-T complaint, even when its template metadata matches."""
    content = ComplaintTask("任务对象", "任务上下文").to_content()
    with pytest.raises(ValueError, match="Task-T must be activated"):
        ComplaintTask.from_request(_request_context(content, extensions=[]))


def test_worker_refuses_a_request_that_did_not_ask_for_the_extension():
    """The extension has to be negotiated in the A2A call, not only claimed by the message."""
    content = ComplaintTask("任务对象", "任务上下文").to_content()
    with pytest.raises(ValueError, match="Task-T must be activated"):
        ComplaintTask.from_request(_request_context(content, requested=[]))


def test_worker_refuses_a_request_without_a_message():
    """A request that carries no message at all is refused rather than raising an attribute error."""
    context = RequestContext(ServerCallContext(requested_extensions={TASK_T_EXTENSION_URI}))
    assert context.message is None

    with pytest.raises(ValueError, match="Task-T must be activated"):
        ComplaintTask.from_request(context)


def test_worker_refuses_another_task_t_template():
    """Only the standard private-line complaint template is executed by this demo."""
    content = _task_t_content()
    other = dict(content.metadata) | {TEMPLATE_URI_METADATA_KEY: "https://example.invalid/other"}
    forged = MessageContent(content.parts, other, content.extensions)
    with pytest.raises(ValueError, match="Unsupported Task-T template"):
        ComplaintTask.from_request(_request_context(forged))


def test_worker_refuses_a_request_without_a_data_part():
    """The structured slots are required: a text-only Task-T request has nothing to execute."""
    content = _task_t_content()
    text_only = MessageContent((Part(text="只说了一句话"),), dict(content.metadata), content.extensions)
    with pytest.raises(ValueError, match="one Task-T complaint data part"):
        ComplaintTask.from_request(_request_context(text_only))


def test_worker_refuses_a_request_with_two_data_parts():
    """Two data parts are ambiguous, so the demo refuses instead of picking one."""
    content = _task_t_content()
    doubled = MessageContent(
        (content.parts[0], content.parts[0]), dict(content.metadata), content.extensions
    )
    with pytest.raises(ValueError, match="one Task-T complaint data part"):
        ComplaintTask.from_request(_request_context(doubled))


def test_worker_refuses_slots_it_does_not_recognise():
    """An extra or renamed slot is refused: the demo executes only the two documented slots."""
    content = _task_t_content(
        slots={TASK_OBJECT: "任务对象", TASK_CONTEXT: "任务上下文", "extra": "unexpected"}
    )
    with pytest.raises(ValueError, match="Invalid Task-T complaint slots"):
        ComplaintTask.from_request(_request_context(content))


def test_worker_refuses_a_blank_slot_in_the_data_part():
    """A data part with a blank value is refused even when its prompt looks consistent."""
    content = _task_t_content(slots={TASK_OBJECT: "任务对象", TASK_CONTEXT: "  "})
    with pytest.raises(ValueError, match="Invalid Task-T complaint slots"):
        ComplaintTask.from_request(_request_context(content))


def test_worker_refuses_a_prompt_that_does_not_match_its_slots():
    """The rendered prompt is re-derived from the slots: a forged one is not executed."""
    content = _task_t_content(prompt="一份与结构化数据无关的提示词")
    with pytest.raises(ValueError, match="does not match the complaint data"):
        ComplaintTask.from_request(_request_context(content))


def test_rendered_prompt_names_both_slots():
    """The standard template is rendered with the complaint's own values, in the demo language."""
    prompt = _render({TASK_OBJECT: "专线业务名称：SPN-DEMO", TASK_CONTEXT: "投诉详情：链路中断"})

    assert "专线业务名称：SPN-DEMO" in prompt
    assert "投诉详情：链路中断" in prompt


class _RecordingUpdater:
    """Stands in for the A2A task updater so the artifact contract can be asserted."""

    def __init__(self) -> None:
        self.artifacts: list[dict] = []

    async def add_artifact(self, **kwargs):
        self.artifacts.append(kwargs)


@pytest.mark.asyncio
async def test_published_result_is_one_task_t_artifact_with_text_and_data():
    """A worker's answer is a single final artifact: readable text plus the structured result."""
    updater = _RecordingUpdater()

    await publish_result(updater, "链路正常", {"diagnosis": "链路正常"})

    assert len(updater.artifacts) == 1
    artifact = updater.artifacts[0]
    assert artifact["name"] == "task-t-result"
    assert artifact["last_chunk"] is True
    assert artifact["extensions"] == [TASK_T_EXTENSION_URI]
    text_part, data_part = artifact["parts"]
    assert text_part.text == "链路正常"
    assert data_part.data.struct_value.fields["diagnosis"].string_value == "链路正常"
    metadata = artifact["metadata"]
    assert metadata[TEMPLATE_URI_METADATA_KEY] == PRIVATE_LINE_COMPLAINT_URI
    assert metadata[TASK_T_EXTENSION_URI] == "链路正常"


def test_result_message_marks_a_task_t_agent_message():
    """A failure message still names the template and the Task-T extension it answers."""
    message = result_message("Task-T prompt does not match the complaint data")

    assert message.role == Role.ROLE_AGENT
    assert message.parts[0].text == "Task-T prompt does not match the complaint data"
    assert list(message.extensions) == [TASK_T_EXTENSION_URI]
    assert message.metadata[TEMPLATE_URI_METADATA_KEY] == PRIVATE_LINE_COMPLAINT_URI


def test_data_part_carries_the_slots_as_one_structured_value():
    """The data part is a single struct value, which is what the receiving side walks."""
    part = _data_part({"k": "v"})

    value = part.data.struct_value.fields["k"]
    assert isinstance(value, Value)
    assert value.string_value == "v"
    assert not Struct().fields
