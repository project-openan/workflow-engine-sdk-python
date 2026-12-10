# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# All Rights Reserved.
#
# SPDX-License-Identifier: Apache-2.0

"""Workflow task interaction facade over :class:`A2ATransport`."""

from __future__ import annotations

import asyncio
import time
import uuid
from typing import Any, AsyncIterator, Dict, List, Optional

from a2a_t.core import NegotiationContext, NegotiationPerformative
import httpx
from loguru import logger

from workflow_engine.client._failure_mapping import map_task_failure as _map_a2a_task_failure
from workflow_engine.client.a2a_transport import A2ATransport
from workflow_engine.client.a2at_messages import A2atMessages
from workflow_engine.client.extensions import A2ATExtension
from workflow_engine.control.control_points import EventCallback, EventType
from workflow_engine.core.models import (
    A2AStreamEvent, BusinessFailure, MessageContent, NegotiationExchange, NegotiationRequest,
    NegotiationSend, NegotiationStop, ReceivedMessage, SendMessageResult, TaskRequest, TaskResult,
)


class WorkflowEngineClient:
    """Own task/context correlation, remote waiting, and Negotiation-T exchanges."""

    def __init__(
        self,
        transport: A2ATransport,
        event_callback: Optional[EventCallback] = None,
        max_negotiation_exchanges: int = 3,
        close_transport_on_close: bool = False,
    ):
        if max_negotiation_exchanges < 1:
            raise ValueError("Negotiation exchange budget must be positive")
        self._transport = transport
        self._event_callback = event_callback or EventCallback()
        self._control_point = None
        self._max_negotiation_exchanges = max_negotiation_exchanges
        self._close_transport_on_close = close_transport_on_close
        self._closed = False
        self._active_execution_id: Optional[str] = None

    def map_task_failure(self, error: BaseException) -> TaskResult | None:
        """Return task diagnostics for an A2A error, or delegate to the executor."""
        return _map_a2a_task_failure(error)

    @classmethod
    def owning(cls, transport: A2ATransport, **kwargs) -> "WorkflowEngineClient":
        return cls(transport, close_transport_on_close=True, **kwargs)

    @property
    def callback_timeout_seconds(self) -> int:
        return self._transport.send_timeout_seconds

    def begin_execution(self, execution_id: str, control_point, event_callback) -> None:
        """Bind this client to one active workflow execution."""
        if self._closed:
            raise RuntimeError("Workflow client closed")
        if not execution_id:
            raise ValueError("execution_id is required")
        if self._active_execution_id is not None:
            raise RuntimeError(
                "WorkflowEngineClient is already bound to execution "
                f"{self._active_execution_id}; concurrent reuse is not supported"
            )
        self._active_execution_id = execution_id
        self._control_point = control_point
        self._event_callback = event_callback or EventCallback()

    def end_execution(self, execution_id: str) -> None:
        if self._active_execution_id != execution_id:
            return
        self._active_execution_id = None
        self._control_point = None
        self._event_callback = EventCallback()

    def set_control_point(self, control_point) -> None:
        self._control_point = control_point

    def set_event_callback(self, callback) -> None:
        self._event_callback = callback or EventCallback()

    def _emit(self, event_type: str, data: Dict[str, Any]) -> None:
        try:
            self._event_callback.on_event(event_type, data)
        except Exception as exc:
            from workflow_engine.client.sensitive_data import redact

            logger.warning(f"Event callback failed for {event_type}: {redact(str(exc))}")

    def _forward_intermediate_event(self, event_type: str, data: Dict[str, Any]) -> None:
        self._emit(event_type, data)

    @property
    def agent_names(self) -> List[str]:
        return self._transport.agent_names

    @property
    def httpx_client(self) -> httpx.AsyncClient:
        return self._transport.httpx_client

    @property
    def task_poll_interval_seconds(self) -> float:
        """Fallback poll interval used only after a response stream is interrupted."""
        return self._transport.task_poll_interval_seconds

    def get_card(self, agent_name: str):
        return self._transport.get_card(agent_name)

    def update_agent_cards(self, agent_cards: List[Any]) -> None:
        self._transport.update_agent_cards(agent_cards)

    async def send_message(self, agent_name: str, content: MessageContent) -> SendMessageResult:
        request = TaskRequest(
            execution_id=str(uuid.uuid4()), task_id=str(uuid.uuid4()),
            input=self._default_input(), agent_name=agent_name, skill="",
            instruction="", step_name="",
        )
        return await self.dispatch(request, content, self._control_point)

    async def stream_message(
        self,
        agent_name: str,
        content: MessageContent,
        context_id: Optional[str] = None,
        task_id: Optional[str] = None,
        timeout_seconds: Optional[float] = None,
    ) -> AsyncIterator[A2AStreamEvent]:
        """Stream normalized A2A events without exposing transport internals.

        ``timeout_seconds`` bounds the WHOLE stream rather than a single read:
        the transport's read timeout only fires on an idle socket, so a server
        trickling a byte inside that window could otherwise hold the stream open
        forever. It defaults to the same interaction deadline ``dispatch``
        already enforces, so both public paths expire together; pass a larger
        value for a stream that legitimately runs longer.
        """
        if self._closed:
            raise RuntimeError("Workflow client closed")
        card = self._transport.get_card(agent_name)
        if card is None:
            raise RuntimeError(f"Agent not found: {agent_name}")
        self._transport.validate_content_extensions(card, content)
        client = self._transport.client_for(agent_name)
        request = self._transport.build_send_request(
            content, context_id or str(uuid.uuid4()), task_id,
        )
        deadline = (
            self.callback_timeout_seconds if timeout_seconds is None else timeout_seconds
        )
        if deadline <= 0:
            raise ValueError("timeout_seconds must be positive")
        async with asyncio.timeout(deadline):
            received_any_event = False
            async for response in client.send_message(request):
                received_any_event = True
                self._transport.log_response_event(agent_name, response)
                yield self._transport.parse_stream_event(response)
            if not received_any_event:
                from workflow_engine.client.remote_error import EmptyA2AStreamError

                raise EmptyA2AStreamError("A2A response stream ended without an event")

    @staticmethod
    def _default_input():
        from workflow_engine.core.models import BusinessInput

        return BusinessInput.from_text("external message")

    async def dispatch(
        self,
        request: TaskRequest,
        content: MessageContent,
        callbacks=None,
    ) -> SendMessageResult:
        interaction = {
            "negotiation_started": False,
            "remote_task_id": None,
            "terminal": False,
        }
        try:
            return await self._dispatch(request, content, callbacks, interaction)
        except asyncio.CancelledError:
            await asyncio.shield(
                self._cancel_abandoned_interaction(request.agent_name, interaction)
            )
            raise
        except Exception as exc:
            from workflow_engine.client.remote_error import EmptyA2AStreamError, find_in_exception

            if not isinstance(exc, EmptyA2AStreamError) and find_in_exception(exc) is None:
                await self._cancel_abandoned_interaction(request.agent_name, interaction)
            if interaction["negotiation_started"]:
                self._emit(EventType.NEGOTIATION_FAILED, {
                    "agent": request.agent_name,
                    "task_id": request.task_id,
                    "error": str(exc),
                    "error_type": type(exc).__name__,
                })
            raise

    async def _dispatch(
        self,
        request: TaskRequest,
        content: MessageContent,
        callbacks,
        interaction: dict[str, Any],
    ) -> SendMessageResult:
        if self._closed:
            raise RuntimeError("Workflow client closed")
        card = self._transport.get_card(request.agent_name)
        if card is None:
            raise RuntimeError(f"Agent not found: {request.agent_name}")
        context_id = str(uuid.uuid4())
        deadline = time.monotonic() + self.callback_timeout_seconds
        remote_task_id: Optional[str] = None
        histories: dict[str, list[NegotiationExchange]] = {}
        contexts: dict[str, NegotiationContext] = {}
        answered: set[tuple[str, str, int]] = set()
        current_content = content
        abort_sent = False

        for exchange_number in range(self._max_negotiation_exchanges + 1):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Task interaction timed out")
            result = await self._send_or_recover(
                card, request, current_content, context_id, remote_task_id,
                interaction, deadline,
            )
            remote_task_id = self._validate_remote_identity(
                result, context_id, remote_task_id or interaction.get("remote_task_id"),
            )
            interaction["remote_task_id"] = remote_task_id
            if abort_sent:
                interaction["terminal"] = result.is_terminal
                if not result.is_terminal:
                    await self._cancel_abandoned_interaction(
                        request.agent_name, interaction,
                    )
                result.failure_code = "negotiation.aborted"
                result.failure_message = "Business sent Abort; task was not completed successfully"
                self._emit(EventType.AGENT_RESPONSE, {
                    "agent": request.agent_name,
                    "task_id": request.task_id,
                    "response": result.text,
                    "received_messages": result.received_messages,
                })
                return result
            while result.task_state in {"TASK_STATE_SUBMITTED", "TASK_STATE_WORKING"}:
                if remote_task_id is None:
                    raise ValueError("Non-terminal response has no remote task identity")
                await asyncio.sleep(0.25)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("Task interaction timed out")
                result = await asyncio.wait_for(
                    self._transport.get_task(request.agent_name, remote_task_id),
                    timeout=remaining,
                )
                self._validate_remote_identity(result, context_id, remote_task_id)

            # A taskless bare message may carry a Propose: A2A-T lets the remote
            # negotiate *before* creating any task. Interpreting such a message as
            # a final answer would hand the host a negotiation request as if it
            # were the business result, with no error to notice.
            candidate: Optional[ReceivedMessage] = None
            taskless = result.task_state != "TASK_STATE_INPUT_REQUIRED"
            if taskless:
                candidate = (
                    self._negotiation_candidate(result) if result.task is None else None
                )
                if candidate is None:
                    return await self._finish_remote_result(
                        request, result, interaction,
                    )
            interaction["negotiation_started"] = True
            if exchange_number >= self._max_negotiation_exchanges:
                raise RuntimeError("Negotiation exchange budget exhausted; no Abort generated")
            if callbacks is None:
                raise RuntimeError("on_negotiation handler is required")
            if not taskless and remote_task_id is None:
                raise ValueError("INPUT_REQUIRED has no remote task identity")

            received = candidate if taskless else self._negotiation_response(result)
            context = self._negotiation_context(received)
            previous_context = contexts.get(context.id)
            self._validate_context_progression(previous_context, context)
            contexts[context.id] = context
            key = (remote_task_id, context.id, context.round)
            while key in answered:
                if remote_task_id is None:
                    # Without a task there is nothing to poll, and re-sending the
                    # same reply for the same round would spin forever.
                    raise RuntimeError(
                        "Remote repeated a taskless negotiation round "
                        f"(context={context.id}, round={context.round})"
                    )
                await asyncio.sleep(0.25)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("Task interaction timed out")
                result = await asyncio.wait_for(
                    self._transport.get_task(request.agent_name, remote_task_id),
                    timeout=remaining,
                )
                self._validate_remote_identity(result, context_id, remote_task_id)
                if result.task_state in {"TASK_STATE_SUBMITTED", "TASK_STATE_WORKING"}:
                    continue
                if result.task_state != "TASK_STATE_INPUT_REQUIRED":
                    return await self._finish_remote_result(
                        request, result, interaction,
                    )
                received = self._negotiation_response(result)
                context = self._negotiation_context(received)
                previous_context = contexts.get(context.id)
                self._validate_context_progression(previous_context, context)
                contexts[context.id] = context
                key = (remote_task_id, context.id, context.round)
            answered.add(key)
            exchanges = histories.setdefault(context.id, [])
            request_model = NegotiationRequest(
                task=request,
                original_submission=content,
                received=received,
                previous_exchanges=tuple(exchanges),
                remaining_wait_seconds=max(0.0, deadline - time.monotonic()),
            )
            self._emit(EventType.NEGOTIATION_REQUEST, {
                "agent": request.agent_name, "request": request_model,
                "task_id": request.task_id,
                "exchange": exchange_number + 1,
            })
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Task interaction timed out")
            reply = await asyncio.wait_for(
                callbacks.on_negotiation(request_model), timeout=remaining
            )
            if isinstance(reply, NegotiationStop):
                raise BusinessFailure(reply.code, reply.reason)
            if not isinstance(reply, NegotiationSend):
                raise TypeError("on_negotiation must return NegotiationSend or NegotiationStop")
            self._validate_negotiation_reply(context, reply.content)
            exchanges.append(NegotiationExchange(received, reply))
            self._emit(EventType.NEGOTIATION_RESOLVED, {
                "agent": request.agent_name, "exchange": exchange_number + 1,
                "task_id": request.task_id,
                "reply": reply,
            })
            current_content = reply.content
            abort_sent = (
                A2atMessages.context_from_metadata(current_content.metadata).performative
                is NegotiationPerformative.ABORT
            )

        raise RuntimeError("Negotiation exchange budget exhausted; no Abort generated")

    async def _finish_remote_result(
        self,
        request: TaskRequest,
        result: SendMessageResult,
        interaction: dict[str, Any],
    ) -> SendMessageResult:
        interaction["terminal"] = result.is_terminal
        if result.task is not None and not result.is_terminal:
            await self._cancel_abandoned_interaction(request.agent_name, interaction)
            if result.failure_code is None:
                result.failure_code = "a2a.unsupported_task_state"
                result.failure_message = (
                    "Workflow execution cannot continue remote task state "
                    f"{result.task_state or 'unknown'}"
                )
        self._emit(EventType.AGENT_RESPONSE, {
            "agent": request.agent_name,
            "task_id": request.task_id,
            "response": result.text,
            "received_messages": result.received_messages,
        })
        return result

    async def _cancel_abandoned_interaction(
        self, agent_name: str, interaction: dict[str, Any],
    ) -> None:
        task_id = interaction.get("remote_task_id")
        if not task_id or interaction.get("terminal"):
            return
        try:
            result = await asyncio.wait_for(
                self._transport.cancel_task(agent_name, task_id),
                timeout=min(5.0, float(self.callback_timeout_seconds)),
            )
            interaction["terminal"] = result.is_terminal
            message = (
                f"Remote task cleanup result: agent={agent_name}, "
                f"task_id={task_id}, state={result.task_state or 'unknown'}"
            )
            if result.task_state == "TASK_STATE_CANCELED":
                logger.info(message)
            else:
                logger.warning(message)
        except asyncio.CancelledError:
            logger.warning(
                f"Remote task cleanup was cancelled: agent={agent_name}, task_id={task_id}"
            )
        except Exception as exc:
            logger.warning(
                f"Failed to cancel abandoned remote task: agent={agent_name}, "
                f"task_id={task_id}, error={type(exc).__name__}: {exc}"
            )

    async def _send_or_recover(
        self,
        card,
        request: TaskRequest,
        content: MessageContent,
        context_id: str,
        remote_task_id: Optional[str],
        interaction: Dict[str, Any],
        deadline: float,
    ) -> SendMessageResult:
        """Send once, recovering from a dropped response stream by polling the task.

        An intermediary (API gateway, load balancer) may close an idle SSE stream
        while the remote task is still running. That is a transport fault, not a
        business failure: the task must be awaited rather than abandoned or
        cancelled, so polling takes over until the task leaves a non-terminal
        state or the deadline expires.

        The split is by *phase*, never by exception type: local preparation
        (extension validation, agent lookup, request building) runs outside the
        recoverable region, so a fault there still propagates and lets the caller
        cancel the remote task. Everything raised while the stream is being
        consumed is a recovery candidate, because a transport may surface a
        dropped connection as any exception class at all.
        """
        self._emit(EventType.AGENT_REQUEST, {
            "agent": request.agent_name, "task_id": request.task_id, "content": content,
        })
        self._transport.validate_content_extensions(card, content)
        client = self._transport.client_for(request.agent_name)
        send_request = self._transport.build_send_request(content, context_id, remote_task_id)

        def forward_intermediate(event_type: str, data: Dict[str, Any]) -> None:
            # Remember the remote task identity the moment the stream reveals it.
            # If an intermediary drops the connection afterwards, the task is still
            # pollable instead of having to be abandoned or cancelled.
            revealed = data.get("task_id")
            observed_context = data.get("context_id")
            known_task_id = interaction.get("remote_task_id")
            if (revealed and observed_context in (None, "", context_id)
                    and known_task_id in (None, revealed)):
                interaction["remote_task_id"] = revealed
            self._forward_intermediate_event(event_type, {**data, "logical_task_id": request.task_id})

        try:
            return await asyncio.wait_for(
                self._transport.consume_stream(
                    client, send_request, forward_intermediate, request.agent_name,
                ),
                timeout=max(0.0, deadline - time.monotonic()),
            )
        except Exception as exc:
            from workflow_engine.client.remote_error import EmptyA2AStreamError, find_in_exception

            # A structured remote rejection is a result, not an interrupted
            # transport stream. Polling would obscure its reason and may wait
            # on a task the remote has already rejected.
            if isinstance(exc, EmptyA2AStreamError) or find_in_exception(exc) is not None:
                raise
            known_task_id = interaction.get("remote_task_id")
            if not known_task_id or interaction.get("terminal"):
                raise
            if time.monotonic() >= deadline:
                # Out of time: the interaction itself failed, so the caller keeps
                # its existing contract of cancelling the remote task.
                raise
            logger.warning(
                f"Response stream interrupted for agent={request.agent_name}, "
                f"task_id={known_task_id}; the task may still be running, so "
                f"falling back to polling every {self.task_poll_interval_seconds}s "
                f"({type(exc).__name__}: {exc})"
            )
            return await self._await_remote_task(
                request.agent_name, known_task_id, deadline,
            )

    async def _await_remote_task(
        self, agent_name: str, remote_task_id: str, deadline: float,
    ) -> SendMessageResult:
        """Poll ``get_task`` until the task leaves SUBMITTED/WORKING or time runs out."""
        interval = self.task_poll_interval_seconds
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(
                    "Task interaction timed out while polling a remote task whose "
                    "response stream was interrupted"
                )
            result = await asyncio.wait_for(
                self._transport.get_task(agent_name, remote_task_id),
                timeout=remaining,
            )
            if result.task_state not in {"TASK_STATE_SUBMITTED", "TASK_STATE_WORKING"}:
                return result
            await asyncio.sleep(min(interval, max(0.0, deadline - time.monotonic())))

    @staticmethod
    def _validate_remote_identity(
        result: SendMessageResult,
        context_id: str,
        remote_task_id: Optional[str],
    ) -> Optional[str]:
        task = result.task
        if task is None:
            return remote_task_id
        if not task.id or task.context_id != context_id:
            raise ValueError("Remote task/context identity changed")
        if remote_task_id is not None and task.id != remote_task_id:
            raise ValueError("Remote task/context identity changed")
        return task.id

    @staticmethod
    def _metadata_views(received: ReceivedMessage):
        if received.message is not None:
            yield received.message.metadata
        yield received.task_metadata
        for artifact in received.artifacts:
            yield artifact.metadata

    @classmethod
    def _negotiation_candidate(cls, result: SendMessageResult) -> Optional[ReceivedMessage]:
        """Return the message carrying Negotiation-T metadata, or ``None`` if there is none.

        A2A-T allows a Propose to ride on a **taskless bare message** -- the remote
        negotiates before creating any task. ``None`` means "no negotiation
        metadata at all", so the message is an ordinary answer. A message that does
        carry the Negotiation-T URI but holds a malformed context is rejected by
        :meth:`_negotiation_context`, so invalid negotiation metadata fails loudly
        instead of being silently mistaken for a business result.
        """
        uri = A2ATExtension.NEGOTIATION_T.uri
        for received in result.received_messages:
            if any(uri in metadata for metadata in cls._metadata_views(received)):
                return received
        return None

    @classmethod
    def _negotiation_response(cls, result: SendMessageResult) -> ReceivedMessage:
        received = cls._negotiation_candidate(result)
        if received is None:
            raise ValueError(
                "Unsupported INPUT_REQUIRED interaction: no Negotiation-T proposal"
            )
        return received

    @classmethod
    def _negotiation_context(cls, received: ReceivedMessage) -> NegotiationContext:
        context = A2atMessages.negotiation_context(received)
        if context.performative is not NegotiationPerformative.PROPOSE or context.is_exhausted():
            raise ValueError("Expected a valid Negotiation-T Propose")
        return context

    @staticmethod
    def _validate_context_progression(
        previous: Optional[NegotiationContext], current: NegotiationContext,
    ) -> None:
        if previous is None:
            return
        if current.round < previous.round or current.max_rounds != previous.max_rounds:
            raise ValueError("Negotiation round regressed or maxRounds changed")

    @classmethod
    def _validate_negotiation_reply(
        cls, original: NegotiationContext, content: MessageContent,
    ) -> None:
        uri = A2ATExtension.NEGOTIATION_T.uri
        if uri not in content.extensions or uri not in content.metadata:
            raise ValueError("Negotiation reply must carry and activate Negotiation-T")
        ending = A2atMessages.context_from_metadata(content.metadata)
        if (
            ending.id != original.id
            or ending.round != original.round
            or ending.max_rounds != original.max_rounds
            or ending.performative is NegotiationPerformative.PROPOSE
        ):
            raise ValueError("Reply does not match the received negotiation context/round")

    async def get_task(self, agent_name: str, task_id: str) -> SendMessageResult:
        return await self._transport.get_task(agent_name, task_id)

    async def list_tasks(self, agent_name: str, request=None):
        return await self._transport.list_tasks(agent_name, request)

    async def cancel_task(self, agent_name: str, task_id: str) -> SendMessageResult:
        return await self._transport.cancel_task(agent_name, task_id)

    async def subscribe_to_task(self, agent_name: str, task_id: str, event_callback=None):
        return await self._transport.subscribe_to_task(agent_name, task_id, event_callback)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._close_transport_on_close:
            await self._transport.close()

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()
