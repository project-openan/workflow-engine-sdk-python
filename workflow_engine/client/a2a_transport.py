# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# All Rights Reserved.
#
# SPDX-License-Identifier: Apache-2.0

"""Shared low-level A2A communication layer.

Own the A2A clients, authentication, channel lifecycle and agent-card lookup.\nWire event projection and result aggregation live in _stream_events. This is the
shared base over which the two single-responsibility facades sit:

* ``WorkflowEngineClient`` (engine_client.py) -- workflow task dispatch,
  task waiting, Negotiation-T lifecycle, event callback, and control point.
* ``ExtensionSender`` (extension_sender.py) -- one-shot Authorization-T sends
  and long-lived Notification-T subscriptions.

Neither facade duplicates transport code; both delegate here.
"""

import copy
import uuid
from typing import Dict, Any, List, Optional, Callable
from loguru import logger

import httpx

# protobuf imports are always available (independent of a2a SDK)
from google.protobuf.json_format import MessageToJson, ParseError
from google.protobuf.struct_pb2 import Struct

try:
    from a2a.client import ClientConfig, ClientFactory
    from a2a.types import (
        CancelTaskRequest, GetTaskRequest, ListTasksRequest, Message, Role,
        SendMessageRequest, SubscribeToTaskRequest,
    )
    _A2A_AVAILABLE = True
except ImportError:
    _A2A_AVAILABLE = False

from workflow_engine.client.ssl_context import create_ssl_context
from workflow_engine.client.auth_manager import AuthManager
from workflow_engine.client.protocol_logger import log_response
from workflow_engine.client.protocol_interceptor import ProtocolLoggingInterceptor
from workflow_engine.client.sse_normalization import apply_sse_normalization
from workflow_engine.client.agentcard_normalizer import agent_card_name, normalize_agent_dict
from workflow_engine.client.transport_activity import install_activity_hook
from workflow_engine.client import _stream_events
from workflow_engine.client._grpc_channels import GrpcChannels
from workflow_engine.core.models import MessageContent, SendMessageResult
from workflow_engine.client.auth_provider import AuthProvider

# Apply SSE response normalization once at import time.
apply_sse_normalization()


class A2ATransport:
    """Shared A2A communication base (httpx + auth + SSE consumer).

    Owns the httpx.AsyncClient, AgentAuthManager, agent-card map, the
    authentication interceptors, and the streaming-response consumer. Facades
    (WorkflowEngineClient / ExtensionSender) delegate all wire-level
    work here.
    """

    def __init__(
        self,
        agent_cards: List[Any],
        httpx_client: Optional[httpx.AsyncClient] = None,
        credentials_config: Optional[str | Dict] = None,
        ssl_verify: bool = True,
        ca_certs_path: Optional[str] = None,
        client_cert_path: Optional[str] = None,
        client_key_path: Optional[str] = None,
        client_key_password: Optional[str] = None,
        crl_path: Optional[str] = None,
        auth_provider: Optional[AuthProvider] = None,
        preferred_protocol: Optional[str] = None,
        send_timeout_seconds: int = 600,
        task_poll_interval_seconds: float = 20.0,
        notification_ack_timeout_seconds: float = 300.0,
        *,
        credential_encryption_key: Optional[str] = None,
    ):
        if send_timeout_seconds <= 0:
            raise ValueError("send_timeout_seconds must be positive")
        if task_poll_interval_seconds < 0.1:
            # Mirrors the Java engine's 100ms floor for taskPollIntervalMillis.
            raise ValueError("task_poll_interval_seconds must be at least 0.1")
        if notification_ack_timeout_seconds <= 0:
            raise ValueError("notification_ack_timeout_seconds must be positive")
        self._task_poll_interval_seconds = float(task_poll_interval_seconds)
        self._notification_ack_timeout_seconds = float(
            notification_ack_timeout_seconds
        )
        self._card_map = self._build_card_map(agent_cards)
        self._send_timeout_seconds = send_timeout_seconds
        self._owns_httpx_client = httpx_client is None
        self._closed = False
        self._a2a_clients: Dict[str, Any] = {}
        self._httpx_client = httpx_client or self._create_httpx_client(
            ssl_verify, ca_certs_path, client_cert_path, client_key_path,
            client_key_password, crl_path,
        )
        # Observe body-chunk arrival so a long-lived notification stream can tell
        # "quiet but alive" (SSE heartbeats) apart from "dead". The hook is a
        # no-op unless a listener is bound for the call, so it is safe to install
        # on a caller-provided client as well.
        install_activity_hook(self._httpx_client)
        self._auth_manager = AuthManager(
            list(self._card_map.values()), credentials_config,
            credential_encryption_key=credential_encryption_key,
        )
        self._auth_manager.set_httpx_client(self._httpx_client)
        self._context_id = str(uuid.uuid4())
        self._auth_provider = auth_provider
        self._preferred_protocol = preferred_protocol
        self._grpc_channels = GrpcChannels(
            ssl_verify, ca_certs_path, client_cert_path, client_key_path, client_key_password, crl_path,
        )
        logger.info(
            f"[Transport] Initialized with {len(self._card_map)} agent(s), "
            f"ssl_verify={ssl_verify}, "
            f"send_timeout={send_timeout_seconds}s, "
            f"task_poll_interval={self._task_poll_interval_seconds}s"
        )

    # ------------------------------------------------------------------
    # Setup helpers
    # ------------------------------------------------------------------

    def _create_httpx_client(
        self, ssl_verify, ca_certs_path, client_cert_path,
        client_key_path, client_key_password, crl_path,
    ) -> httpx.AsyncClient:
        if not ssl_verify:
            logger.warning(
                "[Transport] ssl_verify=False -- TLS server certificate "
                "validation disabled. Not recommended for production."
            )
        ssl_ctx = create_ssl_context(
            verify_server=ssl_verify, ca_certs_path=ca_certs_path,
            cert_path=client_cert_path, key_path=client_key_path,
            key_password=client_key_password, crl_path=crl_path,
        )
        return httpx.AsyncClient(
            timeout=httpx.Timeout(connect=60, read=self._send_timeout_seconds, write=60, pool=10.0),
            verify=ssl_ctx,
            follow_redirects=False,
        )

    @staticmethod
    def normalize_agent_dict(agent_dict: Dict[str, Any]) -> Dict[str, Any]:
        """Normalize an AgentCard dict to protobuf-compatible format."""
        return normalize_agent_dict(agent_dict)

    @staticmethod
    def _normalize_card(card: Any, infer_security_requirements: bool) -> Any:
        if not isinstance(card, dict):
            return copy.deepcopy(card)

        import json
        try:
            from a2a.types import AgentCard
            from google.protobuf.json_format import Parse
        except ImportError as error:
            raise TypeError(
                "agent_cards contains dict entries but a2a-sdk is not installed"
            ) from error
        try:
            payload = normalize_agent_dict(card, infer_security_requirements=infer_security_requirements)
            normalized = Parse(json.dumps(payload), AgentCard())
        except (ParseError, TypeError, ValueError, AttributeError) as error:
            # Protobuf errors can include card values. The batch diagnostic crosses the host boundary.
            raise TypeError(f"Failed to parse AgentCard dict ({type(error).__name__})") from error
        logger.info("[Transport] Auto-normalized dict AgentCard -> {}", normalized.name or "<unknown>")
        return normalized

    @classmethod
    def validate_agent_cards(
        cls, agent_cards: List[Any], *,
        infer_security_requirements: bool = False,
    ) -> List[Any]:
        """Decode and validate a selected batch without constructing a transport."""
        return list(cls._build_card_map(
            agent_cards, infer_security_requirements=infer_security_requirements,
        ).values())

    @classmethod
    def _build_card_map(
        cls, agent_cards: List[Any], *, infer_security_requirements: bool = False,
    ) -> Dict[str, Any]:
        cards: Dict[str, Any] = {}
        errors: list[str] = []
        first_index: dict[str, int] = {}
        parse_errors = 0
        for index, raw_card in enumerate(agent_cards):
            name = agent_card_name(raw_card)
            has_name = name is not None and bool(name.strip())
            if has_name:
                first = first_index.setdefault(name, index)
                if first != index:
                    errors.append(
                        f"card[{index}]: Duplicate AgentCard name: {name} "
                        f"(dispatch is ambiguous with card[{first}])"
                    )
            try:
                card = cls._normalize_card(raw_card, infer_security_requirements)
            except TypeError as error:
                errors.append(f"card[{index}] ({name!r}): {error}")
                parse_errors += 1
                continue
            if card is None:
                errors.append(f"card[{index}]: AgentCard must not be null")
                continue
            if not has_name:
                errors.append(f"card[{index}]: AgentCard name must not be blank and must be a string")
            elif index == first_index[name]:
                cards[name] = card
            capabilities = getattr(card, "capabilities", None)
            if capabilities is None or (
                hasattr(card, "HasField") and not card.HasField("capabilities")
            ):
                errors.append(f"card[{index}]: AgentCard capabilities are required: {name}")
            if not list(getattr(card, "supported_interfaces", ()) or ()):
                errors.append(f"card[{index}]: AgentCard supported_interfaces are required: {name}")
        if errors:
            error_type = TypeError if parse_errors == len(errors) else ValueError
            raise error_type("Invalid AgentCard batch: " + "; ".join(errors))
        return cards

    # ------------------------------------------------------------------
    # Accessors
    # ------------------------------------------------------------------

    @property
    def agent_names(self) -> List[str]:
        return list(self._card_map.keys())

    @property
    def httpx_client(self) -> httpx.AsyncClient:
        return self._httpx_client

    @property
    def send_timeout_seconds(self) -> int:
        return self._send_timeout_seconds

    @property
    def task_poll_interval_seconds(self) -> float:
        """Fallback poll interval used only after a response stream is interrupted.

        While the SSE stream is alive this interval is unused; it exists so a task
        that is still running on the remote side is not abandoned (or cancelled)
        merely because an intermediary dropped the connection.
        """
        return self._task_poll_interval_seconds

    @property
    def notification_ack_timeout_seconds(self) -> float:
        """How long to wait for the first Notification-T acknowledgement.

        Governs only the initial ACK; it does not bound SSE idleness afterwards.
        """
        return self._notification_ack_timeout_seconds

    def get_card(self, agent_name: str):
        return self._card_map.get(agent_name)

    def update_agent_cards(self, agent_cards: List[Any]):
        cards = self._build_card_map(agent_cards)
        self._auth_manager.update_agent_cards(list(cards.values()))
        self._card_map = cards
        # Cached clients captured the previous cards, protocol bindings and
        # interceptor set, so they must not outlive the update.
        self._a2a_clients.clear()

    @staticmethod
    def validate_content_extensions(agent_card, content: MessageContent) -> None:
        """Reject missing required and undeclared activated extensions."""
        declared = getattr(
            getattr(agent_card, "capabilities", None), "extensions", ()
        ) or ()
        declared_uris = {extension.uri for extension in declared}
        undeclared = set(content.extensions) - declared_uris
        if undeclared:
            raise ValueError(f"Extension not declared by AgentCard: {sorted(undeclared)[0]}")
        missing = [
            extension.uri for extension in declared
            if getattr(extension, "required", False)
            and extension.uri not in content.extensions
        ]
        if missing:
            raise ValueError(f"Required extension not activated: {missing[0]}")

    # ------------------------------------------------------------------
    # Wire-level send primitives (shared by both facades)
    # ------------------------------------------------------------------

    def create_a2a_client(self, agent_card):
        if self._closed:
            raise RuntimeError("Transport is closed")
        requires_auth = bool(
            agent_card.security_schemes and agent_card.security_requirements
        )
        if (
            requires_auth
            and self._auth_provider is None
            and not self._auth_manager.has_credentials(agent_card.name)
        ):
            raise RuntimeError(
                f"Agent {agent_card.name} declares authentication but no credentials are configured"
            )
        interfaces = [
            iface for iface in agent_card.supported_interfaces
            if iface.protocol_binding
        ]
        if self._preferred_protocol and interfaces:
            matched = [
                iface for iface in interfaces
                if iface.protocol_binding.upper() == self._preferred_protocol.upper()
            ]
            if matched:
                interfaces = matched
            else:
                raise ValueError(
                    f"Preferred protocol {self._preferred_protocol} is not declared "
                    f"by AgentCard for {agent_card.name}"
                )
        elif self._preferred_protocol and not interfaces:
            if self._preferred_protocol.upper() not in {"HTTP+JSON", "JSONRPC"}:
                raise ValueError(
                    f"Preferred protocol {self._preferred_protocol} is not declared "
                    f"by AgentCard for {agent_card.name}"
                )
        protocol_bindings = (
            [iface.protocol_binding for iface in interfaces]
            or ["HTTP+JSON", "JSONRPC"]
        )
        streaming = (
            agent_card.capabilities.streaming if agent_card.capabilities else False
        )
        config = ClientConfig(
            httpx_client=self._httpx_client,
            supported_protocol_bindings=protocol_bindings,
            grpc_channel_factory=self._grpc_channels.channel_for,
            streaming=streaming,
        )
        interceptors = self._auth_manager.get_interceptors(agent_card.name)
        if self._auth_provider is not None:
            from workflow_engine.client.auth_manager import AuthProviderInterceptor
            interceptors = list(interceptors) + [AuthProviderInterceptor(
                self._auth_provider, agent_card.name)]
        selected_interface = interfaces[0] if interfaces else None
        interceptors = list(interceptors) + [ProtocolLoggingInterceptor(
            agent_card.name,
            getattr(selected_interface, "url", "") or "?",
            getattr(selected_interface, "protocol_version", "") or "",
        )]
        logger.info(f"[Transport] Created A2A client for {agent_card.name}: protocol={protocol_bindings}, streaming={streaming}, interceptors={len(interceptors)}")
        return ClientFactory(config).create(agent_card, interceptors=interceptors)

    @staticmethod
    def _plain(value):
        if isinstance(value, dict) or hasattr(value, "items"):
            return {str(key): A2ATransport._plain(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [A2ATransport._plain(item) for item in value]
        return value

    def build_send_request(
        self,
        content: MessageContent,
        context_id: Optional[str],
        task_id: Optional[str] = None,
    ):
        """Wrap final business content in an engine-owned A2A message envelope."""
        if not isinstance(content, MessageContent):
            raise TypeError("content must be MessageContent")
        request_msg = Message(
            message_id=str(uuid.uuid4()),
            context_id=context_id or self._context_id,
            task_id=task_id or "",
            role=Role.ROLE_USER,
            extensions=list(content.extensions),
        )
        for part in content.parts:
            request_msg.parts.add().CopyFrom(part)
        if content.metadata:
            metadata = Struct()
            metadata.update(self._plain(content.metadata))
            request_msg.metadata.CopyFrom(metadata)
        return SendMessageRequest(message=request_msg)

    async def consume_stream(
        self, client, send_req,
        on_intermediate: Optional[Callable[[str, Dict[str, Any]], None]] = None,
        agent_name: str = "",
    ):
        """Reduce a response stream to its final task and structured evidence."""
        result = _stream_events.StreamResult(deduplicate_messages=True)
        received_event = False
        async for response in client.send_message(send_req):
            received_event = True
            self.log_response_event(agent_name, response)
            for kind, event in result.send_events(response, agent_name):
                if on_intermediate is not None:
                    on_intermediate(kind, event)
        if not received_event:
            from workflow_engine.client.remote_error import EmptyA2AStreamError

            raise EmptyA2AStreamError("A2A response stream ended without an event")
        return result.result()

    @staticmethod
    def log_response_event(agent_name: str, response) -> None:
        """Log one real A2A stream payload in its received protobuf shape."""
        fields = (
            ("task", "Task"),
            ("message", "Message"),
            ("status_update", "TaskStatusUpdateEvent"),
            ("artifact_update", "TaskArtifactUpdateEvent"),
        )
        for field, event_type in fields:
            if not response.HasField(field):
                continue
            payload = getattr(response, field)
            A2ATransport._log_response_payload(agent_name, event_type, payload)
            return

    parse_stream_event = staticmethod(_stream_events.parse_stream_event)

    @staticmethod
    def _log_response_payload(agent_name: str, event_type: str, payload) -> None:
        try:
            body = MessageToJson(payload, ensure_ascii=False, indent=2)
        except (TypeError, ValueError) as exc:
            logger.warning(
                f"[Transport] MessageToJson {event_type} failed: "
                f"{type(exc).__name__}: {exc}"
            )
            body = str(payload)
        log_response(agent_name, event_type, body)

    # ------------------------------------------------------------------
    # Parsing helpers (static)
    # ------------------------------------------------------------------

    _struct_dict = staticmethod(_stream_events._struct_dict)

    _message_content = staticmethod(_stream_events._message_content)



    _extract_task_state = staticmethod(_stream_events._extract_task_state)


    _failure_from_state = staticmethod(_stream_events._failure_from_state)

    @staticmethod
    def get_extension_uris(agent_card) -> List[str]:
        """Return the extension URIs an AgentCard advertises.

        Public because the extension facades must validate against exactly the
        same set the transport enforces for required extensions.
        """
        uris = []
        exts = getattr(
            getattr(agent_card, "capabilities", None), "extensions", None
        ) or []
        for ext in exts:
            uri = getattr(ext, "uri", "")
            if uri:
                uris.append(uri)
        return uris

    # Backwards-compatible alias; prefer the public get_extension_uris().
    _get_extensions = get_extension_uris

    def client_for(self, agent_name: str):
        """Return the A2A client for an agent, building it once and caching it.

        Client construction resolves protocol bindings, the interceptor chain and
        authentication state, so rebuilding it for every send, task poll or
        cancellation repeated that work on each call. The cache is dropped by
        :meth:`update_agent_cards`.
        """
        card = self.get_card(agent_name)
        if card is None:
            raise RuntimeError(f"Agent not found: {agent_name}")
        client = self._a2a_clients.get(agent_name)
        if client is None:
            client = self.create_a2a_client(card)
            self._a2a_clients[agent_name] = client
        return client

    def _client_for(self, agent_name: str):
        return self.client_for(agent_name)

    _result_from_task = staticmethod(_stream_events._result_from_task)

    async def get_task(self, agent_name: str, task_id: str) -> SendMessageResult:
        task = await self._client_for(agent_name).get_task(GetTaskRequest(id=task_id))
        self._log_response_payload(agent_name, "Task", task)
        return self._result_from_task(task)

    async def list_tasks(self, agent_name: str, request=None):
        response = await self._client_for(agent_name).list_tasks(
            request or ListTasksRequest()
        )
        self._log_response_payload(agent_name, "ListTasksResponse", response)
        return response

    async def cancel_task(self, agent_name: str, task_id: str) -> SendMessageResult:
        task = await self._client_for(agent_name).cancel_task(CancelTaskRequest(id=task_id))
        self._log_response_payload(agent_name, "Task", task)
        return self._result_from_task(task)

    async def subscribe_to_task(
        self,
        agent_name: str,
        task_id: str,
        event_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> SendMessageResult:
        client = self._client_for(agent_name)
        result = _stream_events.StreamResult(deduplicate_messages=False)
        async for response in client.subscribe(SubscribeToTaskRequest(id=task_id)):
            self.log_response_event(agent_name, response)
            event = result.subscription_event(response, agent_name)
            if event_callback is not None:
                event_callback(event)
        return result.result()

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def close(self):
        if self._closed:
            return
        self._closed = True
        self._a2a_clients.clear()
        try:
            await self._grpc_channels.close()
        finally:
            if self._httpx_client and self._owns_httpx_client:
                logger.info("[Transport] Closing httpx client")
                await self._httpx_client.aclose()

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()
