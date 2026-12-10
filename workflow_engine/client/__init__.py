# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# All Rights Reserved.
#
# SPDX-License-Identifier: Apache-2.0
#
#    Licensed under the Apache License, Version 2.0 (the "License"); you may
#    not use this file except in compliance with the License. You may obtain
#    a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
#    WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
#    License for the specific language governing permissions and limitations
#    under the License.


from workflow_engine.client.engine_client import WorkflowEngineClient
from workflow_engine.client.a2a_transport import A2ATransport
from workflow_engine.client._failure_mapping import map_task_failure
from workflow_engine.client.extension_sender import (
    ExtensionSender, NotificationHeartbeat, NotificationSubscription,
)
from workflow_engine.client.auth_manager import AuthManager
from workflow_engine.client.ssl_context import create_ssl_context
from workflow_engine.client.credential_service import AgentCredentialService, AgentAuthManager, CustomAuthInterceptor
from workflow_engine.client.extensions import A2ATExtension
from workflow_engine.client.a2at_messages import A2atMessages
from workflow_engine.client.credential_crypto import encrypt, decrypt_if_needed
from workflow_engine.client.env_file_loader import load_to_environ
from workflow_engine.client.auth_provider import AuthProvider
from workflow_engine.client.auth_manager import AuthProviderInterceptor
from workflow_engine.client.extension_interceptor import ExtensionInterceptor
from workflow_engine.client.agentcard_normalizer import normalize_agent_dict

from workflow_engine.client.protocol_logger import (
    log_request, log_response, register_sensitive_header,
)
from workflow_engine.client.stub_engine_client import StubWorkflowEngineClient

__all__ = [
    "WorkflowEngineClient", "A2ATransport", "ExtensionSender", "map_task_failure",
    "NotificationHeartbeat", "NotificationSubscription", "AuthManager",
    "create_ssl_context", "AgentCredentialService", "AgentAuthManager",
    "CustomAuthInterceptor", "ExtensionInterceptor", "normalize_agent_dict",
    "A2ATExtension", "A2atMessages", "encrypt", "decrypt_if_needed", "load_to_environ",
    "AuthProvider", "AuthProviderInterceptor",
    "log_request", "log_response", "register_sensitive_header", "StubWorkflowEngineClient",
]
