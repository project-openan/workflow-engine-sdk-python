# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# SPDX-License-Identifier: Apache-2.0

"""Own the gRPC channels created for one A2A transport."""

from pathlib import Path
from urllib.parse import urlsplit

from cryptography.hazmat.primitives.serialization import (
    Encoding, NoEncryption, PrivateFormat, load_pem_private_key,
)


class GrpcChannels:
    def __init__(self, verify, ca_path, cert_path, key_path, password, crl_path):
        self._verify = verify
        self._ca_path = ca_path
        self._cert_path = cert_path
        self._key_path = key_path
        self._password = password
        self._crl_path = crl_path
        self._channels = {}

    def channel_for(self, url):
        target = url
        if url.startswith(("http://", "https://", "grpc://", "grpcs://")):
            parsed = urlsplit(url)
            if not parsed.hostname or parsed.path not in ("", "/") or parsed.query or parsed.fragment:
                raise ValueError("A gRPC AgentCard interface must name a channel target")
            if parsed.username or parsed.password:
                raise ValueError("A gRPC AgentCard interface cannot contain credentials")
            if parsed.scheme in ("https", "grpcs") and not self._verify:
                raise ValueError("An explicit TLS gRPC endpoint requires ssl_verify=True")
            target = parsed.netloc
        if target not in self._channels:
            self._channels[target] = self._open(target)
        return self._channels[target]

    def _open(self, target):
        if self._crl_path:
            raise ValueError("CRL configuration is not supported by the default gRPC transport")
        if bool(self._cert_path) != bool(self._key_path):
            raise ValueError("Both client certificate and private key are required for gRPC mTLS")
        if not self._verify and (self._cert_path or self._ca_path):
            raise ValueError("Plaintext gRPC cannot use mTLS or custom CA configuration")
        try:
            import grpc
        except ImportError as error:
            raise ImportError('gRPC requires its optional dependencies. Install "a2a-sdk[grpc]".') from error
        if not self._verify:
            return grpc.aio.insecure_channel(target)

        ca = Path(self._ca_path).read_bytes() if self._ca_path else None
        certificate = Path(self._cert_path).read_bytes() if self._cert_path else None
        key = Path(self._key_path).read_bytes() if self._key_path else None
        if key is not None and self._password:
            key = load_pem_private_key(key, self._password.encode()).private_bytes(
                Encoding.PEM, PrivateFormat.PKCS8, NoEncryption(),
            )
        credentials = grpc.ssl_channel_credentials(ca, key, certificate)
        return grpc.aio.secure_channel(target, credentials)

    async def close(self):
        channels = tuple(self._channels.values())
        self._channels.clear()
        for channel in channels:
            await channel.close()
