# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# SPDX-License-Identifier: Apache-2.0

"""Bind the sender's credentials to the reporting endpoint."""

import asyncio
from concurrent.futures import TimeoutError as FuturesTimeoutError
from threading import Lock

import httpx

from workflow_engine.registry.http_auth import (
    BearerAuth, HttpHeaderProvider, OrchestrationAccountAuth, bearer_headers, validated_headers,
)


def _host_loop():
    """The host's running event loop, where an async credential is asked for its headers."""
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


class _Credential:
    """What the sender thread asks of whatever authenticates the host to the center.

    A credential is built for one reporting endpoint and every use names it, so one that belongs
    to a single center gets to refuse another on each use, including when it answers from a cache.
    """

    def headers(self) -> dict[str, str]:
        """The authentication headers for the next batch."""
        raise NotImplementedError

    def refused(self, sent: dict[str, str]) -> bool:
        """Report that the center refused ``sent``; tell whether asking again may differ."""
        raise NotImplementedError


def _on_host_loop(request, loop):
    """Run ``request()`` on the host's event loop and return the headers it produced.

    The sender runs on its own thread without an event loop, so an async provider can only be
    asked there. A provider's own exception text is not repeated: like every other management
    request, the SDK assumes it may hold credentials.
    """
    if loop is None or loop.is_closed():
        raise RuntimeError("Execution reporting needs the host's event loop to ask its auth provider")
    future = asyncio.run_coroutine_threadsafe(request(), loop)
    try:
        return future.result(timeout=30)
    except FuturesTimeoutError:
        future.cancel()
        raise RuntimeError("Execution reporting timed out asking its auth provider") from None
    except Exception:  # noqa: BLE001 -- the provider's message may hold credentials
        raise RuntimeError("Execution reporting could not ask the auth provider") from None


class _TokenCredential(_Credential):
    """A host token the center issued independently: a fixed one, or one supplied on demand.

    A supplier may replace a token without rebuilding the reporter. Retry a refused batch
    only if the supplier now has a different credential.
    """

    def __init__(self, token):
        self._token = token

    def headers(self):
        return bearer_headers(self._token() if callable(self._token) else self._token)

    def refused(self, sent):
        return callable(self._token) and self.headers() != sent


class _ProviderCredential(_Credential):
    """Ask a management header provider for headers on the host's event loop.

    The provider is handed the reporting endpoint and returns the headers it would send there,
    exactly as it does for a PSOP search or load; they are forwarded checked, not rewritten. A
    host that reaches the center through any scheme therefore reports through the same one.
    """

    def __init__(self, auth: HttpHeaderProvider, endpoint, loop, verify=True):
        self._auth = auth
        self._endpoint = endpoint
        self._loop = loop
        self._verify = verify
        self._lock = Lock()

    def headers(self):
        with self._lock:
            return validated_headers(_on_host_loop(self._request, self._loop))

    def refused(self, sent):
        """Let the provider drop what the center refused; a retry follows only if it agrees."""
        invalidate = getattr(self._auth, "invalidate", None)
        try:
            return invalidate is not None and invalidate(self._endpoint, dict(sent)) is True
        except Exception:  # noqa: BLE001 -- a provider's exception may hold credentials
            raise RuntimeError("Execution reporting could not refresh its credentials") from None

    async def _request(self):
        # The endpoint says where these headers are going; an account provider still logs in at
        # its own center. Reporting's TLS trust applies here too, or a private CA would let every
        # report through once and nothing after.
        async with httpx.AsyncClient(follow_redirects=False, verify=self._verify) as client:
            return await self._auth.headers(self._endpoint, client)


class _AccountCredential(_ProviderCredential):
    """An account session, which can lend its current token without a trip to the event loop.

    Logging in separately would spend a second login per host start against the center's login
    rate limit, so this borrows the token the provider already holds and renews through the
    provider only when it holds none.
    """

    def __init__(self, auth, endpoint, loop, verify=True):
        super().__init__(auth, endpoint, loop, verify)
        self._account = auth

    def headers(self):
        # Lent for this endpoint or not at all: an account's token never travels to a center the
        # account does not belong to, whichever path hands it over.
        token = self._account.cached_token(self._endpoint)
        return bearer_headers(token) if token is not None else super().headers()


def _credential_for(auth, endpoint, loop, verify=True):
    """The sender thread's credential for what the host configured.

    A token, an account session and any other provider each get the adapter that asks them the
    only way they can answer.
    """
    if isinstance(auth, (str, BearerAuth)):
        return _TokenCredential(auth if isinstance(auth, str) else lambda: auth.token)
    if isinstance(auth, OrchestrationAccountAuth):
        return _AccountCredential(auth, endpoint, loop, verify)
    return _ProviderCredential(auth, endpoint, loop, verify)
