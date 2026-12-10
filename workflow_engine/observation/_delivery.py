# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# SPDX-License-Identifier: Apache-2.0

"""HTTP batch encoding, acknowledgement and retry hints for execution reporting."""

import json

import httpx


# Conflicts that no retry can resolve for this run: the center already holds a different event
# under the same sequence, the run is closed, or this host is not allowed to report it. Retrying
# would only hold the spool hostage, so the run is set aside as rejected instead.
FINAL_CONFLICTS = frozenset({
    "EXECUTION_CLOSED", "OWNER_MISMATCH", "PSOP_FORBIDDEN", "SOURCE_MISMATCH",
    "EVENT_ID_CONFLICT", "SEQUENCE_OR_EVENT_ID_CONFLICT", "TERMINAL_SEQUENCE_CONFLICT",
    "START_REQUIRED", "REVISION_NOT_FOUND",
})


def _body(response):
    """The center's JSON body as a dict: the acknowledgement, or a problem document.

    Anything that is not a JSON object (empty body, malformed JSON, an array) yields ``{}``,
    which the acknowledgement check rejects and which carries no reason code for a refusal.
    """
    try:
        body = response.json()
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}


def _retry_after(response):
    """The retry delay the center asked for, bounded so a bad hint cannot stall reporting."""
    retry = response.headers.get("Retry-After", "1")
    return min(120, int(retry)) if retry.isdecimal() and len(retry) < 6 else 1


# Returned by a post that never reached the center: the batch stays spooled and is retried.
_NOT_SENT = object()


class _Batch:
    """The oldest pending events of one run, up to the center's per-request limits."""

    #: Events in one batch; the center's per-request limit is 100.
    MAX_EVENTS = 50
    #: Bytes in one batch; the center's per-request limit is 1 MiB.
    MAX_BYTES = 900 * 1024

    def __init__(self, events, paths):
        self.events = events
        self.paths = paths
        self.execution_id = events[0]["subject"] if events else None

    @classmethod
    def load(cls, folder):
        events, paths, total_bytes = [], [], 0
        for path in sorted(folder.glob("*.json"))[: cls.MAX_EVENTS]:
            try:
                blob = path.read_bytes()
            except FileNotFoundError:
                continue
            if events and total_bytes + len(blob) > cls.MAX_BYTES:
                break
            events.append(json.loads(blob))
            paths.append(path)
            total_bytes += len(blob)
        return cls(events, paths)


def _valid_ack(ack, batch):
    """Whether the acknowledgement accounts for exactly this batch of this run."""
    return (isinstance(ack, dict)
            and ack.get("execution_id") == batch.execution_id
            and type(ack.get("accepted")) is int and type(ack.get("duplicates")) is int
            and ack["accepted"] >= 0 and ack["duplicates"] >= 0
            and ack["accepted"] + ack["duplicates"] == len(batch.events))


def post_batch(client, endpoint, credential, batch):
    """Post a batch, renewing the credential once if the center refuses it.

    Returns the centre's response, or ``_NOT_SENT`` when the request never got there.
    """
    headers = {"Content-Type": "application/cloudevents-batch+json"}
    headers.update({name: batch.events[0][name] for name in ("traceparent", "tracestate")
                    if name in batch.events[0]})

    def post(authentication):
        try:
            return client.post(endpoint, json=batch.events, headers=authentication | headers)
        except httpx.HTTPError:
            return _NOT_SENT

    authentication = credential.headers()
    response = post(authentication)
    if (response is not _NOT_SENT and response.status_code == 401
            and credential.refused(authentication)):
        # The credential expired early or was revoked: ask once more for this batch.
        response = post(credential.headers())
    return response
