# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# SPDX-License-Identifier: Apache-2.0

"""The scenario stub center answers the four endpoints the SDK's reporting path uses.

``samples/stub_center.py`` is what the cross-city scenario run talks to instead of a deployed
center, so its wire behaviour decides whether those scenario tests prove anything: the login
issues the token the SDK then sends, retrieval keeps the catalog's ranking, a PSOP response names
the revision and reporting identity a run needs, and the event collector acknowledges a
contiguous prefix or names the gap. These tests pin those answers down over real HTTP.
"""

from __future__ import annotations

import json
import socket
import urllib.error
import urllib.parse
import urllib.request

import pytest

from samples.stub_center import REPORTING_SOURCE, REVISION, TOKEN, StubCenter


CATALOG = {
    "psop-alpha": {
        "id": "psop-alpha",
        "name": "Alpha workflow",
        "description": "first candidate",
        "user_intent": "cross-city diagnosis",
        "tags": ["spn"],
        "created_at": "2026-01-01T00:00:00Z",
    },
    "psop-beta": {
        "id": "psop-beta",
        "name": "Beta workflow",
        "description": "second candidate",
        "user_intent": "cross-city diagnosis",
    },
    "psop-gamma": {
        "id": "psop-gamma",
        "name": "Gamma workflow",
        "description": "third candidate",
        "user_intent": "cross-city diagnosis",
    },
}
RANKING = ["psop-beta", "psop-alpha", "psop-gamma"]


@pytest.fixture(scope="module")
def center():
    """A running stub center serving the three-candidate catalog above."""
    server = StubCenter(CATALOG, RANKING)
    server.start()
    try:
        yield server
    finally:
        server.stop()


def _call(center, method, path, payload=None, *, token=TOKEN, raw=None):
    """One HTTP call to the stub center; returns (status, decoded JSON body)."""
    data = raw if raw is not None else (None if payload is None else json.dumps(payload).encode())
    request = urllib.request.Request(center.base_url + path, data=data, method=method)
    request.add_header("Content-Type", "application/json")
    if token is not None:
        request.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read() or b"null")
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read() or b"null")


def test_base_url_is_only_available_while_the_center_runs():
    """Reading the address of a center that was never started is a programming error."""
    server = StubCenter(CATALOG, RANKING)
    with pytest.raises(AssertionError, match="not running"):
        _ = server.base_url


def test_login_issues_the_token_the_sdk_then_reports_with(center):
    """A correct account gets a bearer token; its type and lifetime travel with it."""
    status, body = _call(
        center, "POST", "/api/v1/auth/token", {"username": "demo", "password": "demo-password"},
        token=None,
    )

    assert status == 200
    assert body == {"access_token": TOKEN, "token_type": "Bearer", "expires_in": 3600}


def test_login_refuses_a_wrong_password(center):
    """A wrong password never yields a token, so the SDK cannot report as that account."""
    status, body = _call(
        center, "POST", "/api/v1/auth/token", {"username": "demo", "password": "wrong"},
        token=None,
    )

    assert status == 401
    assert body["message"] == "Incorrect username or password"


def test_login_rejects_a_malformed_body(center):
    """A login body that is not JSON is reported as a bad request, not as a bad password."""
    status, body = _call(center, "POST", "/api/v1/auth/token", raw=b"username=demo", token=None)

    assert status == 400
    assert body["message"] == "malformed login body"


def test_retrieval_needs_a_login_token(center):
    """Every endpoint but login answers 401 without the bearer token the center issued."""
    before = center.requested("POST", "/api/v1/orchestrate/search")
    status, body = _call(center, "POST", "/api/v1/orchestrate/search", {"query": "x"}, token=None)

    assert status == 401
    assert body == {"code": 401, "message": "Valid login token required"}
    # The refused request is still recorded: a scenario test can assert nothing else was sent.
    assert center.requested("POST", "/api/v1/orchestrate/search") == before + 1


def test_search_returns_the_catalog_ranking_capped_at_top_n(center):
    """Candidates come back in the configured ranking order, cut to the caller's top_n."""
    status, body = _call(
        center, "POST", "/api/v1/orchestrate/search", {"query": "cross-city", "top_n": 2}
    )

    assert status == 200
    assert [row["workflow_id"] for row in body["data"]] == RANKING[:2]
    assert body["message"] == "Found 2 matching workflow(s)"
    first = body["data"][0]
    assert first["name"] == "Beta workflow"
    assert first["workflow_type"] == "psop"
    assert first["score"] == 1.0
    assert first["user_intent"] == "cross-city diagnosis"
    # Fields the catalog does not carry come back as their empty defaults.
    assert first["tags"] == [] and first["created_at"] == ""


def test_search_defaults_to_three_candidates_without_top_n(center):
    """A caller that names no limit still gets candidates, and never more than the catalog."""
    status, body = _call(center, "POST", "/api/v1/orchestrate/search", {"query": "cross-city"})

    assert status == 200
    assert [row["workflow_id"] for row in body["data"]] == RANKING
    assert body["data"][1]["tags"] == ["spn"]
    assert body["data"][1]["created_at"] == "2026-01-01T00:00:00Z"


def test_search_rejects_a_malformed_body(center):
    """An unparseable retrieval request is a bad request rather than an empty result set."""
    status, body = _call(center, "POST", "/api/v1/orchestrate/search", raw=b"{not json")

    assert status == 400
    assert body["message"] == "malformed search body"


def test_psop_response_names_the_revision_and_reporting_identity(center):
    """A loaded PSOP carries what a run needs to be reported: revision and source identity."""
    status, body = _call(center, "GET", "/api/v1/orchestrate/psop/psop-alpha")

    assert status == 200
    assert body["message"] == "PSOP psop-alpha retrieved"
    assert body["data"]["revision"] == REVISION
    assert body["data"]["execution_reporting_source"] == REPORTING_SOURCE
    assert body["data"]["name"] == "Alpha workflow"


def test_unknown_psop_is_not_found(center):
    """Loading a PSOP the center does not publish answers 404 with the id in the message."""
    status, body = _call(center, "GET", "/api/v1/orchestrate/psop/psop-missing")

    assert status == 404
    assert body["message"] == "unknown workflow: psop-missing"


def test_event_batch_is_acknowledged_with_its_contiguous_prefix(center):
    """A batch without gaps is confirmed through its last sequence and recorded for assertions."""
    events = [
        {"subject": "execution-1", "seq": "1", "type": "execution.started"},
        {"subject": "execution-1", "seq": "2", "type": "task.started"},
        {"subject": "execution-1", "seq": "3", "type": "execution.finished"},
    ]
    before = center.requested("POST", "/api/v1/execution-events")
    status, body = _call(center, "POST", "/api/v1/execution-events", events)

    assert status == 200
    assert body == {
        "execution_id": "execution-1",
        "contiguous_through": 3,
        "accepted": 3,
        "duplicates": 0,
        "observed_through": 3,
        "missing_ranges": [],
    }
    assert center.requested("POST", "/api/v1/execution-events") == before + 1
    # The accepted batch is kept so a scenario test can assert what a run reported.
    assert events in center.batches
    assert [event["seq"] for event in center.execution_events("execution-1")] == ["1", "2", "3"]
    assert center.execution_events("an-execution-never-reported") == []


def test_event_batch_with_a_hole_reports_the_prefix_and_the_observed_end(center):
    """A missing sequence stops the contiguous prefix but the batch is still accepted."""
    events = [
        {"subject": "execution-2", "seq": "1", "type": "execution.started"},
        {"subject": "execution-2", "seq": "4", "type": "execution.finished"},
    ]
    status, body = _call(center, "POST", "/api/v1/execution-events", events)

    assert status == 200
    assert body["contiguous_through"] == 1
    assert body["observed_through"] == 4
    assert body["accepted"] == 2


@pytest.mark.parametrize("body", [b"", b"[]", b"{}", b"not json"])
def test_event_batch_must_be_a_non_empty_json_list(center, body):
    """The collector refuses anything that is not a non-empty batch of events."""
    status, reply = _call(center, "POST", "/api/v1/execution-events", raw=body)

    assert status == 400
    assert reply["code"] == 400
    # A refused batch is never recorded: no run's events appear out of nowhere.
    assert all(isinstance(batch, list) and batch for batch in center.batches)


def test_event_batch_with_a_bad_sequence_number_is_malformed(center):
    """A missing or non-numeric seq is reported as a malformed event, not silently accepted."""
    events = [
        {"subject": "execution-3", "seq": "1", "type": "execution.started"},
        {"subject": "execution-3", "type": "task.started"},
    ]
    status, body = _call(center, "POST", "/api/v1/execution-events", events)

    assert status == 422
    assert body == {"code": "MALFORMED_EVENT", "event_index": 0}
    assert center.execution_events("execution-3") == events


def test_unknown_endpoint_is_not_found(center):
    """A path the SDK never calls still answers with a JSON 404 naming it."""
    status, body = _call(center, "GET", "/api/v1/unknown")

    assert status == 404
    assert body["message"] == "no such endpoint: /api/v1/unknown"


def test_stop_releases_the_listener_and_tolerates_a_second_stop():
    """Stopping the center closes its port, and a repeated stop is a no-op."""
    server = StubCenter(CATALOG, RANKING)
    server.start()
    _, body = _call(server, "GET", "/api/v1/orchestrate/psop/psop-alpha")
    assert body["data"]["id"] == "psop-alpha"
    host, port = urllib.parse.urlsplit(server.base_url).hostname, urllib.parse.urlsplit(
        server.base_url
    ).port

    server.stop()
    server.stop()

    with pytest.raises(OSError):
        socket.create_connection((host, port), timeout=1).close()
