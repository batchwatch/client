# -*- coding: utf-8 -*-
"""Subscribing to outcome alerts from the client.

The server route is per-key: all three calls carry the caller's Bearer
token, and without a key there is no one to bind the subscription to. That
is why THESE methods do NOT fail open like the measurement path - they raise
a clear error, so a user who thinks he subscribed is not left silently
without one.
"""
from __future__ import annotations

import pytest

from batchwatch import Batchwatch, BatchwatchAuthError

# The server's response shapes, taken verbatim from the documented contract
# on /v1/subscriptions (see /docs/alerts): POST returns the created row
# (with a plaintext secret ONLY when the server made it up itself), GET wraps
# the list in {"subscriptions": [...]}, DELETE answers {id, revoked}.
GENERATED_SECRET = "whsec_the_server_made_this_one_up_once"


def test_subscribe_posts_the_path_and_body_and_returns_the_row(server):
    server.responses["/v1/subscriptions"] = {
        "id": 5, "channel": "webhook", "target": "https://example.com/hook",
        "providers": ["openai"], "models": None, "min_severity": "severe",
        "created_at": 111, "has_secret": True,
        "secret": GENERATED_SECRET,
        "secret_note": "stored encrypted; shown only here and never again",
    }
    bw = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0)
    r = bw.subscribe("webhook", "https://example.com/hook",
                     providers="openai", min_severity="severe")

    # We got the row back - including the one-time secret the server generated.
    assert r["id"] == 5
    assert r["secret"] == GENERATED_SECRET

    calls = server.calls_to("/v1/subscriptions", "POST")
    assert len(calls) == 1, "exactly one subscription was not POSTed"
    k = calls[0]
    assert k["path"] == "/v1/subscriptions"
    assert k["headers"]["authorization"] == "Bearer tk_test"
    # The body is built ONLY from the fields that are not None.
    assert k["body"] == {"channel": "webhook", "target": "https://example.com/hook",
                         "providers": "openai", "min_severity": "severe"}
    assert "secret" not in k["body"]
    assert "models" not in k["body"]


def test_subscribe_slack_without_secret(server):
    server.responses["/v1/subscriptions"] = {
        "id": 6, "channel": "slack", "target": "https://hooks.slack.com/x",
        "providers": None, "models": None, "min_severity": None,
        "created_at": 222, "has_secret": False,
    }
    bw = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0)
    r = bw.subscribe("slack", "https://hooks.slack.com/x")

    assert r["channel"] == "slack"
    assert r["has_secret"] is False
    # Slack never gets a secret - and we do not send the field either.
    k = server.calls_to("/v1/subscriptions", "POST")[-1]
    assert k["body"] == {"channel": "slack", "target": "https://hooks.slack.com/x"}
    assert "secret" not in r


def test_subscriptions_gets_the_list(server):
    server.responses["/v1/subscriptions"] = {"subscriptions": [
        {"id": 1, "channel": "webhook", "target": "https://a.example/h",
         "providers": None, "models": None, "min_severity": None,
         "created_at": 1, "last_ok_at": None, "fail_streak": 0, "has_secret": True},
        {"id": 2, "channel": "slack", "target": "https://hooks.slack.com/y",
         "providers": ["openai"], "models": None, "min_severity": "degraded",
         "created_at": 2, "last_ok_at": 9, "fail_streak": 0, "has_secret": False},
    ]}
    bw = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0)
    subs = bw.subscriptions()

    # The method unwraps {"subscriptions": [...]} and returns the list itself.
    assert isinstance(subs, list)
    assert [s["id"] for s in subs] == [1, 2]

    calls = server.calls_to("/v1/subscriptions", "GET")
    assert len(calls) == 1
    assert calls[0]["headers"]["authorization"] == "Bearer tk_test"


def test_subscriptions_empty_list_when_none_exist(server):
    server.responses["/v1/subscriptions"] = {"subscriptions": []}
    bw = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0)
    assert bw.subscriptions() == []


def test_unsubscribe_deletes_by_id(server):
    server.responses["/v1/subscriptions/7"] = {"id": 7, "revoked": True}
    bw = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0)
    r = bw.unsubscribe(7)

    assert r == {"id": 7, "revoked": True}
    calls = server.calls_to("/v1/subscriptions/7", "DELETE")
    assert len(calls) == 1, "exactly one DELETE was not sent"
    assert calls[0]["path"] == "/v1/subscriptions/7"
    assert calls[0]["headers"]["authorization"] == "Bearer tk_test"


def test_without_a_token_it_raises_a_clear_error_and_does_not_call(server):
    """No silent no-op: without a key the subscription is a lie, so we say it."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)          # no token
    assert bw.token is None

    with pytest.raises(BatchwatchAuthError):
        bw.subscribe("webhook", "https://example.com/hook")
    with pytest.raises(BatchwatchAuthError):
        bw.subscriptions()
    with pytest.raises(BatchwatchAuthError):
        bw.unsubscribe(7)

    # And we never reached the network - the error fell before the call.
    assert server.calls == []
