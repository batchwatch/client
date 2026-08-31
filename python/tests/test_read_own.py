# -*- coding: utf-8 -*-
"""Reading your own contributions and key status from the client.

Both routes are per-key: they carry the caller's Bearer token, and without a
key there is nothing to read. So - like the subscription methods, and unlike
the measurement path - they do NOT fail open: they raise a clear error rather
than return an empty answer that a caller would misread as "no contributions".

The response shapes here are taken verbatim from the documented contract
(docs/api/ingest.md -> GET /v1/calls/mine, docs/api/keys.md ->
GET /v1/keys/current). The client returns the server's row untouched; nothing
is renamed.
"""
from __future__ import annotations

import pytest

from batchwatch import Batchwatch, BatchwatchAuthError


def test_my_calls_gets_the_path_and_returns_the_row_verbatim(server):
    server.responses["/v1/calls/mine"] = {
        "label": "prod-pipeline",
        "count": 1,
        "next": None,
        "calls": [
            {"id": "c_684f85eb12f34bf3b365", "mode": "batch",
             "provider": "anthropic", "model": "claude-haiku-4-5",
             "status": "completed", "duration_s": 2460, "excluded": False},
        ],
        "note": "Everything we hold that came from this key.",
    }
    bw = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0)
    r = bw.my_calls()

    # The row comes back untouched - keys are not renamed.
    assert r["count"] == 1
    assert r["next"] is None
    assert r["calls"][0]["model"] == "claude-haiku-4-5"

    calls = server.calls_to("/v1/calls/mine", "GET")
    assert len(calls) == 1, "exactly one GET /v1/calls/mine was not sent"
    assert calls[0]["path"] == "/v1/calls/mine"          # no query when unset
    assert calls[0]["headers"]["authorization"] == "Bearer tk_test"


def test_my_calls_passes_after_and_limit_as_query(server):
    server.responses["/v1/calls/mine"] = {"count": 0, "next": None, "calls": []}
    bw = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0)
    bw.my_calls(after=1787666964, limit=100)

    path = server.calls_to("/v1/calls/mine", "GET")[-1]["path"]
    assert "after=1787666964" in path
    assert "limit=100" in path


def test_key_status_gets_the_path_and_returns_the_row_verbatim(server):
    server.responses["/v1/keys/current"] = {
        "label": "prod-pipeline", "tier": "contributor",
        "contributing": True, "recent_measurements": 7, "required": 5,
        "window_days": 7, "delayed_by_s": 300, "live": False,
        "quota": {"calls_used": 0, "calls_limit": 10000,
                  "calls_left": 10000, "window": "7 days"},
    }
    bw = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0)
    r = bw.key_status()

    assert r["tier"] == "contributor"
    assert r["contributing"] is True
    assert r["quota"]["calls_left"] == 10000

    calls = server.calls_to("/v1/keys/current", "GET")
    assert len(calls) == 1
    assert calls[0]["headers"]["authorization"] == "Bearer tk_test"


def test_without_a_token_both_raise_and_do_not_call(server):
    """No silent empty answer: without a key there is nothing to read."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)          # no token
    assert bw.token is None

    with pytest.raises(BatchwatchAuthError):
        bw.my_calls()
    with pytest.raises(BatchwatchAuthError):
        bw.key_status()

    # The error fell before any network call.
    assert server.calls == []
