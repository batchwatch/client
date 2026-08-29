# -*- coding: utf-8 -*-
"""The idempotency key on submission (#30).

WHAT IS TESTED: the dataset does not count the same job twice because a
client dies and replays its spool.

The server dedups on an Idempotency-Key. The guard works ONLY if the replay
carries the SAME key as the first attempt. A fresh key per send would give
two different keys -> no dedup -> the bug is not fixed. So we test two things:

  (a) the key is SET on the write (/v1/calls and /v1/calls/complete), and
  (b) it is the SAME when the record is sent again from the spool.
"""
from __future__ import annotations

import json
import os

from conftest import closed_port

from batchwatch import Batchwatch
from batchwatch.client import _idem_complete, _idem_start


def _lines(path):
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        return [json.loads(l) for l in f if l.strip()]


def test_the_start_call_carries_an_idempotency_key(server):
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        t.done(output_tokens=4519)
    assert bw.flush(timeout=5.0)

    start = server.calls_to("/v1/calls", "POST")
    assert start, "no POST /v1/calls - so there is nothing to prove"
    key = start[-1]["headers"].get("idempotency-key")
    assert key, "the start call sent no idempotency-key"
    assert key.startswith("bw-start-")


def test_the_complete_fallback_carries_a_key(server):
    """When the start call never lands, the whole measurement is sent as
    complete - that path must carry a key too."""
    # No /v1/calls response with an id -> the client falls back to complete.
    server.responses["/v1/calls"] = {}          # no "id" in the response
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        t.done(output_tokens=4519)
    assert bw.flush(timeout=5.0)

    complete = server.calls_to("/v1/calls/complete", "POST")
    assert complete, "no complete fallback"
    key = complete[-1]["headers"].get("idempotency-key")
    assert key, "the complete fallback sent no idempotency-key"
    assert key.startswith("bw-complete-")


def test_replay_from_spool_carries_the_SAME_key(tmp_path, server):
    """The core of #30. A record sitting in the spool and sent twice must
    carry the SAME key both times, or the server does not dedup."""
    path = str(tmp_path / "spool.jsonl")

    # 1) Server down: the measurement lands in the spool.
    down = Batchwatch(base_url=closed_port(), token="tk_test", timeout=0.5,
                      spool=path)
    with down.track("gpt-5.6-sol", input_tokens=100) as t:
        t.done(output_tokens=40)
    assert down.flush(timeout=5.0)
    records = _lines(path)
    assert len(records) == 1, "the measurement did not reach the spool"

    # 2) The expected key is a pure function of the record on disk.
    expected = _idem_complete(records)
    assert expected and expected.startswith("bw-complete-")

    # 3) First replay: the key is set, and it is the expected one.
    up = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0,
                    spool=path)
    assert up.flush_spool() == 1
    calls1 = server.calls_to("/v1/calls/complete", "POST")
    assert calls1
    key1 = calls1[-1]["headers"].get("idempotency-key")
    assert key1 == expected

    # 4) A DIFFERENT client replays the SAME record (simulating that the first
    #    response was lost, so the record still sits there). The key must match.
    path2 = str(tmp_path / "spool2.jsonl")
    with open(path2, "w", encoding="utf-8") as f:
        f.write(json.dumps(records[0]) + "\n")
    again = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0,
                       spool=path2)
    assert again.flush_spool() == 1
    calls2 = server.calls_to("/v1/calls/complete", "POST")
    key2 = calls2[-1]["headers"].get("idempotency-key")
    assert key2 == key1, (
        "the replay used a different key (%r != %r) - #30 not fixed"
        % (key2, key1))


def test_the_key_is_deterministic_without_sending():
    """Pure unit test: same record -> same key, every time."""
    record = {"provider": "openai", "model": "gpt-5.6-sol", "mode": "batch",
              "started_at": "2026-08-25T10:00:00Z",
              "ended_at": "2026-08-25T10:04:00Z", "status": "completed"}
    assert _idem_start(record) == _idem_start(dict(record))
    assert _idem_complete([record]) == _idem_complete([dict(record)])
    # And the keys honour the server's contract: non-empty, <=255, no control chars.
    for k in (_idem_start(record), _idem_complete([record])):
        assert 0 < len(k) <= 255
        assert all(ord(c) >= 0x20 and ord(c) != 0x7f for c in k)


def test_distinct_same_second_measurements_get_different_start_keys():
    """Regression for the live 409 body_differs collision.

    started_at is second-resolution, so two DISTINCT same-second measurements
    of the same provider+model must NOT share a start key, or the server
    refuses the second write and it is lost (same key + different body is
    exactly what the server rejects). Hashing the full body keeps them apart,
    while an identical body still hashes the same so #30's exactly-once
    guarantee holds.
    """
    def rec(input_tokens):
        return {"provider": "openai", "model": "gpt-5.6-sol", "mode": "batch",
                "started_at": "2026-08-25T10:00:00Z",
                "input_tokens": input_tokens}

    key_a = _idem_start(rec(100))
    key_b = _idem_start(rec(999))
    assert key_a.startswith("bw-start-") and key_b.startswith("bw-start-"), (
        "keys lost the readable prefix: %r / %r" % (key_a, key_b))
    assert key_a != key_b, (
        "two distinct same-second measurements shared a start key (%r) - the "
        "server would 409 the second and drop it" % (key_a,))

    # An identical body still hashes to the same key (retry / replay dedup).
    assert _idem_start(rec(100)) == key_a, (
        "an identical body produced a different key - dedup would break")
