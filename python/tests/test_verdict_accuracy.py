# -*- coding: utf-8 -*-
"""Outcome measurement (#101): the advice we gave is attached to the later
completion.

So the server can later show "our p90 held X %% of the time", the client
must remember what it recommended - and attach it to the completion of the
SAME job. The correlation is a documented approximation:
latest-advice-per-model.

No new PII: only the model, the times we already send, and the numbers we
got back from the server ourselves. With no advice we attach nothing - and
certainly not an invented zero.
"""
from __future__ import annotations

from batchwatch import Batchwatch


# The server's should-i-batch response with real percentiles, so there is
# something to quote. verdict=run_batch -> should_batch returns True.
RESPONSE = {"verdict": "run_batch", "p50_s": 1234.0, "p90_s": 5678.0,
            "p95_s": 9000.0}


def _finish(server, field="/v1/calls/c_", method="PATCH"):
    calls = server.calls_to(field, method)
    assert calls, "no completion captured - so the test proves nothing"
    return calls[-1]["body"]


def test_completion_carries_the_advice_after_should_batch(server):
    server.responses["/v1/should-i-batch"] = RESPONSE
    bw = Batchwatch(base_url=server.url, timeout=2.0)

    assert bw.should_batch("gpt-5.6-sol", max_wait="15m") is True

    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        t.done(output_tokens=4519)
    assert bw.flush(timeout=5.0)

    body = _finish(server)
    assert body["acted_verdict"] is True
    assert body["deadline_s"] == 900.0            # 15m -> 900 seconds
    assert body["quoted_p90_s"] == 5678.0
    # p50 is optional but we send it too
    assert body["quoted_p50_s"] == 1234.0


def test_completion_without_prior_advice_carries_nothing(server):
    bw = Batchwatch(base_url=server.url, timeout=2.0)

    # No should_batch call for this model first.
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        t.done(output_tokens=4519)
    assert bw.flush(timeout=5.0)

    body = _finish(server)
    for field in ("acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"):
        assert field not in body, "attached %s with no advice" % field


def test_advice_is_per_model(server):
    """Advice for one model must not land on another model's completion."""
    server.responses["/v1/should-i-batch"] = RESPONSE
    bw = Batchwatch(base_url=server.url, timeout=2.0)

    bw.should_batch("gpt-5.6-sol", max_wait="15m")

    # Finish a COMPLETELY different model - it has no advice.
    with bw.track("claude-4-haiku", input_tokens=100) as t:
        t.done(output_tokens=50)
    assert bw.flush(timeout=5.0)

    body = _finish(server)
    assert "acted_verdict" not in body, "the advice leaked across models"


def test_run_sync_gives_acted_verdict_false(server):
    """A sync recommendation is stored too - acted_verdict is then False, not absence."""
    server.responses["/v1/should-i-batch"] = {"verdict": "run_sync",
                                              "p50_s": 12.0, "p90_s": 34.0}
    bw = Batchwatch(base_url=server.url, timeout=2.0)

    assert bw.should_batch("gpt-5.6-sol", max_wait="5m") is False

    with bw.track("gpt-5.6-sol", input_tokens=10) as t:
        t.done(output_tokens=5)
    assert bw.flush(timeout=5.0)

    body = _finish(server)
    assert body["acted_verdict"] is False
    assert body["deadline_s"] == 300.0
    assert body["quoted_p90_s"] == 34.0


def test_a_missing_percentile_is_omitted_not_invented(server):
    """A response without p90 -> quoted_p90_s is NOT attached (rule #30, no invented 0)."""
    server.responses["/v1/should-i-batch"] = {"verdict": "run_batch", "p50_s": 7.0}
    bw = Batchwatch(base_url=server.url, timeout=2.0)

    bw.should_batch("gpt-5.6-sol", max_wait="15m")
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        t.done(output_tokens=4519)
    assert bw.flush(timeout=5.0)

    body = _finish(server)
    assert body["acted_verdict"] is True
    assert body["quoted_p50_s"] == 7.0
    assert "quoted_p90_s" not in body, "invented a missing p90"


def test_the_advice_fields_are_on_the_allowlist(server):
    """The advice fields pass through _scrub - otherwise they would be filtered out."""
    from batchwatch.client import ALLOWED_FIELDS
    for field in ("acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"):
        assert field in ALLOWED_FIELDS
