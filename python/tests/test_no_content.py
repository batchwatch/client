# -*- coding: utf-8 -*-
"""The client sends times and token counts. Never a prompt, never a response.

And: output_tokens defaults to null, NEVER 0. Zero is a measurement, absence
is not, and the server prices them differently on purpose - output costs
five to six times as much as input, so a default of zero yields a
systematically too-low saving without anyone able to see it.
"""
from __future__ import annotations

from batchwatch import Batchwatch
from batchwatch.client import ALLOWED_FIELDS, _scrub

SECRET_PROMPT = "SECRET-PROMPT-customer-journal-ssn-0101781234"
SECRET_RESPONSE = "SECRET-COMPLETION-the-diagnosis-is-confidential"


def test_no_prompt_or_response_leaves_the_machine(server):
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        prompt = SECRET_PROMPT                # the user's data, in his own code
        response = SECRET_RESPONSE
        t.done(output_tokens=len(response.split()))
    assert bw.flush(timeout=5.0)

    everything = server.everything_received()
    assert SECRET_PROMPT not in everything
    assert SECRET_RESPONSE not in everything
    assert prompt not in everything

    # Positive control: the recorder WORKS. Without this the test above would
    # also pass if the client had sent nothing at all.
    assert "gpt-5.6-sol" in everything
    assert "9720" in everything


def test_the_body_contains_only_allowed_fields(server):
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    with bw.track("gpt-5.6-sol", input_tokens=9720,
                  endpoint="/v1/chat/completions") as t:
        t.done(output_tokens=4519)
    assert bw.flush(timeout=5.0)

    calls = server.calls_to("/v1/calls")
    assert calls, "the client sent nothing - the test proves nothing"
    for k in calls:
        for name in (k["body"] or {}):
            assert name in ALLOWED_FIELDS, "unknown field sent: " + name


def test_scrub_throws_away_everything_off_the_list():
    """The unit test on the barrier itself. _scrub is the place you point at
    when someone asks how we know a prompt cannot escape."""
    out = _scrub({"model": "m", "prompt": SECRET_PROMPT,
                 "messages": [{"content": SECRET_RESPONSE}], "input_tokens": 5})
    assert out == {"model": "m", "input_tokens": 5}


def test_output_tokens_is_null_and_not_zero_when_unknown(server):
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        t.done()                                    # we do not know them
    assert bw.flush(timeout=5.0)

    patch = server.calls_to("/v1/calls/c_", "PATCH")
    assert patch, "no PATCH - so there is nothing to prove"
    body = patch[-1]["body"]
    assert "output_tokens" in body
    assert body["output_tokens"] is None, "output_tokens became %r" % (
        body["output_tokens"],)


def test_output_tokens_zero_is_sent_as_zero(server):
    """Zero is a valid measured number. We must not turn it into absence."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        t.done(output_tokens=0)
    assert bw.flush(timeout=5.0)
    body = server.calls_to("/v1/calls/c_", "PATCH")[-1]["body"]
    assert body["output_tokens"] == 0


def test_advice_omits_output_tokens_when_not_supplied(server):
    server.responses["/v1/should-i-batch"] = {"verdict": "run_batch"}
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    assert bw.should_batch("gpt-5.6-sol", max_wait="15m") is True
    path = server.calls_to("/v1/should-i-batch")[-1]["path"]
    assert "output_tokens" not in path
    assert "max_wait=15m" in path
    # Positive control on the query building itself.
    bw.advice("gpt-5.6-sol", output_tokens=4519)
    assert "output_tokens=4519" in server.calls_to("/v1/should-i-batch")[-1]["path"]


def test_spooled_measurement_also_has_null(server, tmp_path):
    """The spool writes the full measurement. The null must survive the disk too."""
    import json

    from conftest import closed_port

    path = tmp_path / "spool.jsonl"
    bw = Batchwatch(base_url=closed_port(), token="tk_test", timeout=0.5,
                    spool=str(path))
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        t.done()
    assert bw.flush(timeout=5.0)
    records = [json.loads(l) for l in path.read_text(encoding="utf-8").splitlines() if l.strip()]
    assert len(records) == 1
    assert records[0]["output_tokens"] is None
    assert SECRET_PROMPT not in path.read_text(encoding="utf-8")
