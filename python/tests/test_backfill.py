"""Backfill mapping: the parts that will run against real accounts.

The tool reads a provider's job list and turns it into batchwatch
records. Everything that can go wrong here is silent: a mis-mapped
field produces a plausible number, and a plausible number is exactly
what this project must never publish (#30).

The Gemini shapes below are copied from a LIVE response (2026-08-26),
not from the documentation - the docs contradict themselves on the
state prefix, which is why both spellings are accepted.
"""

from batchwatch.backfill import (
    map_gemini, map_openai, _rfc3339, GEMINI_STATE,
)


def _op(**over):
    md = {
        "model": "models/gemini-2.5-flash",
        "createTime": "2026-08-20T08:30:08.562762336Z",
        "endTime": "2026-08-20T08:33:05.490376642Z",
        "state": "BATCH_STATE_SUCCEEDED",
        "batchStats": {"requestCount": "7"},
    }
    md.update(over)
    return {"name": "batches/abc", "metadata": md, "done": True}


# ------------------------------------------------------------ gemini

def test_gemini_maps_a_real_job():
    rec, why = map_gemini(_op())
    assert why is None
    # "models/" is stripped: our schema stores the bare name.
    assert rec["model"] == "gemini-2.5-flash"
    # The API's provider enum says "google", not "gemini".
    assert rec["provider"] == "google"
    assert rec["status"] == "completed"
    assert rec["requests"] == 7
    assert rec["ended_at"] > rec["started_at"]
    assert rec["ended_at"] - rec["started_at"] == 177


def test_gemini_never_guesses_a_missing_model():
    """A record we cannot identify is skipped, not filled in."""
    rec, why = map_gemini(_op(model=""))
    assert rec is None and "no model" in why


def test_gemini_skips_unfinished_jobs():
    """A running job has no duration. It is not a measurement."""
    rec, why = map_gemini(_op(state="BATCH_STATE_RUNNING"))
    assert rec is None and "still running" in why


def test_gemini_rejects_end_before_start():
    rec, why = map_gemini(_op(endTime="2026-08-20T08:00:00Z"))
    assert rec is None and "before" in why


def test_gemini_accepts_both_documented_state_spellings():
    """Google's guide says JOB_STATE_*, the REST reference BATCH_STATE_*.

    The live answer uses BATCH_STATE_, but both are documented, so both
    are accepted - being right by accident is still being right.
    """
    for spelling in ("BATCH_STATE_SUCCEEDED", "JOB_STATE_SUCCEEDED"):
        rec, why = map_gemini(_op(state=spelling))
        assert why is None and rec["status"] == "completed"
    for spelling in ("BATCH_STATE_EXPIRED", "JOB_STATE_EXPIRED"):
        rec, _ = map_gemini(_op(state=spelling))
        assert rec["status"] == "expired"


def test_gemini_missing_request_count_is_null_not_zero():
    """None means 'not reported'. Zero would be a claim we cannot make."""
    rec, why = map_gemini(_op(batchStats={}))
    assert why is None and rec["requests"] is None


# ------------------------------------------------------------ openai

def test_openai_requires_a_model_from_somewhere():
    """The OpenAI batch object carries no model.

    We do NOT read it out of the output file: that file contains the
    model's responses, and the client never touches a payload.
    """
    b = {"status": "completed", "created_at": 100, "completed_at": 200,
         "endpoint": "/v1/chat/completions", "request_counts": {"total": 3}}
    rec, why = map_openai(b, None)
    assert rec is None and "--model" in why

    rec, why = map_openai(b, "gpt-4o")
    assert why is None and rec["model"] == "gpt-4o"

    # metadata.model is the other honest source
    rec, why = map_openai({**b, "metadata": {"model": "gpt-4o-mini"}}, None)
    assert why is None and rec["model"] == "gpt-4o-mini"


def test_openai_end_time_falls_back_across_terminal_fields():
    for field in ("completed_at", "failed_at", "expired_at", "cancelled_at"):
        b = {"status": "completed", "created_at": 100, field: 250,
             "request_counts": {}}
        rec, why = map_openai(b, "m")
        assert why is None and rec["ended_at"] == 250


# ------------------------------------------------------------ timestamps

def test_rfc3339_truncates_subseconds_and_is_utc():
    a = _rfc3339("2026-08-20T08:30:08.562762336Z")
    b = _rfc3339("2026-08-20T08:30:08Z")
    assert a == b, "sub-second precision changed the answer"
    # A duration computed from two RFC3339 stamps must survive the trip.
    assert _rfc3339("2026-08-20T08:33:05Z") - a == 177


def test_rfc3339_returns_none_rather_than_guessing():
    assert _rfc3339(None) is None
    assert _rfc3339("not a timestamp") is None


def test_every_state_maps_to_a_real_batchwatch_status():
    """Guards against a typo putting an unknown status on the wire."""
    allowed = {"completed", "failed", "expired", "cancelled"}
    assert set(GEMINI_STATE.values()) <= allowed
