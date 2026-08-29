# -*- coding: utf-8 -*-
"""Partial completion (#180): landed / failed / expired, mapped by custom_id.

A real batch is not binary. A job of 20,000 requests comes back with some
landed, some failed per-request, and some never returned before the 24h expiry —
and the gap between "the job completed" and "all 20,000 came back" is where
silent data loss lives. ``job.split()`` separates the three, mapped to the
caller's own objects by ``custom_id`` (never by index), and ``retry_failed()``
resubmits only the failed subset, once.

Fixtures cover all three shapes (DoD 1); the ordering test must fail against a
zip-by-index implementation (DoD 2); ``retry_failed()`` is proven idempotent
(DoD 3); and no expired job ever reports as complete (DoD 5).
"""
from __future__ import annotations

from batchwatch import Batchwatch


# A provider batch output line is {custom_id, response|error}. These build the
# three shapes the card names.

def _ok(cid, value="ok"):
    return {"custom_id": cid, "response": {"status_code": 200, "body": value},
            "error": None}


def _err(cid, msg="boom"):
    return {"custom_id": cid, "response": None, "error": {"message": msg}}


def _http_err(cid, code=500):
    return {"custom_id": cid, "response": {"status_code": code}, "error": None}


class DummyHandle:
    def __init__(self, status="completed"):
        self.id = "batch_partial"
        self.status = status


def _job(server, handle=None):
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    job = bw.batch("gpt-5.6-sol", on_deadline=lambda: "SYNC",
                   poll=lambda h: True, use_p50_cadence=False)
    job.submit(lambda: handle or DummyHandle())
    return bw, job


# ---------------------------------------------------------- shape 1: fully landed

def test_fully_landed_is_complete(server):
    """DoD 1 shape A: every request landed -> complete, nothing failed/expired."""
    _bw, job = _job(server)
    submitted = ["r-1", "r-2", "r-3"]
    results = [_ok("r-1"), _ok("r-2"), _ok("r-3")]

    res = job.split(results=results, custom_ids=submitted)
    assert res.landed == 3
    assert res.failed == 0
    assert res.expired == 0
    assert res.complete is True
    assert sorted(res.landed_ids) == ["r-1", "r-2", "r-3"]


# ------------------------------------------------ shape 2: partial per-request fail

def test_partial_with_per_request_failures_splits_landed_from_failed(server):
    """DoD 1 shape B: some landed, some failed per-request. Both an error field
    and a non-2xx status_code count as failed."""
    _bw, job = _job(server)
    submitted = ["r-1", "r-2", "r-3", "r-4"]
    results = [_ok("r-1"), _err("r-2"), _http_err("r-3", 429), _ok("r-4")]

    res = job.split(results=results, custom_ids=submitted)
    assert res.landed == 2
    assert res.failed == 2
    assert res.expired == 0
    assert sorted(res.landed_ids) == ["r-1", "r-4"]
    assert sorted(res.failed_ids) == ["r-2", "r-3"]
    assert res.complete is False, "a job with failures reported complete"


# ------------------------------------------------------ shape 3: expired outstanding

def test_expired_with_work_outstanding_is_never_complete(server):
    """DoD 1 shape C + DoD 5: requests submitted but never returned are expired.
    A job with outstanding work at expiry must NEVER read as complete."""
    _bw, job = _job(server)
    submitted = ["r-1", "r-2", "r-3", "r-4", "r-5"]
    # Only 1-3 came back before the 24h cutoff; 4 and 5 are outstanding.
    results = [_ok("r-1"), _ok("r-2"), _err("r-3")]

    res = job.split(results=results, custom_ids=submitted)
    assert res.landed == 2
    assert res.failed == 1
    assert res.expired == 2
    assert sorted(res.expired_ids) == ["r-4", "r-5"]
    assert res.complete is False, "an expired job reported as complete - silent loss"
    assert res.total == 5, "the split lost requests: %d != 5" % res.total


# ------------------------------------------------------------------- ordering (DoD 2)

def test_out_of_order_results_map_to_the_right_caller_objects(server):
    """DoD 2: provider ordering is not guaranteed. Results returned out of order
    must map to the correct caller objects — by custom_id, never by index.

    This test is CONSTRUCTED to fail a zip-by-index implementation: the submit
    order and the result order disagree, and the result BODY names the caller
    object it belongs to, so a positional map lands the wrong body on the wrong
    id and the assertion catches it."""
    _bw, job = _job(server)
    submitted = ["alpha", "beta", "gamma"]
    # Results come back in a DIFFERENT order, each body naming its true owner.
    results = [
        _ok("gamma", value="BODY-FOR-GAMMA"),
        _ok("alpha", value="BODY-FOR-ALPHA"),
        _ok("beta", value="BODY-FOR-BETA"),
    ]

    res = job.split(results=results, custom_ids=submitted)

    # The map-back is by id: each caller object gets ITS body, not the one that
    # happened to sit at its submit index.
    assert res.result_for("alpha")["response"]["body"] == "BODY-FOR-ALPHA"
    assert res.result_for("beta")["response"]["body"] == "BODY-FOR-BETA"
    assert res.result_for("gamma")["response"]["body"] == "BODY-FOR-GAMMA"

    # The zip-by-index bug would map submitted[0]='alpha' to results[0]=gamma's
    # body. Assert explicitly that did NOT happen.
    assert res.result_for("alpha")["response"]["body"] != "BODY-FOR-GAMMA", \
        "zip-by-index mapping: alpha got gamma's result"


def test_a_zip_by_index_baseline_would_get_it_wrong(server):
    """The negative control for the ordering test: demonstrate that the naive
    zip-by-index actually produces the wrong mapping on this fixture, so the test
    above is meaningfully guarding against a real mistake and not a strawman."""
    submitted = ["alpha", "beta", "gamma"]
    results = [
        _ok("gamma", value="BODY-FOR-GAMMA"),
        _ok("alpha", value="BODY-FOR-ALPHA"),
        _ok("beta", value="BODY-FOR-BETA"),
    ]
    # The mistake the SDK must not make:
    zip_map = dict(zip(submitted, results))
    assert zip_map["alpha"]["response"]["body"] == "BODY-FOR-GAMMA", \
        "fixture no longer exercises the ordering bug"

    # The SDK does it right:
    _bw, job = _job(server)
    res = job.split(results=results, custom_ids=submitted)
    assert res.result_for("alpha")["response"]["body"] == "BODY-FOR-ALPHA"


# -------------------------------------------------------- retry_failed (DoD 3)

def test_retry_failed_resubmits_only_the_failed_subset(server):
    """retry_failed hands the resubmit callable ONLY the failed ids, and returns
    a fresh child job over them."""
    _bw, job = _job(server)
    submitted = ["r-1", "r-2", "r-3"]
    results = [_ok("r-1"), _err("r-2"), _err("r-3")]
    res = job.split(results=results, custom_ids=submitted)

    got = {}

    def resubmit(failed_ids):
        got["ids"] = list(failed_ids)
        return DummyHandle()

    child = job.retry_failed(resubmit, result=res)
    assert child is not None
    assert sorted(got["ids"]) == ["r-2", "r-3"], "retried the wrong subset"
    assert "r-1" not in got["ids"], "retried a request that landed"


def test_retry_failed_is_idempotent_two_calls_one_retry(server):
    """DoD 3: calling retry_failed twice submits ONE retry. Duplicating a
    20,000-request job is an expensive failure a library must make impossible."""
    _bw, job = _job(server)
    submitted = ["r-1", "r-2", "r-3"]
    results = [_ok("r-1"), _err("r-2"), _err("r-3")]
    res = job.split(results=results, custom_ids=submitted)

    calls = {"n": 0}

    def resubmit(failed_ids):
        calls["n"] += 1
        return DummyHandle()

    first = job.retry_failed(resubmit, result=res)
    second = job.retry_failed(resubmit, result=res)

    assert calls["n"] == 1, "retry_failed submitted %d times, not once" % calls["n"]
    assert first is second, "a second retry_failed made a different child"


def test_retry_failed_with_nothing_failed_is_a_no_op(server):
    """A clean batch has nothing to retry: no child, no empty batch submitted."""
    _bw, job = _job(server)
    submitted = ["r-1", "r-2"]
    results = [_ok("r-1"), _ok("r-2")]
    res = job.split(results=results, custom_ids=submitted)

    calls = {"n": 0}

    def resubmit(failed_ids):
        calls["n"] += 1
        return DummyHandle()

    child = job.retry_failed(resubmit, result=res)
    assert child is None
    assert calls["n"] == 0, "submitted an empty retry batch"


def test_a_different_failure_set_is_a_different_retry(server):
    """The idempotency key is WHAT is retried, not WHEN. A later split with a
    different failure set is genuinely a different retry and does submit."""
    _bw, job = _job(server)

    res_a = job.split(results=[_ok("r-1"), _err("r-2")],
                      custom_ids=["r-1", "r-2"])
    res_b = job.split(results=[_err("r-3"), _err("r-4")],
                      custom_ids=["r-3", "r-4"])

    calls = {"n": 0}

    def resubmit(failed_ids):
        calls["n"] += 1
        return DummyHandle()

    job.retry_failed(resubmit, result=res_a)
    job.retry_failed(resubmit, result=res_b)
    assert calls["n"] == 2, "a different failure set was wrongly deduped"


# ------------------------------------------------- handle-status fallback (coarse)

def test_split_from_handle_status_when_no_lines_are_given(server):
    """A provider that reports no per-request lines still gets a split from the
    whole-batch terminal status: an expired handle is all-expired."""
    _bw, job = _job(server, handle=DummyHandle(status="expired"))
    res = job.split()   # no results, no custom_ids
    assert res.expired == 1
    assert res.landed == 0
    assert res.complete is False


def test_split_from_a_completed_handle_is_landed(server):
    _bw, job = _job(server, handle=DummyHandle(status="completed"))
    res = job.split()
    assert res.landed == 1
    assert res.complete is True


# --------------------------------------------------------------- no payload leak

def test_split_and_retry_never_send_the_payload(server):
    """The no-content promise across the #180 paths: split reads only custom_id
    and the error/status envelope; retry takes a callable. The caller's result
    BODIES never leave the machine through batchwatch."""
    _bw, job = _job(server)
    submitted = ["r-1", "r-2"]
    results = [_ok("r-1", value="SECRET-RESULT-BODY"), _err("r-2")]
    res = job.split(results=results, custom_ids=submitted)

    def resubmit(failed_ids):
        _secret = {"prompt": "SECRET-RETRY-PROMPT"}
        return DummyHandle()

    child = job.retry_failed(resubmit, result=res)
    # Resolve the child so it actually contacts batchwatch (reports the outcome
    # of the retried batch) — that is the path a leak would ride out on.
    child.result()
    assert _bw.flush(timeout=5.0)

    received = server.everything_received()
    assert "SECRET-RESULT-BODY" not in received
    assert "SECRET-RETRY-PROMPT" not in received
    # positive control: resolving the child DID report a job outcome for the
    # model, so batchwatch was genuinely called — the test is not vacuous.
    assert "gpt-5.6-sol" in received
