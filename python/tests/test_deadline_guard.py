# -*- coding: utf-8 -*-
"""The deadline guard (#178): shift a job to sync when it hits the deadline.

The high-level ``bw.batch(...)`` job takes two callables — the batch-create and
the synchronous fallback — and runs them itself. If the batch does not finish
by the deadline, the guard cancels it, runs the fallback, returns that result,
and reports the outcome down the existing #101 accuracy path.

The tests use a FAKE batch handle we control, so we can make a batch that never
completes (the deadline must fire) or completes on the Nth poll (it must not).
The outcome report lands on the real loopback server the other tests use, so we
assert it on the bytes the server actually received.
"""
from __future__ import annotations

from batchwatch import Batchwatch, BatchJobError
from batchwatch.job import _default_poll, _seconds


class FakeBatch:
    """A provider batch handle we can drive.

    ``completes_after`` poll calls with a status the client reads as done;
    until then it reports ``in_progress``. ``cancel()`` records that it was
    called, matching the ``handle.cancel()`` shape the default cancel hook
    duck-types against.
    """

    def __init__(self, completes_after=None, final_status="completed"):
        self.id = "batch_test_0001"
        self._polls = 0
        self._completes_after = completes_after   # None -> never completes
        self._final_status = final_status
        self.cancelled = False

    @property
    def status(self):
        if self.cancelled:
            return "cancelled"
        if (self._completes_after is not None
                and self._polls >= self._completes_after):
            return self._final_status
        return "in_progress"

    def _poll(self):
        # The default poll hook reads .status; count the reads so a test can say
        # "finish on the 2nd look".
        self._polls += 1
        return _default_poll(self)

    def cancel(self):
        self.cancelled = True


def _outcome(server):
    """The last completion measurement the server received, or None."""
    calls = server.calls_to("/v1/calls", "POST")
    # /v1/calls (start) is POST too; the completion is a PATCH to /v1/calls/<id>.
    patches = server.calls_to("/v1/calls/c_", "PATCH")
    return patches[-1]["body"] if patches else None


# --------------------------------------------------------------- duration parse

def test_deadline_parses_duration_strings():
    assert _seconds("15m") == 900.0
    assert _seconds("6h") == 21600.0
    assert _seconds("30s") == 30.0
    assert _seconds("2d") == 172800.0
    assert _seconds(45) == 45.0            # a bare number is seconds
    assert _seconds(None) is None          # no deadline -> no guard


def test_an_unparseable_deadline_is_no_guard_not_a_guess():
    """Rule #30: we will not blow a deadline the caller never actually set."""
    assert _seconds("fifteen minutes") is None
    assert _seconds("") is None


# ------------------------------------------------------------ completes in time

def test_completes_in_time_returns_the_batch_result_no_fallback(server):
    """The batch finishes before the deadline: its result comes back, and the
    fallback is never touched."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    batch = FakeBatch(completes_after=1)      # done on the first poll

    fallback_ran = {"n": 0}

    def on_deadline():
        fallback_ran["n"] += 1
        return "SYNC RESULT"

    with bw.batch("gpt-5.6-sol", deadline="15m",
                  on_deadline=on_deadline, poll=lambda h: h._poll()) as job:
        job.submit(lambda: batch)
        result = job.result()

    assert result is batch, "should hand back the completed batch handle"
    assert fallback_ran["n"] == 0, "the fallback ran when the batch was fine"
    assert batch.cancelled is False, "cancelled a batch that completed in time"
    assert job.fell_back is False


def test_completes_in_time_reports_a_run_batch_hit(server):
    """A batch that held the deadline is the run_batch HIT: acted_verdict=True.
    Reporting the hits too is what keeps the accuracy number honest."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    batch = FakeBatch(completes_after=1)

    with bw.batch("gpt-5.6-sol", deadline="15m",
                  on_deadline=lambda: "SYNC", poll=lambda h: h._poll()) as job:
        job.submit(lambda: batch)
        job.result()
    assert bw.flush(timeout=5.0)

    body = _outcome(server)
    assert body is not None, "no outcome reported - the test proves nothing"
    assert body["acted_verdict"] is True
    assert body["deadline_s"] == 900.0


# ------------------------------------------------------------------- deadline

def test_deadline_fires_cancels_runs_fallback_returns_its_result(server):
    """The core case: the batch never completes, so within the deadline the
    guard cancels it, runs on_deadline, and returns the fallback's result."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    batch = FakeBatch(completes_after=None)   # never completes

    def on_deadline():
        return "SYNC FALLBACK RESULT"

    # A tiny deadline and a tiny poll interval so the test is fast; the guard
    # clamps the sleep to the deadline, so this returns in well under a second.
    with bw.batch("gpt-5.6-sol", deadline="0.2s", poll_interval=0.05,
                  on_deadline=on_deadline, poll=lambda h: h._poll()) as job:
        job.submit(lambda: batch)
        result = job.result()

    assert result == "SYNC FALLBACK RESULT", "did not return the fallback"
    assert batch.cancelled is True, "the batch was not cancelled on fallback"
    assert job.fell_back is True


def test_deadline_fallback_reports_a_run_sync_outcome(server):
    """Every fallback is a labelled prediction outcome: batch would have missed
    -> fell back to sync -> acted_verdict=False on the #101 accuracy path."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    batch = FakeBatch(completes_after=None)

    with bw.batch("gpt-5.6-sol", deadline="0.2s", poll_interval=0.05,
                  on_deadline=lambda: "SYNC", poll=lambda h: h._poll()) as job:
        job.submit(lambda: batch)
        job.result()
    assert bw.flush(timeout=5.0)

    body = _outcome(server)
    assert body is not None, "no outcome reported on fallback"
    assert body["acted_verdict"] is False, "a fallback is a run_sync outcome"
    assert body["deadline_s"] == 0.2, "the deadline the guard used is reported"


def test_a_failed_batch_falls_back_too(server):
    """A batch that reaches a terminal state without SUCCEEDING (failed/expired)
    still needs an answer, so it falls back the same as a timeout."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    batch = FakeBatch(completes_after=1, final_status="failed")

    with bw.batch("gpt-5.6-sol", deadline="15m",
                  on_deadline=lambda: "SYNC AFTER FAIL",
                  poll=lambda h: h._poll()) as job:
        job.submit(lambda: batch)
        result = job.result()

    assert result == "SYNC AFTER FAIL"
    assert job.fell_back is True


# --------------------------------------------------------------------- misuse

def test_result_before_submit_is_a_loud_error(server):
    """The job path is the user's job, not telemetry: a misuse must not silently
    strand the caller waiting on a result that never comes."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    job = bw.batch("gpt-5.6-sol", deadline="15m", on_deadline=lambda: "X")
    try:
        job.result()
    except BatchJobError:
        pass
    else:
        raise AssertionError("result() before submit() should raise")


def test_deadline_with_no_fallback_is_a_loud_error(server):
    """If the deadline can fire but there is nothing to fall back to, say so —
    a silent no-op would strand the caller."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    batch = FakeBatch(completes_after=None)

    job = bw.batch("gpt-5.6-sol", deadline="0.1s", poll_interval=0.02,
                   on_deadline=None, poll=lambda h: h._poll())
    job.submit(lambda: batch)
    try:
        job.result()
    except BatchJobError:
        pass
    else:
        raise AssertionError("a fired deadline with no on_deadline should raise")


def test_double_submit_is_a_loud_error(server):
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    job = bw.batch("gpt-5.6-sol", on_deadline=lambda: "X")
    job.submit(lambda: FakeBatch(completes_after=1))
    try:
        job.submit(lambda: FakeBatch(completes_after=1))
    except BatchJobError:
        pass
    else:
        raise AssertionError("a second submit() should raise")


# ------------------------------------------------------------------ idempotency

def test_result_is_idempotent(server):
    """A second result() returns the same answer without re-waiting or
    re-reporting."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    batch = FakeBatch(completes_after=None)

    calls = {"fallback": 0}

    def on_deadline():
        calls["fallback"] += 1
        return "SYNC"

    with bw.batch("gpt-5.6-sol", deadline="0.2s", poll_interval=0.05,
                  on_deadline=on_deadline, poll=lambda h: h._poll()) as job:
        job.submit(lambda: batch)
        first = job.result()
        second = job.result()

    assert first == second == "SYNC"
    assert calls["fallback"] == 1, "the fallback ran twice - result() re-ran"


# ------------------------------------------------------------- no payload leaks

def test_the_job_never_sends_the_payload(server):
    """The whole promise: the caller's payload never leaves the machine. The
    create callable builds a body full of 'secret'; nothing the server sees may
    contain it."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)

    def create():
        # A realistic provider call the client never inspects. If any of this
        # leaked, it would show up in what the server received.
        _payload = {"messages": [{"role": "user",
                                  "content": "SECRET-PROMPT-DO-NOT-LEAK"}]}
        return FakeBatch(completes_after=None)

    with bw.batch("gpt-5.6-sol", deadline="0.2s", poll_interval=0.05,
                  on_deadline=lambda: "SECRET-FALLBACK-RESULT",
                  poll=lambda h: h._poll()) as job:
        job.submit(create)
        job.result()
    assert bw.flush(timeout=5.0)

    received = server.everything_received()
    assert "SECRET-PROMPT-DO-NOT-LEAK" not in received
    assert "SECRET-FALLBACK-RESULT" not in received
    # positive control: the model DID go out, so this test is not vacuous.
    assert "gpt-5.6-sol" in received


def test_default_cancel_and_poll_duck_type_a_plain_object(server):
    """The card example wires no poll/cancel: the defaults must work against a
    plain handle that just carries .status and .cancel()."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    batch = FakeBatch(completes_after=None)   # .status + .cancel() only

    with bw.batch("gpt-5.6-sol", deadline="0.2s", poll_interval=0.05,
                  on_deadline=lambda: "SYNC") as job:      # no poll/cancel given
        job.submit(lambda: batch)
        result = job.result()

    assert result == "SYNC"
    assert batch.cancelled is True, "the default cancel hook did not fire"
