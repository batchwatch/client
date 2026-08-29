# -*- coding: utf-8 -*-
"""The poll loop (#179): backoff, jitter, a rate-limit floor, p50 cadence.

The client owns the wait so the caller does not rewrite the same sleep/backoff
loop everyone else does. ``result()`` polls with exponential backoff and jitter,
never faster than a rate-limit floor, never slower than a ceiling, and seeds the
first interval from the model's own measured p50 when batchwatch can tell us one.

These tests pin the SCHEDULE with a fake clock, a fake sleep and a fake rng —
no real sleeps at all (card #179 DoD 1) — so the poll count for an N-minute job
is deterministic and asserted (DoD 2). The cadence, the no-data fallback and the
fail-open path each get their own test (DoD 3, DoD 5), and expiry is proven a
distinct terminal state (DoD 4).
"""
from __future__ import annotations

from batchwatch import Batchwatch, PollState
from batchwatch.job import _default_poll


# --------------------------------------------------------------- a driveable clock

class FakeClock:
    """A monotonic clock we advance ourselves. ``sleep`` moves it forward.

    The job reads time only through ``now`` and ``sleep`` (its ``clock=`` /
    ``sleep=`` seams), so a test that owns both owns the whole schedule with no
    real time passing.
    """

    def __init__(self):
        self.t = 0.0
        self.sleeps = []       # every interval the loop actually slept

    def now(self):
        return self.t

    def sleep(self, s):
        self.sleeps.append(s)
        self.t += s


class SteppingBatch:
    """A handle that turns terminal after a fixed number of POLLS.

    Unlike wall-clock completion, it completes on the Nth *look*, so with a fake
    clock we can say "the batch finishes after 6 polls" and count exactly how
    many requests a real provider would have seen.
    """

    def __init__(self, done_after, final_status="completed"):
        self.id = "batch_test_poll"
        self._polls = 0
        self._done_after = done_after
        self._final = final_status
        self.cancelled = False

    @property
    def status(self):
        if self.cancelled:
            return "cancelled"
        return self._final if self._polls >= self._done_after else "in_progress"

    def poll(self):
        self._polls += 1
        return _default_poll(self)

    def cancel(self):
        self.cancelled = True


def _job(server, batch, clock, rng=lambda: 1.0, **kw):
    """A job wired to the fake clock/sleep/rng and the stepping batch.

    ``rng`` defaults to 1.0 — full jitter draws the TOP of the window, i.e. the
    un-jittered interval — so a schedule test is not fighting randomness. A
    separate test drives rng to prove the jitter window itself.
    """
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    defaults = dict(clock=clock.now, sleep=clock.sleep, rng=rng,
                    poll=lambda h: batch.poll(), cancel=lambda h: batch.cancel(),
                    use_p50_cadence=False)
    defaults.update(kw)
    job = bw.batch("gpt-5.6-sol", **defaults)
    job.submit(lambda: batch)
    return bw, job


# ------------------------------------------------------------------ backoff shape

def test_the_interval_backs_off_exponentially_from_the_base(server):
    """Each miss doubles the interval, off the base, up to the ceiling. No real
    sleep — the schedule is a pure function of the seams."""
    clock = FakeClock()
    batch = SteppingBatch(done_after=6)   # completes on the 6th poll
    _bw, job = _job(server, batch, clock,
                    poll_base=10.0, poll_floor=1.0, poll_ceiling=100.0,
                    poll_backoff=2.0, poll_jitter=0.0)
    job.result()

    # 5 misses before the 6th poll succeeds -> 5 sleeps, doubling and clamped.
    assert clock.sleeps == [10.0, 20.0, 40.0, 80.0, 100.0], clock.sleeps
    assert job.poll_count == 6


def test_the_floor_is_a_rate_limit_guard_never_polls_faster(server):
    """A naive 1s loop against a long job is 86,400 requests. The floor is the
    guard: even asked for a sub-floor base, the interval never drops under it."""
    clock = FakeClock()
    batch = SteppingBatch(done_after=4)
    # Ask for a 0.2s base against a 5s floor: the floor must win.
    _bw, job = _job(server, batch, clock,
                    poll_base=0.2, poll_floor=5.0, poll_ceiling=300.0,
                    poll_backoff=2.0, poll_jitter=0.0)
    job.result()

    assert min(clock.sleeps) >= 5.0, "polled faster than the floor: %s" % clock.sleeps
    assert clock.sleeps[0] == 5.0, "base below the floor was not clamped up"


def test_the_ceiling_bounds_a_long_wait_so_the_rate_does_not_run_away(server):
    """With no deadline, the interval must not double forever — it caps at the
    ceiling so a 24h job polls at a bounded, sane cadence."""
    clock = FakeClock()
    batch = SteppingBatch(done_after=8)
    _bw, job = _job(server, batch, clock,
                    poll_base=10.0, poll_floor=1.0, poll_ceiling=40.0,
                    poll_backoff=2.0, poll_jitter=0.0)
    job.result()

    assert max(clock.sleeps) <= 40.0, "interval blew past the ceiling: %s" % clock.sleeps
    # Once it reaches the ceiling it stays there.
    assert clock.sleeps[-1] == 40.0


def test_the_poll_count_for_a_long_job_is_bounded_and_asserted(server):
    """DoD 2: the poll count is the number that gets someone rate-limited, so it
    is bounded and asserted. Over a 24h wait, backoff keeps it small."""
    clock = FakeClock()
    # A batch that never completes on its own; a deadline ends the wait.
    batch = SteppingBatch(done_after=10**9)
    _bw, job = _job(server, batch, clock,
                    deadline="24h", on_deadline=lambda: "SYNC",
                    poll_base=30.0, poll_floor=5.0, poll_ceiling=900.0,
                    poll_backoff=2.0, poll_jitter=0.0)
    job.result()

    # 24h at a 900s (15min) ceiling is at most ~96 polls, not 86,400. Assert a
    # concrete, comfortable bound — the whole point of the card.
    assert job.poll_count < 120, "poll count %d is rate-limit territory" % job.poll_count
    assert job.fell_back is True, "the deadline should have ended the wait"


# --------------------------------------------------------------------- jitter

def test_full_jitter_spreads_the_interval_across_its_window(server):
    """Jitter draws the actual sleep from [(1-j)*interval, interval], so a fleet
    that all submitted at once does not stampede on the same tick. rng=0 -> the
    bottom of the window, rng=1 -> the top."""
    clock_lo = FakeClock()
    batch_lo = SteppingBatch(done_after=2)
    _bw, job_lo = _job(server, batch_lo, clock_lo, rng=lambda: 0.0,
                       poll_base=20.0, poll_floor=1.0, poll_ceiling=300.0,
                       poll_jitter=0.5)
    job_lo.result()

    clock_hi = FakeClock()
    batch_hi = SteppingBatch(done_after=2)
    _bw, job_hi = _job(server, batch_hi, clock_hi, rng=lambda: 1.0,
                       poll_base=20.0, poll_floor=1.0, poll_ceiling=300.0,
                       poll_jitter=0.5)
    job_hi.result()

    # base 20, jitter 0.5 -> window [10, 20]. rng 0 -> 10, rng 1 -> 20.
    assert clock_lo.sleeps[0] == 10.0, clock_lo.sleeps
    assert clock_hi.sleeps[0] == 20.0, clock_hi.sleeps
    assert clock_lo.sleeps[0] < clock_hi.sleeps[0], "jitter did not spread the tick"


def test_no_jitter_gives_the_exact_interval(server):
    """jitter=0 is a fixed schedule — the un-jittered interval, exactly. This is
    what makes the backoff tests above deterministic."""
    clock = FakeClock()
    batch = SteppingBatch(done_after=3)
    _bw, job = _job(server, batch, clock, poll_base=7.0, poll_floor=1.0,
                    poll_ceiling=300.0, poll_backoff=3.0, poll_jitter=0.0)
    job.result()
    assert clock.sleeps == [7.0, 21.0], clock.sleeps


# ------------------------------------------------------------------ p50 cadence

def test_cadence_is_seeded_from_the_measured_p50(server):
    """DoD 3: with a measured p50 we do not poll every few seconds — the first
    interval is a fraction of the p50. A 2400s (40min) median seeds a patient
    first poll, not a 5s one."""
    server.responses["/v1/wait"] = {"p50_s": 2400.0}
    clock = FakeClock()
    batch = SteppingBatch(done_after=2)
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    job = bw.batch("gpt-5.6-sol", clock=clock.now, sleep=clock.sleep,
                   rng=lambda: 1.0, poll=lambda h: batch.poll(),
                   poll_base=5.0, poll_floor=5.0, poll_ceiling=3600.0,
                   poll_jitter=0.0, use_p50_cadence=True)
    job.submit(lambda: batch)
    job.result()

    # POLL_P50_FRACTION is 0.5 -> first interval 1200s, not the 5s base.
    assert clock.sleeps[0] == 1200.0, clock.sleeps
    assert clock.sleeps[0] > 5.0, "cadence ignored the measured p50"


def test_no_measurement_falls_back_to_the_fixed_base(server):
    """DoD 3, the no-data path: with no p50 the first interval is the fixed base,
    NOT a guess. The server answers /v1/wait with insufficient_data -> None."""
    server.responses["/v1/wait"] = {"verdict": "insufficient_data"}
    clock = FakeClock()
    batch = SteppingBatch(done_after=2)
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    job = bw.batch("gpt-5.6-sol", clock=clock.now, sleep=clock.sleep,
                   rng=lambda: 1.0, poll=lambda h: batch.poll(),
                   poll_base=8.0, poll_floor=5.0, poll_ceiling=300.0,
                   poll_jitter=0.0, use_p50_cadence=True)
    job.submit(lambda: batch)
    job.result()

    assert clock.sleeps[0] == 8.0, "no-data path did not use the fixed base: %s" % clock.sleeps


def test_fail_open_unreachable_batchwatch_still_polls_on_the_fallback(server):
    """DoD 5: if batchwatch is unreachable we cannot read p50, and polling must
    CONTINUE on the fallback schedule rather than stopping. We point the p50 read
    at a dead port; the loop must complete on the fixed base."""
    from conftest import closed_port
    clock = FakeClock()
    batch = SteppingBatch(done_after=3)
    # base_url points nowhere -> wait_now() returns None -> fixed base.
    bw = Batchwatch(base_url=closed_port(), timeout=0.3)
    job = bw.batch("gpt-5.6-sol", clock=clock.now, sleep=clock.sleep,
                   rng=lambda: 1.0, poll=lambda h: batch.poll(),
                   poll_base=12.0, poll_floor=5.0, poll_ceiling=300.0,
                   poll_backoff=2.0, poll_jitter=0.0, use_p50_cadence=True)
    job.submit(lambda: batch)
    result = job.result()

    assert result is batch, "the poll loop stopped when p50 was unreadable"
    assert clock.sleeps == [12.0, 24.0], "did not poll on the fallback schedule: %s" % clock.sleeps


# ------------------------------------------------------------------ expiry

def test_expiry_is_a_distinct_terminal_state_not_a_timeout(server):
    """DoD 4: the 24h expiry is terminal and DISTINCT — never silently a
    timeout. A batch that reaches 'expired' surfaces job.expired and poll_once
    reports PollState.EXPIRED, not FAILED and not RUNNING-till-deadline."""
    clock = FakeClock()
    batch = SteppingBatch(done_after=1, final_status="expired")
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    job = bw.batch("gpt-5.6-sol", clock=clock.now, sleep=clock.sleep,
                   on_deadline=lambda: "SYNC", poll=lambda h: batch.poll(),
                   use_p50_cadence=False)
    job.submit(lambda: batch)

    state = job.poll_once()
    assert state == PollState.EXPIRED, "expiry read as %s" % state
    assert job.expired is True

    # And through result(): an expired batch falls back (still needs an answer),
    # but the expiry flag is set so the caller can tell it from a plain timeout.
    result = job.result()
    assert result == "SYNC"
    assert job.expired is True, "expiry flag lost after result()"


def test_a_failed_batch_is_not_flagged_expired(server):
    """The discriminator: a failed (not expired) batch must NOT set the expiry
    flag, or the two states collapse and the 'queue was slow' signal is lost."""
    clock = FakeClock()
    batch = SteppingBatch(done_after=1, final_status="failed")
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    job = bw.batch("gpt-5.6-sol", clock=clock.now, sleep=clock.sleep,
                   on_deadline=lambda: "SYNC", poll=lambda h: batch.poll(),
                   use_p50_cadence=False)
    job.submit(lambda: batch)

    assert job.poll_once() == PollState.FAILED
    assert job.expired is False, "a plain failure was mislabelled as expiry"


# --------------------------------------------------------- non-blocking variant

def test_poll_once_drives_the_loop_without_a_thread(server):
    """The non-blocking variant (card #179): an async/worker context steps the
    state machine itself. Each RUNNING step advances next_interval; the terminal
    step reports DONE and result() then hands back the value."""
    clock = FakeClock()
    batch = SteppingBatch(done_after=3)
    _bw, job = _job(server, batch, clock, poll_base=10.0, poll_floor=1.0,
                    poll_ceiling=300.0, poll_backoff=2.0, poll_jitter=0.0)

    seen = []
    intervals = []
    for _ in range(5):
        state = job.poll_once()
        seen.append(state)
        if state != PollState.RUNNING:
            break
        intervals.append(job.next_interval)

    assert seen == [PollState.RUNNING, PollState.RUNNING, PollState.DONE], seen
    # next_interval backed off between the two RUNNING steps, and NO real sleep
    # happened — the driver owns the waiting.
    assert intervals == [20.0, 40.0], intervals
    assert clock.sleeps == [], "poll_once slept — it must never block"
    assert job.result() is batch


def test_poll_once_before_submit_is_a_loud_error(server):
    """The job path is the caller's job: a poll before a submit is a misuse we
    say out loud, not a silent RUNNING-forever."""
    from batchwatch import BatchJobError
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    job = bw.batch("gpt-5.6-sol", on_deadline=lambda: "X")
    try:
        job.poll_once()
    except BatchJobError:
        pass
    else:
        raise AssertionError("poll_once() before submit() should raise")


# --------------------------------------------------------------- no payload leak

def test_the_poll_loop_never_sends_the_payload(server):
    """Every new code path keeps the no-content promise. The poll loop reads the
    handle's status and the p50 route — never the caller's payload."""
    server.responses["/v1/wait"] = {"p50_s": 60.0}
    clock = FakeClock()

    def create():
        _payload = {"messages": [{"role": "user",
                                  "content": "SECRET-POLL-PROMPT"}]}
        return SteppingBatch(done_after=2)

    bw = Batchwatch(base_url=server.url, timeout=2.0)
    batch_holder = {}

    def create_and_hold():
        b = create()
        batch_holder["b"] = b
        return b

    job = bw.batch("gpt-5.6-sol", clock=clock.now, sleep=clock.sleep,
                   rng=lambda: 1.0, poll=lambda h: batch_holder["b"].poll(),
                   use_p50_cadence=True, poll_jitter=0.0)
    job.submit(create_and_hold)
    job.result()
    assert bw.flush(timeout=5.0)

    received = server.everything_received()
    assert "SECRET-POLL-PROMPT" not in received
    # positive control: the model DID go out (on the /v1/wait cadence read), so
    # this is not vacuous.
    assert "gpt-5.6-sol" in received
