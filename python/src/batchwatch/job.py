# -*- coding: utf-8 -*-
"""The high-level batch job — the client does the annoying parts.

The epic's core promise is *"we take the callable, never the payload"*. Every
other batchwatch surface answers a question and hands the decision back to you;
this one carries it out. You hand us two callables — the batch-create and the
synchronous fallback — and we run them, watch the deadline, poll the batch, and
give you a result. We never see or construct the provider payload: there is no
field for it, by construction, exactly as with ``track()``.

    with bw.batch("gpt-5.6-sol", deadline="15m",
                  on_deadline=lambda: client.chat.completions.create(...)) as job:
        job.submit(lambda: client.batches.create(...))
    result = job.result()

What happens:

* ``job.submit(fn)`` runs your batch-create callable and remembers the handle
  it returned and the time it started. We never look inside the handle beyond
  the questions we have to ask it — is it done, did it succeed, what did it
  return — and those go through callables you can override.
* ``job.result()`` waits for the batch. If it finishes before the deadline you
  get its result. If the deadline arrives first, we cancel the batch
  (best-effort), run ``on_deadline()`` and give you *that* result instead —
  your job still gets an answer, on time.
* **Every fallback is a measured prediction outcome.** A deadline miss is the
  server's #101 ``run_sync`` case ("batching would have missed — running sync
  was right"), so we report it down the SAME accuracy path ``track()`` already
  uses: a completion carrying ``acted_verdict=False`` and the ``deadline_s`` we
  were given. No second reporter, no new route, no payload.

The wait itself (#179) owns the poll loop so the caller does not: exponential
backoff with jitter, a rate-limit floor so a naive one-second loop against a
24-hour job cannot fire 86,400 requests, a ceiling so the interval does not run
away, and a first cadence informed by our own measured p50 for the model — no
reason to poll every five seconds against a model whose median queue time is
forty minutes. All of it fails open: if batchwatch cannot tell us the p50, we
poll on the fixed fallback schedule rather than stopping.

Partial completion (#180) is the third promise: a real batch of 20,000 requests
comes back with some landed, some failed per-request, and some never returned
before the 24-hour expiry. :meth:`BatchJob.split` hands you a
:class:`BatchResult` that separates those three, mapped back to your own objects
by ``custom_id`` (never by index — provider ordering is not guaranteed), and
:meth:`BatchJob.retry_failed` resubmits only the failed subset with a stable
idempotency key so a retry cannot duplicate the job.
"""
from __future__ import annotations

import logging
import time

log = logging.getLogger("batchwatch")

__all__ = ["BatchJob", "BatchJobError", "BatchResult", "PollState"]


class BatchJobError(RuntimeError):
    """Raised for a misuse of the job API that we must not paper over.

    The measurement path fails open, because a lost telemetry call must never
    stand in the way of the user's job. The job path is different: it IS the
    user's job. If we cannot run it as asked — no submit before a result, no
    fallback to fall back to — a silent no-op would strand the caller waiting
    on a result that never comes. So we say it out loud instead.
    """


# ---------------------------------------------------------------- poll cadence
#
# The floor is the rate-limit guard: never poll faster than this, no matter how
# eager the schedule, because a one-second loop against a 24-hour job is 86,400
# requests and an angry provider. The ceiling stops the backoff running away —
# once the interval reaches it we keep polling at that cadence rather than
# doubling forever. The base is where the schedule starts when we have no p50 to
# inform it. All three are seconds; every one is overridable on bw.batch(...).
POLL_FLOOR_S = 5.0            # rate-limit floor: never poll faster than this
POLL_BASE_S = 5.0            # first interval when we have no measured p50
POLL_CEILING_S = 300.0          # backoff ceiling: never poll slower than this
POLL_BACKOFF = 2.0            # multiply the interval by this each miss
POLL_JITTER = 0.5            # full-jitter fraction: actual sleep in [(1-j)*d, d]

# How much of a model's measured p50 we spend before the first poll. A median
# queue time of forty minutes means the batch is very unlikely to be done in the
# first few minutes, so polling then only burns rate limit. We wait a fraction
# of the p50, clamped to the ceiling, so a slow model gets a patient first poll
# and a fast one is not starved. This is the use of our own dataset that the
# card calls a genuine selling point — nobody without the measurements can do it.
POLL_P50_FRACTION = 0.5


class PollState:
    """The outcome of a single non-blocking poll — the async/worker driver's view.

    :meth:`BatchJob.poll_once` returns one of these constants so a caller driving
    the loop from their own event loop (rather than letting :meth:`result` block a
    thread) can decide what to do next without reading provider internals:

    * ``RUNNING``  — not terminal yet; sleep :attr:`next_interval` and poll again.
    * ``DONE``     — terminal and successful; call :meth:`result` for the value.
    * ``EXPIRED``  — terminal via the 24h expiry; a DISTINCT state, never a
      silent timeout, so the caller can tell "the queue was slow" from "the
      batch failed".
    * ``FAILED``   — terminal but not successful (failed / cancelled).

    ``EXPIRED`` and ``FAILED`` both fall back the same way inside :meth:`result`;
    they are kept separate here because the caller — and #180's measurement —
    must be able to tell them apart.
    """

    RUNNING = "running"
    DONE = "done"
    EXPIRED = "expired"
    FAILED = "failed"


def _default_poll(handle):
    """Is this batch finished? Duck-typed against the common provider shape.

    The OpenAI / Anthropic batch objects both expose a ``status`` string. We
    read it and nothing else — we never touch the payload. "Finished" means a
    terminal status; anything else (``in_progress``, ``validating``, ``None``)
    means keep waiting.

    A provider whose handle does not look like this passes its own ``poll=``
    callable to :meth:`Batchwatch.batch`; this default just makes the common
    case work with no wiring.
    """
    return _status_of(handle) in _TERMINAL_STATUSES


def _status_of(handle):
    """The lower-cased status string of a handle, or ``""``. Duck-typed.

    Reads ``handle.status`` (attribute or dict key) and nothing else — the same
    single field :func:`_default_poll` reads. Never touches the payload.
    """
    status = getattr(handle, "status", None)
    if status is None and isinstance(handle, dict):
        status = handle.get("status")
    return "" if status is None else str(status).lower()


# Terminal batch statuses across the providers we have seen. A job in one of
# these is not going to change again, so waiting longer is pointless. Mirrors
# the status maps in backfill.py (completed / failed / expired / cancelled),
# plus OpenAI's "finalizing"-then-"completed" and Anthropic's "ended".
_TERMINAL_STATUSES = frozenset([
    "completed", "complete", "succeeded", "success",
    "failed", "error", "errored",
    "expired", "cancelled", "canceled", "ended",
])

# The 24h expiry is a TERMINAL state, not "keep waiting" — and it is a distinct
# one. Counting an expired job as completed pollutes the accuracy number;
# counting it as a plain failure loses the signal that the queue was slow. So we
# name it separately (both here for the poll loop and in #180's split).
_EXPIRED_STATUSES = frozenset(["expired"])

_SUCCESS_STATUSES = frozenset([
    "completed", "complete", "succeeded", "success", "ended",
])


def _default_succeeded(handle):
    """Did the batch finish *successfully* (as opposed to failed/expired)?

    Only a real success returns the batch result; a failed or expired batch
    falls through to the deadline fallback the same as a timeout would, because
    the caller still needs an answer. Duck-typed like :func:`_default_poll`.
    """
    return _status_of(handle) in _SUCCESS_STATUSES


def _default_expired(handle):
    """Did the batch reach the 24h expiry? Duck-typed against ``status``.

    Kept separate from :func:`_default_succeeded` so an expiry is a distinct
    terminal state the caller and the measurement can see — never silently a
    timeout (card #179 DoD 4, #180 DoD 5).
    """
    return _status_of(handle) in _EXPIRED_STATUSES


def _default_result(handle):
    """What the caller gets back for a completed batch: the handle itself.

    We do not download or parse the batch output — that is the caller's data
    and their provider SDK's job. Handing back the terminal handle lets them
    read ``handle.output_file_id`` (or whatever their provider calls it)
    themselves. Override with ``result_of=`` if you want something else.
    """
    return handle


def _default_cancel(handle):
    """Best-effort cancel of a running batch. Never raises upward.

    Duck-typed against a ``handle.cancel()`` method if the provider object
    carries one; otherwise a no-op. The deadline guard has already decided to
    fall back, so a cancel that fails to land only wastes provider spend on a
    batch nobody will read — it must never take down the caller's job. Pass
    ``cancel=`` for a provider whose cancel lives elsewhere (e.g.
    ``lambda h: client.batches.cancel(h.id)``).
    """
    fn = getattr(handle, "cancel", None)
    if callable(fn):
        fn()


class BatchJob:
    """One high-level batch job: deadline guard (#178), poll loop (#179).

    Created by :meth:`Batchwatch.batch`, used as a context manager. ``result()``
    blocks, polling with backoff and jitter until the batch is terminal or the
    deadline fires. For an async / worker context that does not want a blocked
    thread, :meth:`poll_once` drives the same state machine one step at a time.

    Args mirror :meth:`Batchwatch.batch`; see there for the full contract.

    The ``clock`` / ``sleep`` / ``rng`` seams exist for deterministic tests: the
    backoff schedule and its jitter are pure functions of these, so a fake clock
    and a fake rng pin the exact poll count with no real sleeps (card #179 DoD
    1). Production leaves them as the real :mod:`time` / :mod:`random`.
    """

    def __init__(self, bw, model, deadline=None, on_deadline=None,
                 provider="openai", poll=None, cancel=None, result_of=None,
                 succeeded=None, expired=None,
                 poll_base=None, poll_floor=None,
                 poll_ceiling=POLL_CEILING_S, poll_backoff=POLL_BACKOFF,
                 poll_jitter=POLL_JITTER, use_p50_cadence=True,
                 poll_interval=None, clock=None, sleep=None, rng=None):
        self.bw = bw
        self.model = model
        self.provider = provider
        self.on_deadline = on_deadline
        self._deadline_s = _seconds(deadline)
        self._poll = poll or _default_poll
        self._cancel = cancel or _default_cancel
        self._result_of = result_of or _default_result
        self._succeeded = succeeded or _default_succeeded
        self._expired = expired or _default_expired

        # ``poll_interval`` is #178's name for the (then-fixed) poll cadence.
        # #179 renamed it to ``poll_base`` (the FIRST interval before backoff)
        # and split out an explicit ``poll_floor`` (the rate-limit guard). We
        # honour the old name as an alias so #178's two-callable usage — and its
        # tests, which set a tiny interval to make the deadline fire fast — keep
        # working untouched (epic rule #4). When only ``poll_interval`` is given,
        # a small value is also taken as the floor so the deadline-guard tests
        # still poll as fast as they asked, not clamped up to the 5s default.
        if poll_base is None:
            poll_base = poll_interval if poll_interval is not None else POLL_BASE_S
        if poll_floor is None:
            poll_floor = (min(poll_interval, POLL_FLOOR_S)
                          if poll_interval is not None else POLL_FLOOR_S)

        # Poll cadence (#179). The floor and ceiling are the two guard rails; the
        # base is stored raw because EVERY interval that reaches a sleep goes
        # through _clamp(), which is the ONE place the floor and ceiling are
        # applied (P7: one canonical site, so the rate-limit floor cannot be
        # half-removed). A base below the floor therefore still polls at the
        # floor, without a second clamp here to keep in step with the first.
        self._poll_floor = max(0.001, float(poll_floor))
        self._poll_ceiling = max(self._poll_floor, float(poll_ceiling))
        self._poll_base = max(0.0, float(poll_base))
        self._poll_backoff = max(1.0, float(poll_backoff))
        self._poll_jitter = min(1.0, max(0.0, float(poll_jitter)))
        self._use_p50_cadence = use_p50_cadence

        # Injectable seams for deterministic tests; real time/random otherwise.
        self._clock = clock or time.monotonic
        self._sleep = sleep or time.sleep
        if rng is not None:
            self._rand = rng
        else:
            import random
            self._rand = random.random

        self.handle = None            # the provider's batch object
        self._submitted_at = None     # monotonic clock at submit
        self._result = None
        self._fell_back = False       # did the deadline guard fire?
        self._expired_flag = False    # did the batch hit the 24h expiry?
        self._resolved = False        # has result() run to completion?
        self._interval = None         # current backoff interval, lazily seeded
        self._poll_count = 0          # how many times we asked "are you done?"

    # --------------------------------------------------------------- lifecycle

    def submit(self, create):
        """Run the caller's batch-create callable and remember the handle.

        ``create`` is a zero-argument callable that returns the provider's
        batch object — typically ``lambda: client.batches.create(...)``. We
        call it, store what it returns, and start the deadline clock. We never
        inspect the payload it built; the handle is opaque to us except for the
        questions the poll/result callables ask of it.

        Raising from ``create`` is the caller's own error and is left untouched
        — the batch never started, so there is nothing for us to guard.
        """
        if self.handle is not None:
            raise BatchJobError(
                "batchwatch: this job was already submitted - create a new "
                "bw.batch(...) for a second batch")
        handle = create()
        self.handle = handle
        self._submitted_at = self._clock()
        return handle

    def result(self):
        """Block until the batch finishes, or the deadline fires.

        Returns the batch result if it completed in time, otherwise the result
        of ``on_deadline()``. Idempotent: a second call returns the same result
        without re-waiting or re-reporting.

        Raises :class:`BatchJobError` if called before :meth:`submit`.
        """
        if self._resolved:
            return self._result
        if self.handle is None:
            raise BatchJobError(
                "batchwatch: result() before submit() - call "
                "job.submit(lambda: client.batches.create(...)) first")

        completed_in_time = self._wait()
        if completed_in_time and self._succeeded(self.handle):
            self._result = self._result_of(self.handle)
            self._report_outcome(fell_back=False)
        else:
            self._result = self._fallback(timed_out=not completed_in_time)
        self._resolved = True
        return self._result

    # ------------------------------------------------------------- the poll loop
    #
    # #179 owns the wait. The contract _result() leans on is unchanged from #178:
    #
    #   _wait() -> True  if the batch reached a terminal status before the
    #                    deadline (result() then asks _succeeded/_expired what to
    #                    do with it)
    #              False if the deadline arrived first
    #   side:  it must NOT cancel, report, or fall back. Deciding what a False
    #          means is result()'s job, so the waiting strategy stays independent
    #          of the deadline-guard policy.

    def _wait(self):
        """Poll the batch until it is terminal or the deadline passes (#179).

        Exponential backoff with full jitter, floored so we never poll faster
        than the rate-limit floor and ceilinged so the interval does not run
        away. The first interval is seeded from the model's measured p50 when we
        have one, and from the fixed base when we do not — and reading the p50
        fails open, so an unreachable batchwatch just means the fixed schedule.

        With no deadline set we wait indefinitely for a terminal status, which
        is the honest behaviour: the caller asked for no guard, so we do not
        invent one; the backoff ceiling bounds the request rate. With a deadline
        we return ``False`` the moment it passes, even mid-interval, so a long
        poll interval never overshoots the promise the caller made to *their*
        user.
        """
        self._interval = self._seed_interval()
        while True:
            state = self._poll_state()
            if state != PollState.RUNNING:
                return True
            if self._past_deadline():
                return False
            self._sleep(self._sleep_for())
            self._interval = self._advance_interval(self._interval)

    def poll_once(self):
        """Take one non-blocking step of the poll loop and report the state.

        The non-blocking variant (card #179): an async or worker context can
        drive the wait itself instead of handing us a thread. Call it, read the
        returned :class:`PollState`, and — if it is ``RUNNING`` — sleep
        :attr:`next_interval` (which we have already advanced) before the next
        call. ``result()`` is still the way to get the value once a step returns
        a terminal state; this only reports where the batch is.

        Unlike :meth:`result` this never sleeps and never falls back — it is a
        single question. The deadline is still honoured: once it has passed we
        report the terminal state if the batch is terminal, otherwise
        ``RUNNING`` so the caller's own loop can decide to stop and fall back.
        """
        if self.handle is None:
            raise BatchJobError(
                "batchwatch: poll_once() before submit() - call "
                "job.submit(lambda: client.batches.create(...)) first")
        if self._interval is None:
            self._interval = self._seed_interval()
        state = self._poll_state()
        if state == PollState.RUNNING:
            self._interval = self._advance_interval(self._interval)
        return state

    @property
    def next_interval(self):
        """Seconds to sleep before the next :meth:`poll_once`, jitter applied.

        Already includes the rate-limit floor and the jitter, so an async driver
        can sleep exactly this and match the blocking loop's cadence.
        """
        if self._interval is None:
            self._interval = self._seed_interval()
        return self._sleep_for()

    @property
    def poll_count(self):
        """How many times we have asked the batch whether it is done.

        This is the number that gets someone rate-limited (card #179 DoD 2), so
        it is exposed for a caller — and a test — to assert a bound on.
        """
        return self._poll_count

    @property
    def expired(self):
        """True once the batch was seen to reach the 24h expiry.

        A distinct terminal state, never folded into a timeout (card #179 DoD 4).
        """
        return self._expired_flag

    def _poll_state(self):
        """Ask the batch its state ONCE and classify it. Counts the poll."""
        self._poll_count += 1
        if not self._poll(self.handle):
            return PollState.RUNNING
        # Terminal. Which kind?
        if self._expired(self.handle):
            self._expired_flag = True
            return PollState.EXPIRED
        if self._succeeded(self.handle):
            return PollState.DONE
        return PollState.FAILED

    # ---------------------------------------------------------- cadence + backoff

    def _seed_interval(self):
        """The first poll interval: p50-informed when we can, fixed otherwise.

        We spend a fraction of the model's measured p50 before the first poll —
        no reason to poll a 40-minute-median model in the first few seconds. The
        read fails open (``_measured_p50`` swallows everything and returns
        ``None``), so an unreachable or silent batchwatch drops us to the fixed
        base with no interruption to polling. Clamped into [floor, ceiling] so a
        wild p50 cannot push us past either guard.
        """
        base = self._poll_base
        if self._use_p50_cadence:
            p50 = self._measured_p50()
            if p50 is not None and p50 > 0:
                base = p50 * POLL_P50_FRACTION
        return self._clamp(base)

    def _advance_interval(self, interval):
        """Exponential backoff, clamped to the ceiling."""
        return self._clamp(interval * self._poll_backoff)

    def _clamp(self, interval):
        return max(self._poll_floor, min(self._poll_ceiling, float(interval)))

    def _measured_p50(self):
        """The model's measured p50 queue time in seconds, or None.

        Reuses the client's existing read of ``/v1/wait`` (``wait_now``) — no new
        route, no new payload field. Fails open by construction: ``wait_now``
        already swallows every error and returns ``None`` when it cannot answer,
        and we defend once more here so a malformed number can never take the
        poll loop down. A ``None`` means "poll on the fixed schedule", never
        "stop polling".
        """
        try:
            info = self.bw.wait_now(self.model, provider=self.provider,
                                    mode="batch")
            if not info:
                return None
            for key in ("p50_s", "observed_wait_s", "planning_wait_s"):
                value = info.get(key)
                if value is not None:
                    return float(value)
            return None
        except Exception as e:                                     # noqa: BLE001
            log.debug("batchwatch: could not read p50 cadence (%s) - polling "
                      "on the fixed schedule", e)
            return None

    def _past_deadline(self):
        if self._deadline_s is None:
            return False
        return (self._clock() - self._submitted_at) >= self._deadline_s

    def _sleep_for(self):
        """Sleep before the next poll: jittered interval, clamped to the deadline.

        Full jitter: the actual sleep is drawn uniformly from
        ``[max(floor, (1-jitter)*interval), interval]``. ``interval`` is already
        floored (it comes from :meth:`_clamp`), and we floor the window bottom
        too, so jitter can spread a fleet that all submitted at once without any
        client ever dipping under the rate-limit floor — the reason a floor alone
        is not enough, and the floor is still the ONE guard the whole window
        respects. Then we clamp to the deadline so a coarse interval never
        overshoots the guard, exactly as the #178 loop did.
        """
        interval = self._interval if self._interval is not None else self._clamp(
            self._poll_base)
        low = max(self._poll_floor, interval * (1.0 - self._poll_jitter))
        delay = low + (interval - low) * self._rand()
        if self._deadline_s is None:
            return delay
        remaining = self._deadline_s - (self._clock() - self._submitted_at)
        return max(0.0, min(delay, remaining))

    # ------------------------------------------------------------- fallback

    def _fallback(self, timed_out):
        """Cancel the batch, run the sync fallback, report the outcome.

        Reached when the batch missed its deadline OR finished in a non-success
        terminal state (failed / expired). Either way the caller still needs an
        answer, so we run ``on_deadline`` and return its result.
        """
        self._fell_back = True
        # Best-effort cancel first, so we are not paying for a batch nobody
        # will read. A cancel failure is swallowed - the fallback matters more.
        try:
            self._cancel(self.handle)
        except Exception as e:                                     # noqa: BLE001
            log.debug("batchwatch: batch cancel failed (%s) - continuing to "
                      "the fallback", e)

        if self.on_deadline is None:
            raise BatchJobError(
                "batchwatch: the batch %s but no on_deadline fallback was "
                "given - pass on_deadline=lambda: client.chat.completions."
                "create(...) to bw.batch(...)"
                % (_why_fallback(timed_out, self._expired_flag)))

        # Report BEFORE running the fallback: the outcome is already known (the
        # batch would have missed), and the report goes out on a background
        # thread, so it costs the caller's own call nothing. Reporting after
        # would tie our measurement to how long the caller's fallback takes.
        self._report_outcome(fell_back=True)
        return self.on_deadline()

    def _report_outcome(self, fell_back):
        """Record the prediction outcome down the existing #101 accuracy path.

        A deadline fallback IS the server's ``run_sync`` case: "batching would
        have missed, so running synchronously was the right call". #101 already
        carries exactly that signal — ``acted_verdict=False`` plus the
        ``deadline_s`` — attached to a completion measurement, which the server
        judges against its own measured duration and rolls into ``/v1/accuracy``
        (the server's verdict-accuracy rollup). We reuse it verbatim rather than
        fork a second reporter.

        A batch that completed in time is the ``run_batch`` hit
        (``acted_verdict=True``): our guard did not need to fire, and the batch
        held the deadline. Reporting both sides is what makes the accuracy
        number honest — hiding the hits would inflate the miss rate.

        Failing to report must never affect the caller's job, so this rides the
        same background thread and fail-open contract as ``track()``.
        """
        try:
            self.bw._record_job_outcome(
                model=self.model, provider=self.provider,
                acted_verdict=(not fell_back), deadline_s=self._deadline_s)
        except Exception as e:                                     # noqa: BLE001
            log.debug("batchwatch: could not report job outcome: %s", e)

    # ------------------------------------------------- partial completion (#180)

    def split(self, results=None, custom_ids=None):
        """Split the batch into landed / failed / expired, mapped by custom_id.

        A real batch is not binary: a job of 20,000 requests can come back with
        some landed, some failed per-request, and some never returned before the
        24h expiry. This is where silent data loss lives — a naive "the job
        completed" reads all three as success. :class:`BatchResult` separates
        them, with counts and the per-request ids, so the caller can act.

        ``results`` is the per-request outcomes the caller downloaded from THEIR
        provider (we never fetch content). Each item is a mapping carrying a
        ``custom_id`` and either a success or an error — the shape the OpenAI /
        Anthropic batch output lines already have. ``custom_ids`` is the full set
        the caller SUBMITTED; any id in it that has no result line is *expired*
        (outstanding at the 24h cutoff) — the reconciliation nobody does by hand
        correctly. Mapping is by ``custom_id``, never by index: provider result
        ordering is not guaranteed, and a zip-by-index is wrong in a way that
        shows up as mislabelled data, not as an error.

        Pass neither and we read the whole-batch terminal status off the handle
        instead — a whole-batch expiry becomes an all-expired result, a whole-
        batch failure an all-failed one. That is the coarse view for a provider
        that reports no per-request lines; the per-request split is strictly
        better where the lines exist.
        """
        return BatchResult.from_results(
            self, results=results, custom_ids=custom_ids)

    def retry_failed(self, resubmit, result=None):
        """Resubmit ONLY the failed subset, once, with an idempotency key.

        ``resubmit`` is a callable the caller hands us — ``resubmit(failed_ids)``
        — that recreates a batch over just those ids. Same epic rule: we take the
        callable, never the payload. We call it with the list of failed
        ``custom_id`` s and remember the handle it returns as a fresh child job.

        Idempotent by construction: calling it twice submits ONE retry.
        Duplicating a 20,000-request job is an expensive failure, so the key is
        the sorted set of failed ids — a pure function of WHAT is being retried,
        not of when. A second call with the same failure set returns the same
        child without resubmitting; a genuinely different failure set (a later
        split with fewer failures) is a different retry and does submit.

        Returns the child :class:`BatchJob`, or ``None`` when there is nothing
        to retry (an empty failure set is a no-op, not an empty batch).
        """
        res = result if result is not None else self.split()
        failed_ids = sorted(res.failed_ids)
        if not failed_ids:
            return None
        key = tuple(failed_ids)
        if self._retries is None:
            self._retries = {}
        if key in self._retries:
            return self._retries[key]
        child = self.bw.batch(
            self.model, deadline=None, on_deadline=self.on_deadline,
            provider=self.provider)
        child.submit(lambda: resubmit(list(failed_ids)))
        self._retries[key] = child
        return child

    # ----------------------------------------------------------- properties

    @property
    def fell_back(self):
        """True once the deadline guard has fired and the fallback was used."""
        return self._fell_back

    # ------------------------------------------------------- context manager

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        # We do not swallow the caller's own exception, and we do not force a
        # result() they never asked for. The context-manager form is here so the
        # partial-completion cleanup has an obvious home; for the base job there
        # is nothing to do on the way out.
        return False


# Per-job retry registry lives on the instance; declared here so __init__ stays
# readable. Assigned lazily in retry_failed so a job that never retries carries
# no dict.
BatchJob._retries = None


class BatchResult:
    """The split of a batch into landed / failed / expired (#180).

    A real batch is three sets, not one: requests that landed, requests that
    failed per-request, and requests still outstanding when the 24h expiry hit.
    Reporting only "completed" loses the last two, which is exactly where silent
    data loss lives. This object carries the three sets, their counts, and the
    per-request ids, and — because provider ordering is not guaranteed — is built
    by mapping on ``custom_id``, never by index.

    The measurement rule for a partial job (card #180 DoD 4) is documented where
    the ingest contract lives, in ``docs/api/ingest.md`` §"Partial completion":
    an expiry is reported with ``status="expired"`` (NOT completed, which would
    pollute p90 — only ``completed`` rows count in percentiles; NOT failed, which
    would lose the "queue was slow" signal), a per-request-failed job as
    ``completed`` with the landed count, and a clean job as ``completed``. The
    client does not invent a fourth reading — ``expired`` is already a first-
    class ``status`` value the ingest routes accept.
    """

    def __init__(self, job, landed_ids, failed_ids, expired_ids,
                 results_by_id=None):
        self.job = job
        self.landed_ids = list(landed_ids)
        self.failed_ids = list(failed_ids)
        self.expired_ids = list(expired_ids)
        # The caller's own result objects, keyed by custom_id, for the landed
        # ones — so map-back is a dict lookup, never a positional zip.
        self.results_by_id = dict(results_by_id or {})

    # ---- counts, so a caller can branch without len() on three lists ---------

    @property
    def landed(self):
        return len(self.landed_ids)

    @property
    def failed(self):
        return len(self.failed_ids)

    @property
    def expired(self):
        return len(self.expired_ids)

    @property
    def total(self):
        return self.landed + self.failed + self.expired

    @property
    def complete(self):
        """True only when every submitted request landed.

        No silent success: a job with anything failed or outstanding at expiry is
        NOT complete (card #180 DoD 5). This is the property a caller checks
        before treating the batch as done.
        """
        return self.total > 0 and self.failed == 0 and self.expired == 0

    def result_for(self, custom_id):
        """The caller's own landed result for one ``custom_id``, or ``None``.

        The map-back the naive zip gets wrong: a lookup by id, so out-of-order
        provider results still reach the right caller object.
        """
        return self.results_by_id.get(custom_id)

    @classmethod
    def from_results(cls, job, results=None, custom_ids=None):
        """Build the split from per-request outcomes, or from the handle status.

        See :meth:`BatchJob.split` for the argument contract. The per-request
        path classifies each result line by whether it carries an error, treats
        any submitted id with no line as expired, and keys the landed results by
        ``custom_id``. The handle-status fallback reads the whole-batch terminal
        state for a provider that reports no lines.
        """
        if results is None and custom_ids is None:
            return cls._from_handle(job)

        results = list(results or [])
        seen = {}
        landed, failed = [], []
        for item in results:
            cid = _custom_id_of(item)
            if cid is None:
                # A line we cannot map is not silently dropped into "landed" —
                # that would be the zip-by-index mistake in another guise. It
                # counts as failed so the caller sees the reconciliation gap.
                failed.append(_UNMAPPED)
                continue
            seen[cid] = item
            if _is_error(item):
                failed.append(cid)
            else:
                landed.append(cid)

        # Anything submitted but never returned is outstanding at expiry.
        submitted = list(custom_ids) if custom_ids is not None else list(seen)
        expired = [cid for cid in submitted if cid not in seen]

        results_by_id = {cid: seen[cid] for cid in landed if cid is not _UNMAPPED}
        return cls(job, landed_ids=[c for c in landed if c is not _UNMAPPED],
                   failed_ids=failed, expired_ids=expired,
                   results_by_id=results_by_id)

    @classmethod
    def _from_handle(cls, job):
        """Coarse split from the whole-batch terminal status.

        For a provider that gives us no per-request lines: an expired handle is
        all-expired, a non-success terminal handle all-failed, a success all-
        landed. There are no ids to list at this granularity, so the sets carry
        a single whole-batch marker each and the counts read 1/0/0-style.
        """
        handle = job.handle
        if _default_expired(handle) or job.expired:
            return cls(job, landed_ids=[], failed_ids=[], expired_ids=[_WHOLE])
        if job._succeeded(handle):
            return cls(job, landed_ids=[_WHOLE], failed_ids=[], expired_ids=[])
        return cls(job, landed_ids=[], failed_ids=[_WHOLE], expired_ids=[])


# Markers for the coarse whole-batch split and an unmappable result line. Kept
# as sentinels rather than magic strings so they cannot collide with a real
# caller custom_id.
_WHOLE = "__batchwatch_whole_batch__"
_UNMAPPED = "__batchwatch_unmapped__"


def _custom_id_of(item):
    """The ``custom_id`` of a provider result line, or ``None``. Duck-typed.

    Reads ``item["custom_id"]`` (or the attribute) — the field OpenAI and
    Anthropic both round-trip on a batch line. Nothing else is read; we never
    touch the request or response body.
    """
    if isinstance(item, dict):
        return item.get("custom_id")
    return getattr(item, "custom_id", None)


def _is_error(item):
    """Did this per-request line fail? Duck-typed against the provider shape.

    A batch output line carries an ``error`` (non-null) on failure, or a
    ``response`` with a non-2xx ``status_code``. We read only those envelope
    fields — never the body — to decide failed vs landed.
    """
    error = item.get("error") if isinstance(item, dict) else getattr(
        item, "error", None)
    if error:
        return True
    response = item.get("response") if isinstance(item, dict) else getattr(
        item, "response", None)
    if isinstance(response, dict):
        code = response.get("status_code")
        if code is not None:
            try:
                return not (200 <= int(code) < 300)
            except (TypeError, ValueError):
                return False
    return False


def _why_fallback(timed_out, expired):
    if timed_out:
        return "missed its deadline"
    if expired:
        return "expired (24h)"
    return "did not succeed"


def _seconds(deadline):
    """Translate a deadline to seconds, or None when there is no guard.

    Accepts the same duration language as the rest of the client — "15m",
    "6h", "30s", "2d" — and a bare number as seconds. ``None`` means no
    deadline (no guard). An unparseable string is treated as no guard rather
    than a guess (rule #30): we will not blow a deadline the caller never
    actually set because we misread "fifteen minutes".

    Kept as a thin wrapper over the client's own ``_seconds`` so there is one
    duration parser, not two (the epic: reuse, do not fork).
    """
    from .client import _seconds as parse
    return parse(deadline)
