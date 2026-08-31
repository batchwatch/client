# -*- coding: utf-8 -*-
"""batchwatch client.

Two rules shape this file.

**It never fails upwards.** If batchwatch is down, slow or broken, the
caller's batch job must not notice. Every network call happens on a daemon
thread with a short timeout, and every error is swallowed and logged at
DEBUG. The only exception that ever leaves this module is the caller's own.

**It never sends content.** Prompts, responses, system prompts, tool calls,
file names - none of it. The payload is built from a fixed allowlist of
fields: provider, model, mode, endpoint, request count, token counts and
timestamps. There is no field to put text in, by construction.

    from batchwatch import Batchwatch

    bw = Batchwatch(token="bw_...")            # token is optional

    # 1) before you submit: does this belong in the queue?
    if bw.should_batch("gpt-5.6-sol", max_wait="15m"):
        job = client.batches.create(...)
    else:
        answer = client.chat.completions.create(...)

    # 2) measure it
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        ...
        t.done(output_tokens=4519)
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager

from .spool import MAX_BATCH, Spool

__all__ = ["Batchwatch", "BatchwatchAuthError", "track"]

log = logging.getLogger("batchwatch")


class BatchwatchAuthError(RuntimeError):
    """Raised when an action REQUIRES a key and none is set.

    The measurement path fails open - with no key it degrades silently,
    because a missing telemetry call must never stand in the way of the
    user's job. But a subscription is an EXPLICIT action against an
    authorized route: here a silent no-op would be a lie - the user thinks
    he subscribed, and did not. So we say it out loud instead.
    """

VERSION = "0.2.2"
DEFAULT_URL = os.getenv("BATCHWATCH_URL", "https://batchwatch.dev")
TIMEOUT_S = float(os.getenv("BATCHWATCH_TIMEOUT", "2.0"))

# How often, at most, we try to drain the spool on our own.
SPOOL_INTERVAL_S = 60.0

# How long the completion waits for the start call's id to land. Only the
# background thread waits - the caller is long gone.
ID_WAIT_S = 3.0

# Field names that may leave the machine. Nothing else exists in the body.
# The test test_no_content.py holds the list fixed.
#
# The last four (acted_verdict, deadline_s, quoted_p50_s, quoted_p90_s) are
# the outcome measurement (#101): the advice we gave ourselves, attached to
# the later completion so the SERVER can compare its own measured duration
# with what we promised. All of it is numbers and a decision we made
# ourselves - no new PII.
ALLOWED_FIELDS = frozenset([
    "provider", "model", "mode", "endpoint", "requests",
    "input_tokens", "output_tokens", "started_at", "ended_at",
    "status", "ttfb_ms", "source",
    "acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s",
])


def _seconds(max_wait):
    """Translate a max_wait to seconds, or None if we cannot.

    The caller typically writes "15m", "1h", "30s" or "2d" - the same
    language ``/v1/should-i-batch`` itself accepts. A bare number is read as
    seconds. If we cannot parse it, we send nothing rather than a guess
    (rule #30).
    """
    if max_wait is None:
        return None
    if isinstance(max_wait, (int, float)):
        return float(max_wait)
    s = str(max_wait).strip().lower()
    if not s:
        return None
    factor = {"s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}
    unit = s[-1]
    if unit in factor:
        number, mult = s[:-1], factor[unit]
    else:
        number, mult = s, 1.0
    try:
        return float(number) * mult
    except ValueError:
        return None


def _default_spool():
    v = os.getenv("BATCHWATCH_SPOOL")
    if v is not None:
        return v or None                      # empty string turns the spool off
    return os.path.join(tempfile.gettempdir(), "batchwatch-spool.jsonl")


class Batchwatch:
    """The client. Every submission is non-blocking and fails open.

    Args:
        token: API key. Falls back to ``$BATCHWATCH_TOKEN``. Optional for
            measuring, required for replaying a spool.
        base_url: Defaults to ``$BATCHWATCH_URL`` or https://batchwatch.dev
        timeout: Seconds per HTTP call. Defaults to ``$BATCHWATCH_TIMEOUT``
            or 2.0.
        enabled: ``False`` turns every network call into a no-op.
        spool: Path to the spool file, ``None`` to disable. Defaults to
            ``$BATCHWATCH_SPOOL`` or a file in the temp directory. Spooling
            is inactive without a token, because the replay route requires
            one.
    """

    def __init__(self, token=None, base_url=None, timeout=None, enabled=True,
                 spool=_default_spool):
        self.token = token or os.getenv("BATCHWATCH_TOKEN")
        self.base = (base_url or DEFAULT_URL).rstrip("/")
        self.timeout = timeout if timeout is not None else TIMEOUT_S
        self.enabled = enabled
        self._threads = []
        path = spool() if callable(spool) else spool
        # Without a key /v1/calls/complete cannot accept, so a spool file
        # could never be sent. So we do not write one.
        self.spool = Spool(path) if (path and self.token) else None
        if path and not self.token:
            log.debug("batchwatch: no token - spool disabled "
                      "(/v1/calls/complete requires a key)")
        self._spool_last = 0.0
        self._spool_lock = threading.Lock()
        # Last advice per model (#101). When should_batch answers, we store
        # here what we recommended + the quoted percentiles, so the NEXT
        # completion for the same model can attach them. The correlation is a
        # documented approximation: latest-advice-per-model, not per-job.
        self._advice = {}
        self._advice_lock = threading.Lock()

    # ----------------------------------------------------------------- core

    def _call(self, path, method="GET", body=None, timeout=None, idem=None):
        """One HTTP call. Raises on failure - only public methods swallow.

        ``idem`` is an optional ``Idempotency-Key`` header value. On the write
        routes (``/v1/calls`` and ``/v1/calls/complete``) it lets the server
        dedup a resend: the SAME body plus the SAME key writes the measurement
        once, no matter how many times a die-and-reflush sends it (#30). The
        key is derived deterministically from the record (see ``_idem_*``), so
        the replay carries byte-for-byte the same key as the first attempt.
        """
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method)
        req.add_header("user-agent", "batchwatch-python/" + VERSION)
        if data:
            req.add_header("content-type", "application/json")
        if self.token:
            req.add_header("authorization", "Bearer " + self.token)
        if idem:
            req.add_header("idempotency-key", idem)
        with urllib.request.urlopen(req, timeout=timeout or self.timeout) as r:
            raw = r.read().decode("utf-8")
            return json.loads(raw) if raw.strip() else None

    def _in_background(self, fn):
        """Run on a daemon thread. Errors are swallowed - this must never
        take the caller's own call down with it."""
        if not self.enabled:
            return

        def wrap():
            try:
                fn()
            except urllib.error.HTTPError as e:
                log.debug("batchwatch %s: %s", e.code, e.reason)
            except Exception as e:                                # noqa: BLE001
                log.debug("batchwatch unavailable: %s", e)

        t = threading.Thread(target=wrap, daemon=True)
        t.start()
        # Clean up threads that have finished, so the list does not grow
        # without end in a long-running process.
        self._threads = [x for x in self._threads if x.is_alive()]
        self._threads.append(t)
        return t

    def flush(self, timeout=5.0):
        """Wait for outstanding submissions. Call before the process exits."""
        deadline = time.time() + timeout
        for t in list(self._threads):
            t.join(max(0.0, deadline - time.time()))
        self._threads = [t for t in self._threads if t.is_alive()]
        return not self._threads

    # ------------------------------------------------------------- decision

    def wait_now(self, model, provider="openai", mode="batch"):
        """What the queue is doing right now, or None if we cannot say."""
        try:
            r = self._call("/v1/wait?" + urllib.parse.urlencode(
                {"provider": provider, "model": model, "mode": mode}))
            if not r:
                return None
            return None if r.get("verdict") == "insufficient_data" else r
        except Exception as e:                                    # noqa: BLE001
            log.debug("batchwatch wait failed: %s", e)
            return None

    def advice(self, model, max_wait=None, provider="openai",
               input_tokens=None, output_tokens=None, max_tokens=None,
               risk="p90"):
        """The whole verdict. Returns None if we cannot answer.

        ``output_tokens`` is usually UNKNOWN at this point - the model
        decides them. The default is therefore None, not zero. Sending zero
        would make the server compute the saving on zero output, and output
        costs five to six times as much as input: the answer would be
        systematically too low, with nobody able to see it.

        If you know a ceiling, send ``max_tokens``. Otherwise leave both out
        and let the server either estimate from measured jobs or say it
        cannot.
        """
        q = {"provider": provider, "model": model, "risk": risk}
        for name, value in (("input_tokens", input_tokens),
                            ("output_tokens", output_tokens),
                            ("max_tokens", max_tokens)):
            if value is not None:
                q[name] = int(value)
        if max_wait is not None:
            q["max_wait"] = max_wait
        try:
            return self._call("/v1/should-i-batch?" + urllib.parse.urlencode(q))
        except Exception as e:                                    # noqa: BLE001
            log.debug("batchwatch advice failed: %s", e)
            return None

    def should_batch(self, model, max_wait=None, default=False, **kw):
        """True/False. On any doubt you get ``default`` back.

        We never guess on the caller's behalf: if we cannot answer, the
        caller gets his own predetermined value. The default is False - "run
        it synchronously" - which is the safe way to be wrong, because a
        synchronous call merely costs more, while an unexpected eight-hour
        queue can take down a product.
        """
        r = self.advice(model, max_wait=max_wait, **kw)
        if not r:
            return default
        v = r.get("verdict")
        if v == "run_batch":
            answer = True
        elif v in ("run_sync", "batch_at"):
            answer = False
        else:
            answer = default
        self._remember_advice(model, answer, max_wait, r)
        return answer

    def _remember_advice(self, model, acted_verdict, max_wait, response):
        """Store the advice we just gave for THIS model (#101).

        Only numbers and our own decision end up here - no user data. The
        quoted percentiles are taken from the server's response; if one of
        them is missing, we store None and simply do not attach it (rule #30:
        we do not invent a zero).
        """
        advice = {
            "acted_verdict": acted_verdict,
            "deadline_s": _seconds(max_wait),
            "quoted_p50_s": response.get("p50_s"),
            "quoted_p90_s": response.get("p90_s"),
        }
        with self._advice_lock:
            self._advice[model] = advice

    def _get_advice(self, model):
        """The latest advice for a model, or None. The approximation is
        latest-advice-per-model: the newest should_batch attaches to the
        next completion of the same model."""
        with self._advice_lock:
            return self._advice.get(model)

    # ---------------------------------------------------------- subscription

    def subscribe(self, channel, target, secret=None, providers=None,
                  models=None, min_severity=None):
        """Subscribe to outcome alerts for THIS key. Returns the row.

        ``channel`` is "webhook" or "slack", ``target`` an https-URL.
        ``secret`` applies only to webhook: if you omit it, the server makes
        one itself and returns the plaintext ONCE in ``secret`` - read it here
        and configure your receiver, it never comes again. ``providers`` and
        ``models`` are comma-strings (or omit = all), ``min_severity`` is
        "degraded" or "severe".

        Unlike the measurement path, this one does NOT fail open: subscribing
        is an explicit action against an authorized route, so without a key we
        raise ``BatchwatchAuthError`` rather than silently pretend.
        """
        self._require_key("subscribe")
        body = {"channel": channel, "target": target}
        for name, value in (("secret", secret), ("providers", providers),
                            ("models", models), ("min_severity", min_severity)):
            if value is not None:
                body[name] = value
        return self._call("/v1/subscriptions", "POST", body)

    def subscriptions(self):
        """THIS key's active subscriptions, as a list. Never the secret."""
        self._require_key("subscriptions")
        r = self._call("/v1/subscriptions")
        return (r or {}).get("subscriptions", [])

    def unsubscribe(self, sub_id):
        """Revoke one of your OWN subscriptions by numeric id. Returns the response."""
        self._require_key("unsubscribe")
        return self._call("/v1/subscriptions/%s" % sub_id, "DELETE")

    def _require_key(self, action):
        """Raise clearly if there is no key. The subscription routes are
        per-key - without one there is no one to bind the subscription to."""
        if not self.token:
            raise BatchwatchAuthError(
                "batchwatch: %s requires a key - set token=... or "
                "$BATCHWATCH_TOKEN" % action)

    # ------------------------------------------------------- read your own key

    def my_calls(self, after=None, limit=None):
        """The measurements THIS key has contributed. Requires a key.

        ``GET /v1/calls/mine`` returns everything the service holds that came
        from your key - the only readback there is: there is no route to a
        single call by id, and none to anyone else's rows. Use it to verify a
        measurement landed after ``track()`` / ``flush_spool()``.

        Returns the server's row verbatim: ``{"label", "count", "next",
        "calls": [...], "note"}``. ``next`` is a ready-made relative URL for the
        following page (``null`` on the last), keyed on ``started_server`` so a
        walk cannot skip a row that arrives mid-walk.

        Args:
            after: unix seconds; only rows with ``started_server`` strictly
                greater come back. Omit for the first page.
            limit: rows per page, clamped server-side to 1-1000 (default 500).

        Like ``subscribe()`` this does NOT fail open: the route is per-key, so
        without one we raise ``BatchwatchAuthError`` rather than pretend.
        """
        self._require_key("my_calls")
        q = {}
        if after is not None:
            q["after"] = int(after)
        if limit is not None:
            q["limit"] = int(limit)
        path = "/v1/calls/mine"
        if q:
            path += "?" + urllib.parse.urlencode(q)
        return self._call(path)

    def key_status(self):
        """THIS key's tier, contribution status and quota. Requires a key.

        ``GET /v1/keys/current`` returns the row verbatim: ``{"label", "tier",
        "contributing", "recent_measurements", "required", "window_days",
        "delayed_by_s", "live", "quota": {...}}``. ``tier`` is the *effective*
        tier derived from your measurements (``free`` / ``contributor``; only
        ``paid`` is operator-assigned), and ``quota`` reports the calls window
        for the gated routes.

        Like ``subscribe()`` this does NOT fail open: without a key there is no
        key to describe, so we raise ``BatchwatchAuthError``.
        """
        self._require_key("key_status")
        return self._call("/v1/keys/current")

    # ------------------------------------------------------------ measurement

    @contextmanager
    def track(self, model, provider="openai", mode="batch", requests=1,
              input_tokens=None, endpoint=None):
        """Measure one call. Submission happens in the background.

        No exception from batchwatch ever reaches the caller. An exception
        from the caller's own block is recorded as ``failed`` and re-raised
        untouched.
        """
        t = _Tracker(self, provider, model, mode, requests, input_tokens,
                     endpoint)
        t._start()
        try:
            yield t
        except BaseException:
            t.done(status="failed")
            raise
        else:
            if not t._finished:
                t.done()

    # ------------------------------------------------------------- job (#178)

    def batch(self, model, deadline=None, on_deadline=None, provider="openai",
              **kw):
        """A high-level batch job: deadline guard (#178) + poll loop (#179).

        The epic's promise: *we take the callable, never the payload*. You give
        us the two callables — the batch-create and the synchronous fallback —
        and we run them, watch the deadline, poll the batch, and hand back a
        result. We never see or construct the provider payload, exactly as with
        ``track()``.

            with bw.batch("gpt-5.6-sol", deadline="15m",
                          on_deadline=lambda: client.chat.completions.create(...)) as job:
                job.submit(lambda: client.batches.create(...))
            result = job.result()

        If the batch finishes before ``deadline`` you get its result. If the
        deadline arrives first we cancel the batch (best-effort), run
        ``on_deadline`` and return that instead — so the caller's job always
        gets an answer, on time. Every fallback is reported down the existing
        #101 accuracy path (``acted_verdict=False`` on a completion) so the
        server can score the prediction; nothing new is sent.

        ``result()`` owns the poll loop (#179): exponential backoff with jitter,
        a rate-limit floor so it cannot hammer the provider, and a first cadence
        informed by the model's measured p50 (read fail-open — an unreachable
        batchwatch just polls on the fixed schedule). For an async / worker
        context, ``job.poll_once()`` drives the same state machine one step at a
        time without blocking a thread. And ``job.split(results, custom_ids)``
        separates a partial batch into landed / failed / expired mapped by
        ``custom_id``, with ``job.retry_failed(resubmit)`` resubmitting only the
        failed subset, idempotently (#180).

        Args:
            model: model name, as everywhere else in the client.
            deadline: how long to wait before falling back — "15m", "6h", a
                bare number of seconds, or ``None`` for no guard. Same duration
                language as ``should_batch``'s ``max_wait``.
            on_deadline: zero-argument callable run when the deadline fires,
                whose result becomes the job's result. Required only if a
                deadline can actually fire.
            provider: for the outcome measurement's provider field.

        Poll-cadence keyword args (all optional, all with sane defaults):
            ``poll_base`` / ``poll_floor`` / ``poll_ceiling`` — seconds: the
            first interval when no p50 is known, the rate-limit floor, and the
            backoff ceiling. ``poll_backoff`` — the multiplier each miss.
            ``poll_jitter`` — full-jitter fraction (0..1). ``use_p50_cadence`` —
            ``False`` to ignore the measured p50 and always start at
            ``poll_base``. ``clock`` / ``sleep`` / ``rng`` — injectable seams for
            deterministic tests; leave them for real time / random in production.

        Duck-typed by default against the OpenAI/Anthropic batch shape; pass
        ``poll=`` / ``cancel=`` / ``result_of=`` / ``succeeded=`` / ``expired=``
        callables for a provider whose handle looks different. See
        :class:`~batchwatch.job.BatchJob`.
        """
        from .job import BatchJob
        return BatchJob(self, model, deadline=deadline, on_deadline=on_deadline,
                        provider=provider, **kw)

    def _record_job_outcome(self, model, provider, acted_verdict, deadline_s):
        """Report a deadline-guard outcome down the existing #101 path.

        The deadline guard is a should_batch-style prediction carried out: when
        it falls back, the outcome is the server's ``run_sync`` case ("batching
        would have missed"). #101 already carries exactly that — a completion
        measurement bearing ``acted_verdict`` and ``deadline_s``, which the
        server judges against its own measured duration and rolls into
        ``/v1/accuracy`` (the server's verdict-accuracy rollup). So we seed the same
        per-model advice slot ``should_batch`` writes and emit a completion
        through the SAME ``track()`` path — no second reporter, no new route.

        A completion in time carries ``acted_verdict=True`` (the batch held the
        deadline); a fallback carries ``False``. Both sides are reported, which
        is what keeps the accuracy number honest. Percentiles are omitted, not
        invented as zero (rule #30): the guard did not quote a p90.
        """
        with self._advice_lock:
            self._advice[model] = {
                "acted_verdict": acted_verdict,
                "deadline_s": deadline_s,
                "quoted_p50_s": None,
                "quoted_p90_s": None,
            }
        with self.track(model, provider=provider, mode="batch") as t:
            t.done()

    # ---------------------------------------------------------------- spool

    def flush_spool(self, timeout=None):
        """Send everything waiting on disk. Returns the number accepted.

        Synchronous and safe to call from a shutdown hook. Never raises.
        Records the server rejects as invalid are dropped - they will never
        become valid - and the count is logged.
        """
        if not self.spool or not self.enabled:
            return 0
        records = self.spool.take()
        if not records:
            return 0
        sent = 0
        rest = list(records)
        while rest:
            group, rest = rest[:MAX_BATCH], rest[MAX_BATCH:]
            try:
                # The key is derived from the group itself: if the same spool
                # is sent again after a crash, the records chunk identically
                # (the spool preserves order), so the key is the same and the
                # server dedups the double write (#30).
                r = self._call("/v1/calls/complete", "POST", group,
                               timeout=timeout or max(self.timeout, 10.0),
                               idem=_idem_complete(group))
            except Exception as e:                                # noqa: BLE001
                log.debug("batchwatch: spool could not be sent: %s", e)
                # The group that failed stays put together with the rest.
                self.spool.keep(group + rest)
                return sent
            sent += (r or {}).get("accepted", 0)
            rejected = (r or {}).get("rejected", 0)
            if rejected:
                log.debug("batchwatch: %d spooled measurements were rejected "
                          "and dropped", rejected)
        self.spool.keep([])
        log.debug("batchwatch: %d spooled measurements sent", sent)
        return sent

    def _maybe_flush_spool(self):
        """Called from the background thread AFTER a successful call - so we
        know the network is up right now, and we avoid hammering a server
        that is not answering anyway."""
        if not self.spool:
            return
        now = time.time()
        with self._spool_lock:
            if now - self._spool_last < SPOOL_INTERVAL_S:
                return
            self._spool_last = now
        try:
            self.flush_spool()
        except Exception as e:                                    # noqa: BLE001
            log.debug("batchwatch: spool drain failed: %s", e)

    def _spool_measurement(self, body):
        """Store a COMPLETED measurement that could not be delivered."""
        if self.spool:
            self.spool.append(body)
        else:
            log.debug("batchwatch: the measurement was lost (no spool)")


class _Tracker:
    """Handle for one measurement in flight. Yielded by ``track()``."""

    def __init__(self, bw, provider, model, mode, requests, input_tokens,
                 endpoint):
        self.bw = bw
        self.body = {"provider": provider, "model": model, "mode": mode,
                     "requests": requests, "endpoint": endpoint}
        self.input_tokens = input_tokens
        self.id = None
        self._t0 = time.time()
        self._finished = False
        self._lock = threading.Lock()

    def _start(self):
        body = dict(self.body)
        body["input_tokens"] = self.input_tokens
        body["started_at"] = _iso(self._t0)

        def send():
            r = self.bw._call("/v1/calls", "POST", _scrub(body),
                              idem=_idem_start(body))
            with self._lock:
                self.id = r.get("id") if r else None
            if r and r.get("warning"):
                log.warning("batchwatch: %s", r["warning"])
            self.bw._maybe_flush_spool()
        self.bw._in_background(send)

    def started(self, input_tokens=None):
        """Update the token count when it is only known after submission."""
        if input_tokens is not None:
            self.input_tokens = input_tokens

    def done(self, output_tokens=None, status="completed", ttfb_ms=None):
        """Close the measurement.

        ``output_tokens`` stays None when you do not know it. It is never
        defaulted to zero: zero is a measurement, absence is not, and the
        server prices them differently on purpose.
        """
        if self._finished:
            return
        self._finished = True
        end = time.time()

        # The outcome measurement (#101): the latest advice for THIS model,
        # attached to the completion. No advice -> empty -> the fields are
        # omitted entirely.
        advice = _outcome_fields(self.bw._get_advice(self.body.get("model")))

        def send():
            # Wait briefly for the id to land from the start call.
            deadline = time.time() + ID_WAIT_S
            while self.id is None and time.time() < deadline:
                time.sleep(0.05)
            full = dict(self.body)
            full.update({"input_tokens": self.input_tokens,
                         "output_tokens": output_tokens, "status": status,
                         "started_at": _iso(self._t0), "ended_at": _iso(end)})
            if ttfb_ms is not None:
                full["ttfb_ms"] = ttfb_ms
            full.update(advice)
            if self.id:
                try:
                    self.bw._call("/v1/calls/%s" % self.id, "PATCH", _scrub(dict({
                        "status": status, "output_tokens": output_tokens,
                        "ttfb_ms": ttfb_ms, "ended_at": _iso(end)}, **advice)))
                    return
                except Exception as e:                            # noqa: BLE001
                    # The server already has the start. A spooled resend can
                    # therefore produce a duplicate if the PATCH did reach the
                    # server after all - chosen on purpose: a duplicate can be
                    # seen in the dataset, a lost measurement cannot.
                    log.debug("batchwatch: PATCH failed (%s) - spooling", e)
                    self.bw._spool_measurement(_scrub(full))
                    return
            # The start call never reached us. Send the whole measurement in
            # one go rather than lose it. The idempotency key is derived from
            # the measurement itself, so a later spool replay of exactly this
            # record carries the SAME key and gets deduped (#30).
            scrubbed = _scrub(full)
            try:
                self.bw._call("/v1/calls/complete", "POST", scrubbed,
                              idem=_idem_complete([scrubbed]))
            except Exception as e:                                # noqa: BLE001
                log.debug("batchwatch: complete failed (%s) - spooling", e)
                self.bw._spool_measurement(scrubbed)
        self.bw._in_background(send)

    def failed(self, status="failed"):
        """Record the job as not completed. An unfinished wait is not a wait."""
        self.done(status=status)


def _outcome_fields(advice):
    """The fields from a stored advice that may be attached to a completion (#101).

    Only non-None values come along: if a percentile or a deadline is
    missing, the field is OMITTED entirely - we do not invent a zero (rule
    #30). With no advice at all the result is an empty dict, so nothing is
    attached.
    """
    if not advice:
        return {}
    fields = ("acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s")
    return {k: advice[k] for k in fields
            if advice.get(k) is not None}


def _scrub(body):
    """Drop everything that is not on the allowlist.

    Last stop before the network. Even though no public method accepts free
    text, THIS function must be the place you can point at when someone asks
    "how do you know a prompt cannot escape".
    """
    return {k: v for k, v in body.items() if k in ALLOWED_FIELDS}


def _iso(ts):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts))


# -------------------------------------------------------- idempotency (#30)
#
# The die-and-reflush problem: the process dies with a completed measurement
# on disk, restarts, and replays it. If the first attempt already reached the
# server, the replay must NOT count the same job twice - a duplicate row drags
# the percentiles (the whole product) toward the slow tail, because the slow
# calls are exactly the ones that time out and get resent.
#
# The fix is an Idempotency-Key the server dedups on. The one rule that makes
# it work: the key must be DERIVED FROM THE RECORD, deterministically, so the
# replay reconstructs byte-for-byte the same key as the first attempt. A fresh
# key at send time (a UUID minted per call) would give the replay a DIFFERENT
# key, the server would see two different keys, and nothing would dedup. So the
# key is a pure function of the measurement content - the record IS its own
# persisted key material, carried on the spooled line without a schema change.
#
# The scheme mirrors backfill.py's send(): a readable, namespaced string built
# from the identifying fields. Timestamps are second-resolution ISO ('...Z'),
# printable ASCII with no control characters, so the server's key contract
# (non-empty, <=255 chars, no control chars) always holds.
#
# The key must be a pure function of the WHOLE record, not just a few of its
# fields. started_at is second-resolution, so two DISTINCT measurements of the
# same provider+model within one second would otherwise share a start key - and
# the server refuses a reused key that carries a different body (409
# body_differs), silently dropping the second measurement. A busy pipeline
# finishing several same-model calls in a second is exactly the case that
# matters, so the start key folds in a content hash of the full (scrubbed) start
# body. Identical bodies still hash the same, so a genuine retry or a
# die-and-reflush replay reconstructs the same key and dedups; different bodies
# get different keys and both land.

def _content_hash(body):
    """A short, stable content hash of a record.

    Hex SHA-256 (first 16 bytes) of the record's canonical JSON, serialised in
    the same fixed field order the client sends on the wire - so the same
    record hashes to the same value every time, on every run, and a replay
    reconstructs it exactly. Printable ASCII, no control characters, well
    within the server's 255-char key limit.
    """
    canonical = json.dumps(body).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()[:32]


def _idem_start(body):
    """Per-record key for ``POST /v1/calls`` (the start call).

    Keeps the readable provider/model prefix for logs, then a content hash of
    the full (scrubbed) start body so two distinct measurements in the same
    second do not collide. The hash is over the scrubbed body - the exact bytes
    that go on the wire - and is only ever computed live at the start POST,
    never reconstructed from a spool line, so the cross-client spool-replay key
    format (``_idem_complete``) is untouched.
    """
    scrubbed = _scrub(body)
    return "bw-start-%s-%s-%s" % (
        scrubbed.get("provider"), scrubbed.get("model"),
        _content_hash(scrubbed))


def _idem_complete(group):
    """Per-request key for ``POST /v1/calls/complete``.

    Derived from the chunk being sent, exactly like backfill.py: a single
    record is just a chunk of one. A reflush of the SAME records re-chunks
    them identically (the spool preserves order), so the same request carries
    the same key and the server dedups it.
    """
    if not group:
        return None
    first, last = group[0], group[-1]
    return "bw-complete-%s-%s-%d-%s" % (
        first.get("provider"), first.get("started_at"),
        len(group), last.get("ended_at"))


_default = None


def track(model, **kw):
    """Shortcut using a shared default client, for getting started fast."""
    global _default
    if _default is None:
        _default = Batchwatch()
    return _default.track(model, **kw)
