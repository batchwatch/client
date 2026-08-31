/**
 * The high-level batch job — the client does the annoying parts.
 *
 * The epic's core promise is *"we take the callable, never the payload"*. Every
 * other batchwatch surface answers a question and hands the decision back to
 * you; this one carries it out. You hand us two callables — the batch-create
 * and the synchronous fallback — and we run them, watch the deadline, poll the
 * batch, and give you a result. We never see or construct the provider payload:
 * there is no field for it, by construction, exactly as with `track()`.
 *
 * ```ts
 * const job = bw.batch('gpt-5.6-sol', {
 *   deadline: '15m',
 *   onDeadline: () => openai.chat.completions.create(...),
 * });
 * await job.submit(() => openai.batches.create(...));
 * const result = await job.result();
 * ```
 *
 * What happens:
 *
 * * `job.submit(fn)` runs your batch-create callable and remembers the handle
 *   it returned and the time it started. We never look inside the handle beyond
 *   the questions we have to ask it — is it done, did it succeed, what did it
 *   return — and those go through callables you can override.
 * * `job.result()` waits for the batch. If it finishes before the deadline you
 *   get its result. If the deadline arrives first, we cancel the batch
 *   (best-effort), run `onDeadline()` and give you *that* result instead —
 *   your job still gets an answer, on time.
 * * **Every fallback is a measured prediction outcome.** A deadline miss is the
 *   server's #101 `run_sync` case ("batching would have missed — running sync
 *   was right"), so we report it down the SAME accuracy path `track()` already
 *   uses: a completion carrying `acted_verdict=false` and the `deadline_s` we
 *   were given. No second reporter, no new route, no payload.
 *
 * The wait itself (#179) owns the poll loop so the caller does not: exponential
 * backoff with jitter, a rate-limit floor so a naive one-second loop against a
 * 24-hour job cannot fire 86,400 requests, a ceiling so the interval does not
 * run away, and a first cadence informed by our own measured p50 for the model
 * — no reason to poll every five seconds against a model whose median queue time
 * is forty minutes. All of it fails open: if batchwatch cannot tell us the p50,
 * we poll on the fixed fallback schedule rather than stopping.
 *
 * Partial completion (#180) is the third promise: a real batch of 20,000
 * requests comes back with some landed, some failed per-request, and some never
 * returned before the 24-hour expiry. `BatchJob.split()` hands you a
 * `BatchResult` that separates those three, mapped back to your own objects by
 * `custom_id` (never by index — provider ordering is not guaranteed), and
 * `BatchJob.retryFailed()` resubmits only the failed subset with a stable
 * idempotency key so a retry cannot duplicate the job.
 */
import { seconds } from './index.ts';

/** Raised for a misuse of the job API that we must not paper over.
 *
 * The measurement path fails open, because a lost telemetry call must never
 * stand in the way of the user's job. The job path is different: it IS the
 * user's job. If we cannot run it as asked — no submit before a result, no
 * fallback to fall back to — a silent no-op would strand the caller waiting on
 * a result that never comes. So we say it out loud instead. */
export class BatchJobError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'BatchJobError';
  }
}

/* ---------------------------------------------------------------- poll cadence
 *
 * The floor is the rate-limit guard: never poll faster than this, no matter how
 * eager the schedule, because a one-second loop against a 24-hour job is 86,400
 * requests and an angry provider. The ceiling stops the backoff running away —
 * once the interval reaches it we keep polling at that cadence rather than
 * doubling forever. The base is where the schedule starts when we have no p50 to
 * inform it. All three are seconds; every one is overridable on bw.batch(...). */
export const POLL_FLOOR_S = 5.0; // rate-limit floor: never poll faster than this
export const POLL_BASE_S = 5.0; // first interval when we have no measured p50
export const POLL_CEILING_S = 300.0; // backoff ceiling: never poll slower than this
export const POLL_BACKOFF = 2.0; // multiply the interval by this each miss
export const POLL_JITTER = 0.5; // full-jitter fraction: sleep in [(1-j)*d, d]

/* How much of a model's measured p50 we spend before the first poll. A median
 * queue time of forty minutes means the batch is very unlikely to be done in the
 * first few minutes, so polling then only burns rate limit. We wait a fraction
 * of the p50, clamped to the ceiling, so a slow model gets a patient first poll
 * and a fast one is not starved. This is the use of our own dataset that the
 * card calls a genuine selling point — nobody without the measurements can do
 * it. */
export const POLL_P50_FRACTION = 0.5;

/** The outcome of a single non-blocking poll — the async/worker driver's view.
 *
 * `BatchJob.pollOnce()` returns one of these constants so a caller driving the
 * loop from their own event loop (rather than letting `result()` block) can
 * decide what to do next without reading provider internals:
 *
 * * `RUNNING`  — not terminal yet; sleep `nextInterval` and poll again.
 * * `DONE`     — terminal and successful; call `result()` for the value.
 * * `EXPIRED`  — terminal via the 24h expiry; a DISTINCT state, never a silent
 *   timeout, so the caller can tell "the queue was slow" from "the batch
 *   failed".
 * * `FAILED`   — terminal but not successful (failed / cancelled).
 *
 * `EXPIRED` and `FAILED` both fall back the same way inside `result()`; they are
 * kept separate here because the caller — and #180's measurement — must be able
 * to tell them apart. */
export const PollState = {
  RUNNING: 'running',
  DONE: 'done',
  EXPIRED: 'expired',
  FAILED: 'failed',
} as const;
export type PollState = (typeof PollState)[keyof typeof PollState];

/* A batch handle is opaque to us. We only ever read the one `status` field the
 * OpenAI / Anthropic batch objects both carry, and the optional `cancel()`. */
export type Handle = unknown;

/** A zero-argument callable returning the provider's batch object (or a promise
 * of one). Typically `() => openai.batches.create(...)`. */
export type CreateFn = () => Handle | Promise<Handle>;

/** The provider result line the caller downloaded from THEIR provider. We read
 * only `custom_id` and the error/status envelope — never the body. */
export type ResultLine = Record<string, unknown>;

/** Provider-shape overrides for a handle that does not duck-type the default. */
export interface BatchHooks {
  poll?: (handle: Handle) => boolean | Promise<boolean>;
  cancel?: (handle: Handle) => void | Promise<void>;
  resultOf?: (handle: Handle) => unknown;
  succeeded?: (handle: Handle) => boolean;
  expired?: (handle: Handle) => boolean;
}

export interface BatchJobOptions extends BatchHooks {
  /** How long to wait before falling back — "15m", "6h", a bare number of
   *  seconds, or null/undefined for no guard. Same duration language as
   *  should_batch's max_wait. */
  deadline?: string | number | null;
  /** Zero-argument callable run when the deadline fires; its result becomes the
   *  job's result. Required only if a deadline can actually fire. */
  onDeadline?: (() => unknown) | null;
  /** For the outcome measurement's provider field. */
  provider?: string;

  /** First interval when no p50 is known (seconds). */
  pollBase?: number;
  /** Rate-limit floor (seconds): the interval never drops below this. */
  pollFloor?: number;
  /** Backoff ceiling (seconds): the interval never rises above this. */
  pollCeiling?: number;
  /** Multiply the interval by this each miss. */
  pollBackoff?: number;
  /** Full-jitter fraction (0..1). */
  pollJitter?: number;
  /** false to ignore the measured p50 and always start at pollBase. */
  useP50Cadence?: boolean;
  /** #178's name for the (then-fixed) poll cadence; an alias for pollBase that
   *  also sets a matching floor so a deadline-guard test polls as fast as it
   *  asked. */
  pollInterval?: number;

  /** Injectable seams for deterministic tests. `clock()` returns a monotonic
   *  time in SECONDS; `sleep(s)` waits that many seconds; `rng()` is in [0,1).
   *  Production leaves them for real time / random. */
  clock?: () => number;
  sleep?: (s: number) => void | Promise<void>;
  rng?: () => number;
}

/* Terminal batch statuses across the providers we have seen. A job in one of
 * these is not going to change again, so waiting longer is pointless. Mirrors
 * the status maps in backfill.py (completed / failed / expired / cancelled),
 * plus OpenAI's "finalizing"-then-"completed" and Anthropic's "ended". */
const TERMINAL_STATUSES = new Set([
  'completed', 'complete', 'succeeded', 'success',
  'failed', 'error', 'errored',
  'expired', 'cancelled', 'canceled', 'ended',
]);

/* The 24h expiry is a TERMINAL state, not "keep waiting" — and it is a distinct
 * one. Counting an expired job as completed pollutes the accuracy number;
 * counting it as a plain failure loses the signal that the queue was slow. So we
 * name it separately (both here for the poll loop and in #180's split). */
const EXPIRED_STATUSES = new Set(['expired']);

const SUCCESS_STATUSES = new Set([
  'completed', 'complete', 'succeeded', 'success', 'ended',
]);

/** The lower-cased status string of a handle, or "". Duck-typed.
 *
 * Reads `handle.status` (property or dict key) and nothing else. Never touches
 * the payload. */
function statusOf(handle: Handle): string {
  const h = handle as { status?: unknown } | null | undefined;
  const status = h == null ? undefined : h.status;
  return status == null ? '' : String(status).toLowerCase();
}

/** Is this batch finished? Duck-typed against the common provider shape.
 *
 * The OpenAI / Anthropic batch objects both expose a `status` string. We read it
 * and nothing else — we never touch the payload. "Finished" means a terminal
 * status; anything else (`in_progress`, `validating`, none) means keep waiting.
 *
 * A provider whose handle does not look like this passes its own `poll` callable
 * to `bw.batch`; this default just makes the common case work with no wiring. */
export function defaultPoll(handle: Handle): boolean {
  return TERMINAL_STATUSES.has(statusOf(handle));
}

/** Did the batch finish *successfully* (as opposed to failed/expired)?
 *
 * Only a real success returns the batch result; a failed or expired batch falls
 * through to the deadline fallback the same as a timeout would, because the
 * caller still needs an answer. Duck-typed like `defaultPoll`. */
function defaultSucceeded(handle: Handle): boolean {
  return SUCCESS_STATUSES.has(statusOf(handle));
}

/** Did the batch reach the 24h expiry? Duck-typed against `status`.
 *
 * Kept separate from `defaultSucceeded` so an expiry is a distinct terminal
 * state the caller and the measurement can see — never silently a timeout
 * (card #179 DoD 4, #180 DoD 5). */
function defaultExpired(handle: Handle): boolean {
  return EXPIRED_STATUSES.has(statusOf(handle));
}

/** What the caller gets back for a completed batch: the handle itself.
 *
 * We do not download or parse the batch output — that is the caller's data and
 * their provider SDK's job. Handing back the terminal handle lets them read
 * `handle.output_file_id` (or whatever their provider calls it) themselves.
 * Override with `resultOf` if you want something else. */
function defaultResult(handle: Handle): unknown {
  return handle;
}

/** Best-effort cancel of a running batch. Never raises upward.
 *
 * Duck-typed against a `handle.cancel()` method if the provider object carries
 * one; otherwise a no-op. The deadline guard has already decided to fall back,
 * so a cancel that fails to land only wastes provider spend on a batch nobody
 * will read — it must never take down the caller's job. Pass `cancel` for a
 * provider whose cancel lives elsewhere. */
async function defaultCancel(handle: Handle): Promise<void> {
  const fn = (handle as { cancel?: unknown } | null)?.cancel;
  if (typeof fn === 'function') await (fn as () => unknown).call(handle);
}

/* The client surface the job leans on. Kept as a minimal structural type so the
 * job does not need to import the Batchwatch class (which imports this file). */
export interface JobClient {
  waitNow(model: string, opts?: { provider?: string; mode?: string }):
    Promise<Record<string, unknown> | null>;
  _recordJobOutcome(model: string, provider: string, actedVerdict: boolean,
    deadlineS: number | null): void;
  batch(model: string, opts?: BatchJobOptions): BatchJob;
}

/** One high-level batch job: deadline guard (#178), poll loop (#179).
 *
 * Created by `Batchwatch.batch`. `result()` awaits, polling with backoff and
 * jitter until the batch is terminal or the deadline fires. For an async /
 * worker context that drives its own loop, `pollOnce()` steps the same state
 * machine one step at a time.
 *
 * The `clock` / `sleep` / `rng` seams exist for deterministic tests: the backoff
 * schedule and its jitter are pure functions of these, so a fake clock and a
 * fake rng pin the exact poll count with no real sleeps. Production leaves them
 * as the real Date/setTimeout/Math.random. */
export class BatchJob {
  readonly model: string;
  readonly provider: string;
  readonly onDeadline: (() => unknown) | null;

  handle: Handle = null; // the provider's batch object

  private bw: JobClient;
  private deadlineS: number | null;
  private pollHook: (handle: Handle) => boolean | Promise<boolean>;
  private cancelHook: (handle: Handle) => void | Promise<void>;
  private resultOfHook: (handle: Handle) => unknown;
  private succeededHook: (handle: Handle) => boolean;
  private expiredHook: (handle: Handle) => boolean;

  private pollFloor: number;
  private pollCeiling: number;
  private pollBase: number;
  private pollBackoff: number;
  private pollJitter: number;
  private useP50Cadence: boolean;

  private clock: () => number;
  private sleepFn: (s: number) => void | Promise<void>;
  private rand: () => number;

  private submittedAt: number | null = null; // monotonic clock at submit
  private result_: unknown = null;
  private fellBack_ = false; // did the deadline guard fire?
  private expiredFlag = false; // did the batch hit the 24h expiry?
  private resolved = false; // has result() run to completion?
  private interval: number | null = null; // current backoff interval, lazily seeded
  private pollCount_ = 0; // how many times we asked "are you done?"
  private retries: Map<string, BatchJob> | null = null;
  /* A submit that was fired without being awaited (retryFailed spawns a child
   * synchronously to mirror the Python API). result()/pollOnce() await this so a
   * caller that does not itself await submit() still sees the handle land. */
  private pendingSubmit: Promise<Handle> | null = null;

  constructor(bw: JobClient, model: string, opts: BatchJobOptions = {}) {
    this.bw = bw;
    this.model = model;
    this.provider = opts.provider ?? 'openai';
    this.onDeadline = opts.onDeadline ?? null;
    this.deadlineS = seconds(opts.deadline ?? null);

    this.pollHook = opts.poll ?? defaultPoll;
    this.cancelHook = opts.cancel ?? defaultCancel;
    this.resultOfHook = opts.resultOf ?? defaultResult;
    this.succeededHook = opts.succeeded ?? defaultSucceeded;
    this.expiredHook = opts.expired ?? defaultExpired;

    /* `pollInterval` is #178's name for the (then-fixed) poll cadence. #179
     * renamed it to `pollBase` (the FIRST interval before backoff) and split out
     * an explicit `pollFloor` (the rate-limit guard). We honour the old name as
     * an alias so #178's two-callable usage — and its tests, which set a tiny
     * interval to make the deadline fire fast — keep working untouched (epic rule
     * #4). When only `pollInterval` is given, a small value is also taken as the
     * floor so the deadline-guard tests still poll as fast as they asked, not
     * clamped up to the 5s default. */
    let pollBase = opts.pollBase;
    let pollFloor = opts.pollFloor;
    if (pollBase === undefined) {
      pollBase = opts.pollInterval !== undefined ? opts.pollInterval : POLL_BASE_S;
    }
    if (pollFloor === undefined) {
      pollFloor = opts.pollInterval !== undefined
        ? Math.min(opts.pollInterval, POLL_FLOOR_S)
        : POLL_FLOOR_S;
    }

    /* Poll cadence (#179). The floor and ceiling are the two guard rails; the
     * base is stored raw because EVERY interval that reaches a sleep goes through
     * clamp(), which is the ONE place the floor and ceiling are applied (P7: one
     * canonical site, so the rate-limit floor cannot be half-removed). A base
     * below the floor therefore still polls at the floor, without a second clamp
     * here to keep in step with the first. */
    this.pollFloor = Math.max(0.001, Number(pollFloor));
    this.pollCeiling = Math.max(this.pollFloor, Number(opts.pollCeiling ?? POLL_CEILING_S));
    this.pollBase = Math.max(0.0, Number(pollBase));
    this.pollBackoff = Math.max(1.0, Number(opts.pollBackoff ?? POLL_BACKOFF));
    this.pollJitter = Math.min(1.0, Math.max(0.0, Number(opts.pollJitter ?? POLL_JITTER)));
    this.useP50Cadence = opts.useP50Cadence ?? true;

    /* Injectable seams for deterministic tests; real time/random otherwise.
     * clock() is in SECONDS (Date.now()/1000 mirrors time.monotonic()). */
    this.clock = opts.clock ?? (() => Date.now() / 1000);
    this.sleepFn = opts.sleep
      ?? ((s: number) => new Promise<void>((ok) => setTimeout(ok, s * 1000)));
    this.rand = opts.rng ?? Math.random;
  }

  /* --------------------------------------------------------------- lifecycle */

  /** Run the caller's batch-create callable and remember the handle.
   *
   * `create` is a zero-argument callable that returns the provider's batch
   * object (or a promise of one) — typically `() => openai.batches.create(...)`.
   * We call it, store what it returns, and start the deadline clock. We never
   * inspect the payload it built; the handle is opaque to us except for the
   * questions the poll/result callables ask of it.
   *
   * Rejecting from `create` is the caller's own error and is left untouched —
   * the batch never started, so there is nothing for us to guard. */
  async submit(create: CreateFn): Promise<Handle> {
    if (this.handle !== null) {
      throw new BatchJobError(
        'batchwatch: this job was already submitted - create a new '
        + 'bw.batch(...) for a second batch');
    }
    const handle = await create();
    this.handle = handle;
    this.submittedAt = this.clock();
    return handle;
  }

  /** Await a submit that was fired but not awaited by the caller.
   *
   * `retryFailed` submits a child synchronously (to mirror the Python API, whose
   * `submit` is not a coroutine); the handle therefore lands one microtask
   * later. `result()` / `pollOnce()` wait on it here so a caller that resolves
   * the child straight away still sees the handle, and a genuine submit failure
   * surfaces as the caller's own error rather than a spurious "before submit". */
  private async awaitPendingSubmit(): Promise<void> {
    if (this.pendingSubmit !== null && this.handle === null) {
      await this.pendingSubmit;
    }
  }

  /** Await the batch, or the deadline firing.
   *
   * Returns the batch result if it completed in time, otherwise the result of
   * `onDeadline()`. Idempotent: a second call returns the same result without
   * re-waiting or re-reporting.
   *
   * Throws `BatchJobError` if called before `submit()`. */
  async result(): Promise<unknown> {
    if (this.resolved) return this.result_;
    await this.awaitPendingSubmit();
    if (this.handle === null) {
      throw new BatchJobError(
        'batchwatch: result() before submit() - call '
        + 'job.submit(() => client.batches.create(...)) first');
    }

    const completedInTime = await this.wait();
    if (completedInTime && this.succeededHook(this.handle)) {
      this.result_ = this.resultOfHook(this.handle);
      this.reportOutcome(false);
    } else {
      this.result_ = await this.fallback(!completedInTime);
    }
    this.resolved = true;
    return this.result_;
  }

  /* ------------------------------------------------------------- the poll loop
   *
   * #179 owns the wait. The contract result() leans on is unchanged from #178:
   *
   *   wait() -> true  if the batch reached a terminal status before the deadline
   *                   (result() then asks succeeded/expired what to do with it)
   *             false if the deadline arrived first
   *   side:  it must NOT cancel, report, or fall back. Deciding what a false
   *          means is result()'s job, so the waiting strategy stays independent
   *          of the deadline-guard policy. */

  private async wait(): Promise<boolean> {
    this.interval = await this.seedInterval();
    for (;;) {
      const state = await this.pollStateOnce();
      if (state !== PollState.RUNNING) return true;
      if (this.pastDeadline()) return false;
      await this.sleepFn(this.sleepFor());
      this.interval = this.advanceInterval(this.interval);
    }
  }

  /** Take one non-blocking step of the poll loop and report the state.
   *
   * The non-blocking variant (card #179): an async or worker context can drive
   * the wait itself instead of handing us the loop. Call it, read the returned
   * `PollState`, and — if it is `RUNNING` — sleep `nextInterval` (which we have
   * already advanced) before the next call. `result()` is still the way to get
   * the value once a step returns a terminal state; this only reports where the
   * batch is.
   *
   * Unlike `result()` this never sleeps and never falls back — it is a single
   * question. */
  async pollOnce(): Promise<PollState> {
    await this.awaitPendingSubmit();
    if (this.handle === null) {
      throw new BatchJobError(
        'batchwatch: pollOnce() before submit() - call '
        + 'job.submit(() => client.batches.create(...)) first');
    }
    if (this.interval === null) this.interval = await this.seedInterval();
    const state = await this.pollStateOnce();
    if (state === PollState.RUNNING) this.interval = this.advanceInterval(this.interval);
    return state;
  }

  /** Seconds to sleep before the next `pollOnce()`, jitter applied.
   *
   * Already includes the rate-limit floor and the jitter, so an async driver can
   * sleep exactly this and match the blocking loop's cadence. */
  get nextInterval(): number {
    if (this.interval === null) this.interval = this.clamp(this.p50UnknownBase());
    return this.sleepFor();
  }

  /** How many times we have asked the batch whether it is done.
   *
   * This is the number that gets someone rate-limited (card #179 DoD 2), so it
   * is exposed for a caller — and a test — to assert a bound on. */
  get pollCount(): number {
    return this.pollCount_;
  }

  /** True once the batch was seen to reach the 24h expiry.
   *
   * A distinct terminal state, never folded into a timeout (card #179 DoD 4). */
  get expired(): boolean {
    return this.expiredFlag;
  }

  /** True once the deadline guard has fired and the fallback was used. */
  get fellBack(): boolean {
    return this.fellBack_;
  }

  /** Ask the batch its state ONCE and classify it. Counts the poll. */
  private async pollStateOnce(): Promise<PollState> {
    this.pollCount_ += 1;
    if (!(await this.pollHook(this.handle))) return PollState.RUNNING;
    // Terminal. Which kind?
    if (this.expiredHook(this.handle)) {
      this.expiredFlag = true;
      return PollState.EXPIRED;
    }
    if (this.succeededHook(this.handle)) return PollState.DONE;
    return PollState.FAILED;
  }

  /* ---------------------------------------------------------- cadence + backoff */

  private p50UnknownBase(): number {
    return this.pollBase;
  }

  /** The first poll interval: p50-informed when we can, fixed otherwise.
   *
   * We spend a fraction of the model's measured p50 before the first poll — no
   * reason to poll a 40-minute-median model in the first few seconds. The read
   * fails open (`measuredP50` swallows everything and returns null), so an
   * unreachable or silent batchwatch drops us to the fixed base with no
   * interruption to polling. Clamped into [floor, ceiling] so a wild p50 cannot
   * push us past either guard. */
  private async seedInterval(): Promise<number> {
    let base = this.pollBase;
    if (this.useP50Cadence) {
      const p50 = await this.measuredP50();
      if (p50 !== null && p50 > 0) base = p50 * POLL_P50_FRACTION;
    }
    return this.clamp(base);
  }

  /** Exponential backoff, clamped to the ceiling. */
  private advanceInterval(interval: number): number {
    return this.clamp(interval * this.pollBackoff);
  }

  private clamp(interval: number): number {
    return Math.max(this.pollFloor, Math.min(this.pollCeiling, Number(interval)));
  }

  /** The model's measured p50 queue time in seconds, or null.
   *
   * Reuses the client's existing read of `/v1/wait` (`waitNow`) — no new route,
   * no new payload field. Fails open by construction: `waitNow` already swallows
   * every error and returns null when it cannot answer, and we defend once more
   * here so a malformed number can never take the poll loop down. A null means
   * "poll on the fixed schedule", never "stop polling". */
  private async measuredP50(): Promise<number | null> {
    try {
      const info = await this.bw.waitNow(this.model, { provider: this.provider, mode: 'batch' });
      if (!info) return null;
      for (const key of ['p50_s', 'observed_wait_s', 'planning_wait_s']) {
        const value = info[key];
        if (value != null) {
          const n = Number(value);
          return Number.isFinite(n) ? n : null;
        }
      }
      return null;
    } catch {
      return null;
    }
  }

  private pastDeadline(): boolean {
    if (this.deadlineS === null) return false;
    return this.clock() - (this.submittedAt ?? 0) >= this.deadlineS;
  }

  /** Sleep before the next poll: jittered interval, clamped to the deadline.
   *
   * Full jitter: the actual sleep is drawn uniformly from
   * `[max(floor, (1-jitter)*interval), interval]`. `interval` is already floored
   * (it comes from clamp()), and we floor the window bottom too, so jitter can
   * spread a fleet that all submitted at once without any client ever dipping
   * under the rate-limit floor — the reason a floor alone is not enough, and the
   * floor is still the ONE guard the whole window respects. Then we clamp to the
   * deadline so a coarse interval never overshoots the guard. */
  private sleepFor(): number {
    const interval = this.interval ?? this.clamp(this.pollBase);
    const low = Math.max(this.pollFloor, interval * (1.0 - this.pollJitter));
    const delay = low + (interval - low) * this.rand();
    if (this.deadlineS === null) return delay;
    const remaining = this.deadlineS - (this.clock() - (this.submittedAt ?? 0));
    return Math.max(0.0, Math.min(delay, remaining));
  }

  /* ------------------------------------------------------------- fallback */

  /** Cancel the batch, run the sync fallback, report the outcome.
   *
   * Reached when the batch missed its deadline OR finished in a non-success
   * terminal state (failed / expired). Either way the caller still needs an
   * answer, so we run `onDeadline` and return its result. */
  private async fallback(timedOut: boolean): Promise<unknown> {
    this.fellBack_ = true;
    // Best-effort cancel first, so we are not paying for a batch nobody will
    // read. A cancel failure is swallowed - the fallback matters more.
    try {
      await this.cancelHook(this.handle);
    } catch {
      /* swallow: continue to the fallback */
    }

    if (this.onDeadline === null) {
      throw new BatchJobError(
        'batchwatch: the batch ' + whyFallback(timedOut, this.expiredFlag)
        + ' but no onDeadline fallback was given - pass '
        + 'onDeadline: () => client.chat.completions.create(...) to bw.batch(...)');
    }

    // Report BEFORE running the fallback: the outcome is already known (the
    // batch would have missed), and the report goes out on a background path, so
    // it costs the caller's own call nothing. Reporting after would tie our
    // measurement to how long the caller's fallback takes.
    this.reportOutcome(true);
    return this.onDeadline();
  }

  /** Record the prediction outcome down the existing #101 accuracy path.
   *
   * A deadline fallback IS the server's `run_sync` case: "batching would have
   * missed, so running synchronously was the right call". #101 already carries
   * exactly that signal — `acted_verdict=false` plus the `deadline_s` — attached
   * to a completion measurement, which the server judges against its own measured
   * duration and rolls into `/v1/accuracy`. We reuse it verbatim rather than fork
   * a second reporter.
   *
   * A batch that completed in time is the `run_batch` hit (`acted_verdict=true`):
   * our guard did not need to fire, and the batch held the deadline. Reporting
   * both sides is what makes the accuracy number honest — hiding the hits would
   * inflate the miss rate.
   *
   * Failing to report must never affect the caller's job, so this rides the same
   * background / fail-open contract as `track()`. */
  private reportOutcome(fellBack: boolean): void {
    try {
      this.bw._recordJobOutcome(
        this.model, this.provider, !fellBack, this.deadlineS);
    } catch {
      /* fail open: a lost telemetry call never affects the caller's job */
    }
  }

  /* ------------------------------------------------- partial completion (#180) */

  /** Split the batch into landed / failed / expired, mapped by custom_id.
   *
   * A real batch is not binary: a job of 20,000 requests can come back with some
   * landed, some failed per-request, and some never returned before the 24h
   * expiry. This is where silent data loss lives — a naive "the job completed"
   * reads all three as success. `BatchResult` separates them, with counts and the
   * per-request ids, so the caller can act.
   *
   * `results` is the per-request outcomes the caller downloaded from THEIR
   * provider (we never fetch content). Each item is a mapping carrying a
   * `custom_id` and either a success or an error — the shape the OpenAI /
   * Anthropic batch output lines already have. `customIds` is the full set the
   * caller SUBMITTED; any id in it that has no result line is *expired*
   * (outstanding at the 24h cutoff). Mapping is by `custom_id`, never by index:
   * provider result ordering is not guaranteed, and a zip-by-index is wrong in a
   * way that shows up as mislabelled data, not as an error.
   *
   * Pass neither and we read the whole-batch terminal status off the handle
   * instead — a whole-batch expiry becomes an all-expired result, a whole-batch
   * failure an all-failed one. That is the coarse view for a provider that
   * reports no per-request lines; the per-request split is strictly better where
   * the lines exist. */
  split(results?: ResultLine[] | null, customIds?: string[] | null): BatchResult {
    return BatchResult.fromResults(this, results ?? null, customIds ?? null);
  }

  /** Resubmit ONLY the failed subset, once, with an idempotency key.
   *
   * `resubmit` is a callable the caller hands us — `resubmit(failedIds)` — that
   * recreates a batch over just those ids. Same epic rule: we take the callable,
   * never the payload. We call it with the list of failed `custom_id`s and
   * remember the handle it returns as a fresh child job.
   *
   * Idempotent by construction: calling it twice submits ONE retry. Duplicating
   * a 20,000-request job is an expensive failure, so the key is the sorted set of
   * failed ids — a pure function of WHAT is being retried, not of when. A second
   * call with the same failure set returns the same child without resubmitting; a
   * genuinely different failure set (a later split with fewer failures) is a
   * different retry and does submit.
   *
   * Returns the child `BatchJob`, or null when there is nothing to retry (an
   * empty failure set is a no-op, not an empty batch). */
  retryFailed(resubmit: (failedIds: string[]) => Handle | Promise<Handle>,
              result?: BatchResult): BatchJob | null {
    const res = result ?? this.split();
    const failedIds = [...res.failedIds].sort();
    if (!failedIds.length) return null;
    const key = failedIds.join(' ');
    if (this.retries === null) this.retries = new Map();
    const existing = this.retries.get(key);
    if (existing) return existing;
    const child = this.bw.batch(this.model, {
      deadline: null, onDeadline: this.onDeadline, provider: this.provider,
    });
    // Submit synchronously (mirroring Python's sync retry_failed). The handle
    // lands a microtask later; the child remembers the pending submit so its own
    // result()/pollOnce() awaits it. A rejection is swallowed here — an unawaited
    // promise must not become an unhandled rejection — and re-surfaces to a
    // caller who awaits child.result().
    const pending = child.submit(() => resubmit([...failedIds]));
    child.pendingSubmit = pending;
    pending.catch(() => { /* surfaced via child.result() if awaited */ });
    this.retries.set(key, child);
    return child;
  }

  /* internal accessors used by BatchResult.fromHandle */
  handleSucceeded(handle: Handle): boolean {
    return this.succeededHook(handle);
  }
}

/* Markers for the coarse whole-batch split and an unmappable result line. Kept
 * as sentinels rather than magic strings so they cannot collide with a real
 * caller custom_id. */
const WHOLE = '__batchwatch_whole_batch__';
const UNMAPPED = '__batchwatch_unmapped__';

/** The split of a batch into landed / failed / expired (#180).
 *
 * A real batch is three sets, not one: requests that landed, requests that
 * failed per-request, and requests still outstanding when the 24h expiry hit.
 * Reporting only "completed" loses the last two, which is exactly where silent
 * data loss lives. This object carries the three sets, their counts, and the
 * per-request ids, and — because provider ordering is not guaranteed — is built
 * by mapping on `custom_id`, never by index.
 *
 * The measurement rule for a partial job (card #180 DoD 4) is documented where
 * the ingest contract lives, in the server's `/v1/calls/complete` → "Partial
 * completion": an expiry is reported with `status="expired"` (NOT completed,
 * which would pollute p90 — only `completed` rows count in percentiles; NOT
 * failed, which would lose the "queue was slow" signal), a per-request-failed
 * job as `completed` with the landed count, and a clean job as `completed`. The
 * client does not invent a fourth reading — `expired` is already a first-class
 * `status` value the ingest routes accept. */
export class BatchResult {
  readonly job: BatchJob;
  readonly landedIds: string[];
  readonly failedIds: string[];
  readonly expiredIds: string[];
  /* The caller's own result objects, keyed by custom_id, for the landed ones —
   * so map-back is a dict lookup, never a positional zip. */
  private resultsById: Map<string, ResultLine>;

  constructor(job: BatchJob, landedIds: string[], failedIds: string[],
              expiredIds: string[], resultsById?: Map<string, ResultLine>) {
    this.job = job;
    this.landedIds = [...landedIds];
    this.failedIds = [...failedIds];
    this.expiredIds = [...expiredIds];
    this.resultsById = new Map(resultsById ?? []);
  }

  /* ---- counts, so a caller can branch without .length on three lists ---- */

  get landed(): number {
    return this.landedIds.length;
  }

  get failed(): number {
    return this.failedIds.length;
  }

  get expired(): number {
    return this.expiredIds.length;
  }

  get total(): number {
    return this.landed + this.failed + this.expired;
  }

  /** True only when every submitted request landed.
   *
   * No silent success: a job with anything failed or outstanding at expiry is
   * NOT complete (card #180 DoD 5). This is the property a caller checks before
   * treating the batch as done. */
  get complete(): boolean {
    return this.total > 0 && this.failed === 0 && this.expired === 0;
  }

  /** The caller's own landed result for one `custom_id`, or undefined.
   *
   * The map-back the naive zip gets wrong: a lookup by id, so out-of-order
   * provider results still reach the right caller object. */
  resultFor(customId: string): ResultLine | undefined {
    return this.resultsById.get(customId);
  }

  /** Build the split from per-request outcomes, or from the handle status.
   *
   * See `BatchJob.split` for the argument contract. The per-request path
   * classifies each result line by whether it carries an error, treats any
   * submitted id with no line as expired, and keys the landed results by
   * `custom_id`. The handle-status fallback reads the whole-batch terminal state
   * for a provider that reports no lines. */
  static fromResults(job: BatchJob, results: ResultLine[] | null,
                     customIds: string[] | null): BatchResult {
    if (results === null && customIds === null) return BatchResult.fromHandle(job);

    const lines = results ?? [];
    const seen = new Map<string, ResultLine>();
    const landed: string[] = [];
    const failed: string[] = [];
    for (const item of lines) {
      const cid = customIdOf(item);
      if (cid === null) {
        // A line we cannot map is not silently dropped into "landed" — that
        // would be the zip-by-index mistake in another guise. It counts as
        // failed so the caller sees the reconciliation gap.
        failed.push(UNMAPPED);
        continue;
      }
      seen.set(cid, item);
      if (isError(item)) failed.push(cid);
      else landed.push(cid);
    }

    // Anything submitted but never returned is outstanding at expiry.
    const submitted = customIds ?? [...seen.keys()];
    const expired = submitted.filter((cid) => !seen.has(cid));

    const resultsById = new Map<string, ResultLine>();
    for (const cid of landed) {
      if (cid !== UNMAPPED) resultsById.set(cid, seen.get(cid)!);
    }
    return new BatchResult(job, landed.filter((c) => c !== UNMAPPED), failed,
      expired, resultsById);
  }

  /** Coarse split from the whole-batch terminal status.
   *
   * For a provider that gives us no per-request lines: an expired handle is
   * all-expired, a non-success terminal handle all-failed, a success all-landed.
   * There are no ids to list at this granularity, so the sets carry a single
   * whole-batch marker each and the counts read 1/0/0-style. */
  private static fromHandle(job: BatchJob): BatchResult {
    const handle = job.handle;
    if (defaultExpired(handle) || job.expired) {
      return new BatchResult(job, [], [], [WHOLE]);
    }
    if (job.handleSucceeded(handle)) return new BatchResult(job, [WHOLE], [], []);
    return new BatchResult(job, [], [WHOLE], []);
  }
}

/** The `custom_id` of a provider result line, or null. Duck-typed.
 *
 * Reads `item["custom_id"]` — the field OpenAI and Anthropic both round-trip on
 * a batch line. Nothing else is read; we never touch the request or response
 * body. */
function customIdOf(item: ResultLine): string | null {
  const cid = item['custom_id'];
  return cid == null ? null : String(cid);
}

/** Did this per-request line fail? Duck-typed against the provider shape.
 *
 * A batch output line carries an `error` (non-null) on failure, or a `response`
 * with a non-2xx `status_code`. We read only those envelope fields — never the
 * body — to decide failed vs landed. */
function isError(item: ResultLine): boolean {
  if (item['error']) return true;
  const response = item['response'];
  if (response && typeof response === 'object') {
    const code = (response as { status_code?: unknown }).status_code;
    if (code != null) {
      const n = Number(code);
      if (!Number.isFinite(n)) return false;
      return !(n >= 200 && n < 300);
    }
  }
  return false;
}

function whyFallback(timedOut: boolean, expired: boolean): string {
  if (timedOut) return 'missed its deadline';
  if (expired) return 'expired (24h)';
  return 'did not succeed';
}
