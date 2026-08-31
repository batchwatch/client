/**
 * batchwatch client for TypeScript / JavaScript.
 *
 * Two rules shape this file.
 *
 * **It never fails upwards.** If batchwatch is down, slow or broken, the
 * caller's batch job must not notice. Submissions are fire-and-forget with
 * a short timeout, and every error is swallowed and handed to an optional
 * debug callback. The only exception that ever leaves this module is the
 * caller's own.
 *
 * **It never sends content.** Prompts, responses, system prompts, tool
 * calls, file names - none of it. The payload is built from a fixed
 * allowlist of fields. There is no field to put text in, by construction.
 *
 * ```ts
 * import { Batchwatch } from 'batchwatch';
 *
 * const bw = new Batchwatch({ token: 'bw_...' });
 *
 * if (await bw.shouldBatch('gpt-5.6-sol', { maxWait: '15m' })) {
 *   const job = await openai.batches.create(...);
 * }
 *
 * const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
 * const result = await waitFor(job);
 * t.done({ outputTokens: result.usage.completion_tokens });
 * ```
 *
 * Node 20+ and Deno. Standard library only - no dependencies.
 * Verified on Node 24; Deno support is written for but not yet exercised.
 */
import { createHash } from 'node:crypto';

import { BatchJob } from './job.ts';
import type { BatchJobOptions } from './job.ts';
import { MAX_BATCH, Spool } from './spool.ts';

export const VERSION = '0.2.2';

/* Field names that are allowed to leave the machine. Nothing else exists in
 * the body. The test/no-content.test.ts test pins the list down.
 *
 * The last four (acted_verdict, deadline_s, quoted_p50_s, quoted_p90_s) are
 * the outcome measurement (#101): the advice we gave ourselves, attached to
 * the later completion so the SERVER can compare its own measured duration
 * with what we promised. Everything is numbers and a decision we made
 * ourselves - no new PII. */
export const ALLOWED_FIELDS: ReadonlySet<string> = new Set([
  'provider', 'model', 'mode', 'endpoint', 'requests',
  'input_tokens', 'output_tokens', 'started_at', 'ended_at',
  'status', 'ttfb_ms', 'source',
  'acted_verdict', 'deadline_s', 'quoted_p50_s', 'quoted_p90_s',
]);

/** The advice we gave for a model, stored for the later completion (#101). */
export interface Advice {
  acted_verdict: boolean;
  /** The max_wait the caller asked for, in seconds. null if we could not parse it. */
  deadline_s: number | null;
  quoted_p50_s: number | null;
  quoted_p90_s: number | null;
}

/** Translate a maxWait to seconds, or null if we cannot parse it.
 *
 * The caller typically writes '15m', '1h', '30s' or '2d' - the same
 * language /v1/should-i-batch itself accepts. A bare number is read as
 * seconds. If we cannot parse it, we send null rather than a guess
 * (rule #30). */
export function seconds(maxWait?: string | number | null): number | null {
  if (maxWait == null) return null;
  if (typeof maxWait === 'number') return Number.isFinite(maxWait) ? maxWait : null;
  const s = maxWait.trim().toLowerCase();
  if (!s) return null;
  const factor: Record<string, number> = { s: 1, m: 60, h: 3600, d: 86400 };
  const unit = s.slice(-1);
  const mult = factor[unit];
  const [num, scale] = mult !== undefined ? [s.slice(0, -1), mult] : [s, 1];
  const n = Number(num);
  return Number.isFinite(n) && num.trim() !== '' ? n * scale : null;
}

/** The fields from a stored advice that may be attached to a completion (#101).
 *
 * Only non-null values come along: if a percentile or a deadline is
 * missing, the field is OMITTED entirely - we do not invent a zero
 * (rule #30). With no advice at all the result is an empty Body, so
 * nothing is attached. */
export function outcomeFields(advice?: Advice | null): Body {
  if (!advice) return {};
  const out: Body = {};
  if (advice.acted_verdict != null) out['acted_verdict'] = advice.acted_verdict;
  if (advice.deadline_s != null) out['deadline_s'] = advice.deadline_s;
  if (advice.quoted_p50_s != null) out['quoted_p50_s'] = advice.quoted_p50_s;
  if (advice.quoted_p90_s != null) out['quoted_p90_s'] = advice.quoted_p90_s;
  return out;
}

export type Body = Record<string, unknown>;
export type Reply = Record<string, unknown>;

export interface BatchwatchOptions {
  /** API key. Falls back to `$BATCHWATCH_TOKEN`. Optional for measuring,
   *  required for replaying a spool. */
  token?: string | null;
  /** Defaults to `$BATCHWATCH_URL` or https://batchwatch.dev */
  baseUrl?: string;
  /** Milliseconds per HTTP call. Defaults to `$BATCHWATCH_TIMEOUT` seconds
   *  or 2000 ms. */
  timeoutMs?: number;
  /** `false` turns every network call into a no-op. */
  enabled?: boolean;
  /** Spool file path, or `null` to disable. Defaults to
   *  `$BATCHWATCH_SPOOL` or a file in the temp directory. */
  spool?: string | null;
  /** Called on every swallowed error. Wire it to your logger at debug
   *  level; nothing is printed otherwise. */
  onError?: (e: unknown) => void;
}

export interface TrackOptions {
  provider?: string;
  mode?: 'batch' | 'sync';
  requests?: number;
  inputTokens?: number | null;
  endpoint?: string | null;
}

export interface DoneOptions {
  /** Leave it out when you do not know it. It is sent as null, never 0. */
  outputTokens?: number | null;
  status?: 'completed' | 'failed' | 'expired' | 'cancelled' | 'abandoned';
  ttfbMs?: number;
}

export interface AdviceOptions {
  maxWait?: string;
  provider?: string;
  inputTokens?: number;
  /** Almost always unknown before the model answers - leave it out. */
  outputTokens?: number;
  /** A ceiling you control. The saving then comes back labelled as a ceiling. */
  maxTokens?: number;
  risk?: string;
}

export interface SubscribeOptions {
  /** `'webhook'` or `'slack'`. */
  channel: 'webhook' | 'slack';
  /** An https URL. */
  target: string;
  /** Webhook only. Leave it out and the server generates one and returns the
   *  plaintext once - read it off the result to configure your receiver. */
  secret?: string;
  /** Comma-separated string, or omit for all. */
  providers?: string;
  /** Comma-separated string, or omit for all. */
  models?: string;
  minSeverity?: 'degraded' | 'severe';
}

/** Thrown when an action REQUIRES a key and none is set.
 *
 * The measurement path fails open - with no key it degrades silently,
 * because a missing telemetry call must never stand in the way of the
 * user's job. But a subscription is an EXPLICIT action against an
 * authorized route: here a silent no-op would be a lie - the user thinks
 * they subscribed, and did not. So we say it out loud instead. */
export class BatchwatchAuthError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'BatchwatchAuthError';
  }
}

function env(name: string): string | undefined {
  /* Node and Deno read the environment each their own way, and neither
   * exists in a browser. All three must be able to import the file without
   * burning. */
  const g = globalThis as unknown as {
    process?: { env?: Record<string, string | undefined> };
    Deno?: { env?: { get(n: string): string | undefined } };
  };
  try {
    if (g.process?.env) return g.process.env[name];
    if (g.Deno?.env) return g.Deno.env.get(name);
  } catch {
    /* Deno without --allow-env. Then the answer is simply "not set". */
  }
  return undefined;
}

function defaultSpool(): string | null {
  const v = env('BATCHWATCH_SPOOL');
  if (v !== undefined) return v || null;      // empty string turns the spool off
  const tmp = env('TMPDIR') || env('TEMP') || env('TMP') || '/tmp';
  return tmp.replace(/[\\/]$/, '') + '/batchwatch-spool.jsonl';
}

/** Drop everything that is not on the allowlist.
 *
 * The last stop before the network. Even though no public method accepts
 * free text, THIS function is meant to be the place you point at when
 * someone asks how we know a prompt cannot escape.
 */
export function clean(body: Body): Body {
  const out: Body = {};
  for (const [k, v] of Object.entries(body)) {
    if (ALLOWED_FIELDS.has(k)) out[k] = v;
  }
  return out;
}

/* Symbol.dispose only arrived in Node 20.5. A computed key on an undefined
 * symbol throws at the class definition - that is, at import - and then the
 * whole library topples on an older runtime. Fallen back to here. */
const DISPOSE: symbol = (Symbol as { dispose?: symbol }).dispose
  ?? Symbol.for('batchwatch.dispose');

function iso(d: Date): string {
  return d.toISOString().replace(/\.\d{3}Z$/, 'Z');
}

/* ------------------------------------------------------- idempotency (#30)
 *
 * The die-and-reflush problem: the process dies with a completed measurement
 * on disk, restarts and replays it. If the first attempt already reached the
 * server, the replay must NOT count the same job twice - a duplicate row drags
 * the percentiles (the whole product) toward the slow tail, because the slow
 * calls are exactly the ones that time out and get resent.
 *
 * The fix is an Idempotency-Key the server dedups on. The rule that makes it
 * work: the key is DERIVED FROM THE RECORD, deterministically, so the replay
 * reconstructs byte-for-byte the same key as the first attempt. A fresh key at
 * send time (a UUID per call) would give the replay a DIFFERENT key, the server
 * would see two different keys, and nothing would dedup. The key is a pure
 * function of the measurement content - the record IS its own persisted key
 * material, carried on the spooled line without a schema change.
 *
 * The scheme mirrors backfill.py's send(): a readable, namespaced string built
 * from the identifying fields, printable ASCII with no control chars, so the
 * server's key contract (non-empty, <=255 chars, no control chars) holds.
 */

/** A short, stable content hash of a record.
 *
 * Hex SHA-256 (first 16 bytes) of the record's canonical JSON, serialised in
 * the same insertion order the client sends on the wire - so the same record
 * hashes to the same value every time, on every run, and a replay reconstructs
 * it exactly. Printable ASCII, no control chars, well within the server's
 * 255-char key limit. `node:crypto` is a standard-library module, so this adds
 * no dependency. */
function contentHash(body: Body): string {
  return createHash('sha256').update(JSON.stringify(body)).digest('hex').slice(0, 32);
}

/** Per-record key for `POST /v1/calls` (the start call).
 *
 * Keeps the readable provider/model prefix for logs, then a content hash of the
 * full (cleaned) start body. started_at is second-resolution, so two DISTINCT
 * measurements of the same provider+model within one second would otherwise
 * share a key - and the server refuses a reused key that carries a different
 * body (409 body_differs), silently dropping the second measurement. Hashing
 * the whole body keeps distinct measurements apart; an identical body (a retry
 * or a die-and-reflush replay) still hashes the same and dedups, so #30 holds.
 * This key is only ever computed live at the start POST, never reconstructed
 * from a spool line, so it does not affect idemComplete's cross-client
 * spool-replay key format. */
export function idemStart(body: Body): string {
  return `bw-start-${body['provider']}-${body['model']}-${contentHash(body)}`;
}

/** Per-request key for `POST /v1/calls/complete`.
 *
 * Derived from the chunk being sent, exactly like backfill.py: a single record
 * is a chunk of one. A reflush of the SAME records re-chunks them identically
 * (the spool preserves order), so the same request carries the same key. */
export function idemComplete(group: Body[]): string | undefined {
  if (!group.length) return undefined;
  const first = group[0]!;
  const last = group[group.length - 1]!;
  return `bw-complete-${first['provider']}-${first['started_at']}`
    + `-${group.length}-${last['ended_at']}`;
}

export class Batchwatch {
  readonly token: string | null;
  readonly base: string;
  readonly timeoutMs: number;
  readonly enabled: boolean;
  readonly spool: Spool | null;
  readonly onError: (e: unknown) => void;

  private inFlight = new Set<Promise<unknown>>();
  private spoolLast = 0;
  private spoolRunning = false;
  /* Last advice per model (#101). When shouldBatch answers, we store here
   * what we recommended + the quoted percentiles, so the NEXT completion
   * for the same model can attach them. The correlation is a documented
   * approximation: latest-advice-per-model, not per-job. */
  private adviceByModel = new Map<string, Advice>();

  constructor(opts: BatchwatchOptions = {}) {
    this.token = opts.token ?? env('BATCHWATCH_TOKEN') ?? null;
    this.base = (opts.baseUrl ?? env('BATCHWATCH_URL') ?? 'https://batchwatch.dev')
      .replace(/\/+$/, '');
    this.timeoutMs = opts.timeoutMs
      ?? (env('BATCHWATCH_TIMEOUT') ? Number(env('BATCHWATCH_TIMEOUT')) * 1000 : 2000);
    this.enabled = opts.enabled ?? true;
    this.onError = opts.onError ?? (() => {});
    const path = opts.spool !== undefined ? opts.spool : defaultSpool();
    /* Without a key /v1/calls/complete cannot accept, so a spool file could
     * never be sent. So we refrain from writing one. */
    this.spool = path && this.token ? new Spool(path) : null;
    if (this.spool) this.spool.onError = this.onError;
  }

  /* -------------------------------------------------------------- core */

  /** @internal One HTTP call. Rejects on failure - only public methods swallow.
   *
   * `idem` is an optional `Idempotency-Key`. On the write routes (`/v1/calls`
   * and `/v1/calls/complete`) it lets the server dedup a resend: the same body
   * plus the same key writes the measurement once, however many times a
   * die-and-reflush sends it (#30). The key is derived from the record, so the
   * replay carries byte-for-byte the same key as the first attempt. */
  async _call(path: string, method = 'GET', body?: Body | Body[],
              timeoutMs?: number, idem?: string): Promise<Reply | null> {
    const headers: Record<string, string> = {
      'user-agent': 'batchwatch-typescript/' + VERSION,
    };
    if (body !== undefined) headers['content-type'] = 'application/json';
    if (this.token) headers['authorization'] = 'Bearer ' + this.token;
    if (idem) headers['idempotency-key'] = idem;

    const r = await fetch(this.base + path, {
      method,
      headers,
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(timeoutMs ?? this.timeoutMs),
    });
    if (!r.ok) throw new Error('batchwatch ' + r.status + ' ' + r.statusText);
    const raw = await r.text();
    return raw.trim() ? (JSON.parse(raw) as Reply) : null;
  }

  /** @internal Fire and forget. Errors never reach the caller. */
  _background(fn: () => Promise<void>): void {
    if (!this.enabled) return;
    const p = fn().catch((e: unknown) => this.onError(e));
    this.inFlight.add(p);
    void p.finally(() => this.inFlight.delete(p));
  }

  /** Wait for outstanding submissions. Call before the process exits. */
  async flush(): Promise<void> {
    while (this.inFlight.size) {
      await Promise.allSettled([...this.inFlight]);
    }
  }

  /* --------------------------------------------------------- decision */

  /** What the queue is doing right now, or null if we cannot say. */
  async waitNow(model: string, opts: { provider?: string; mode?: string } = {}):
      Promise<Reply | null> {
    const q = new URLSearchParams({
      provider: opts.provider ?? 'openai', model, mode: opts.mode ?? 'batch',
    });
    try {
      const r = await this._call('/v1/wait?' + q.toString());
      if (!r) return null;
      return r['verdict'] === 'insufficient_data' ? null : r;
    } catch (e) {
      this.onError(e);
      return null;
    }
  }

  /**
   * The whole verdict. Returns null if we cannot answer.
   *
   * `outputTokens` is usually UNKNOWN at this point - the model decides
   * them. It is left out unless you pass it. Sending zero would make the
   * server compute the saving on zero output, and output costs five to six
   * times as much as input: the answer would be systematically too low,
   * with nobody able to see it. If you know a ceiling, send `maxTokens`.
   */
  async advice(model: string, opts: AdviceOptions = {}): Promise<Reply | null> {
    const q = new URLSearchParams({
      provider: opts.provider ?? 'openai', model, risk: opts.risk ?? 'p90',
    });
    if (opts.inputTokens != null) q.set('input_tokens', String(opts.inputTokens));
    if (opts.outputTokens != null) q.set('output_tokens', String(opts.outputTokens));
    if (opts.maxTokens != null) q.set('max_tokens', String(opts.maxTokens));
    if (opts.maxWait != null) q.set('max_wait', opts.maxWait);
    try {
      return await this._call('/v1/should-i-batch?' + q.toString());
    } catch (e) {
      this.onError(e);
      return null;
    }
  }

  /**
   * true/false. On any doubt you get `fallback` back.
   *
   * We never guess on the caller's behalf. The default is false - "run it
   * synchronously" - which is the safe way to be wrong: a synchronous call
   * merely costs more, while an unexpected eight-hour queue can take down
   * a product.
   */
  async shouldBatch(model: string,
                    opts: AdviceOptions & { fallback?: boolean } = {}):
      Promise<boolean> {
    const fallback = opts.fallback ?? false;
    const r = await this.advice(model, opts);
    if (!r) return fallback;
    const v = r['verdict'];
    let decision: boolean;
    if (v === 'run_batch') decision = true;
    else if (v === 'run_sync' || v === 'batch_at') decision = false;
    else decision = fallback;
    this.rememberAdvice(model, decision, opts.maxWait, r);
    return decision;
  }

  /** @internal Store the advice we just gave for THIS model (#101).
   *
   * Only numbers and our own decision end up here - no user data. The quoted
   * percentiles are taken from the server's reply; if one of them is missing
   * we store null and simply do not attach it (rule #30: no invented 0). */
  rememberAdvice(model: string, actedVerdict: boolean,
                 maxWait: string | undefined, reply: Reply): void {
    const num = (x: unknown): number | null =>
      typeof x === 'number' && Number.isFinite(x) ? x : null;
    this.adviceByModel.set(model, {
      acted_verdict: actedVerdict,
      deadline_s: seconds(maxWait),
      quoted_p50_s: num(reply['p50_s']),
      quoted_p90_s: num(reply['p90_s']),
    });
  }

  /** @internal The latest advice for a model, or undefined. The approximation
   * is latest-advice-per-model: the newest shouldBatch attaches to the next
   * completion of the same model. */
  getAdvice(model: string): Advice | undefined {
    return this.adviceByModel.get(model);
  }

  /* -------------------------------------------------------- subscription */

  /**
   * Subscribe to outage alerts for THIS key. Resolves with the created row.
   *
   * `channel` is `'webhook'` or `'slack'`, `target` an https URL. `secret`
   * is webhook only: leave it out and the server generates one and returns
   * the plaintext ONCE in `secret` - read it off the result and configure
   * your receiver, it never comes back. `providers`/`models` are
   * comma-separated strings (omit = all), `minSeverity` is `'degraded'` or
   * `'severe'` (sent as `min_severity`).
   *
   * Unlike the measurement path this does NOT fail open: subscribing is an
   * explicit action against an authed route, so with no key it rejects with
   * `BatchwatchAuthError` rather than silently pretending.
   */
  async subscribe(opts: SubscribeOptions): Promise<Reply | null> {
    this.requireKey('subscribe');
    const body: Body = { channel: opts.channel, target: opts.target };
    if (opts.secret != null) body['secret'] = opts.secret;
    if (opts.providers != null) body['providers'] = opts.providers;
    if (opts.models != null) body['models'] = opts.models;
    if (opts.minSeverity != null) body['min_severity'] = opts.minSeverity;
    return this._call('/v1/subscriptions', 'POST', body);
  }

  /** THIS key's active subscriptions, as an array. Never the secret. */
  async subscriptions(): Promise<Reply[]> {
    this.requireKey('subscriptions');
    const r = await this._call('/v1/subscriptions');
    return (r?.['subscriptions'] as Reply[]) ?? [];
  }

  /** Revoke one of THIS key's own subscriptions by numeric id. */
  async unsubscribe(id: number): Promise<Reply | null> {
    this.requireKey('unsubscribe');
    return this._call('/v1/subscriptions/' + id, 'DELETE');
  }

  /* --------------------------------------------------------- read own */

  /**
   * The caller's OWN contributed measurements, newest page first. Returns
   * the server's row verbatim - `{ label, count, next, calls, note }`, with
   * `next` a ready-made relative URL for the following page (or `null` on
   * the last one) and each entry in `calls` a full measurement row.
   *
   * There is no per-id route: this is the readback for `track()` - the way
   * to see what the client actually sent. `after` takes unix seconds and
   * returns only rows whose `started_server` is strictly greater; `limit` is
   * clamped server-side to 1-1000 (default 500). Both are omitted from the
   * query string unless you pass them.
   *
   * Like the subscription routes this does NOT fail open: reading your own
   * calls is an authed action, so with no key it rejects with
   * `BatchwatchAuthError` rather than silently returning nothing.
   */
  async myCalls(opts: { after?: number; limit?: number } = {}): Promise<Reply | null> {
    this.requireKey('myCalls');
    const q = new URLSearchParams();
    if (opts.after != null) q.set('after', String(opts.after));
    if (opts.limit != null) q.set('limit', String(opts.limit));
    const qs = q.toString();
    return this._call('/v1/calls/mine' + (qs ? '?' + qs : ''));
  }

  /**
   * THIS key's tier, contribution status and quota, as the server's row
   * verbatim - `{ label, tier, contributing, recent_measurements, required,
   * window_days, delayed_by_s, live, quota }`, where `quota` is
   * `{ calls_used, calls_limit, calls_left, window }`.
   *
   * Does NOT fail open: with no key it rejects with `BatchwatchAuthError`.
   */
  async keyStatus(): Promise<Reply | null> {
    this.requireKey('keyStatus');
    return this._call('/v1/keys/current');
  }

  /** Reject clearly when there is no key. The subscription routes are
   *  per-key - with none there is no key to bind the subscription to. */
  private requireKey(action: string): void {
    if (!this.token) {
      throw new BatchwatchAuthError(
        'batchwatch: ' + action + ' requires a key - set token or '
        + '$BATCHWATCH_TOKEN');
    }
  }

  /* --------------------------------------------------------- measurement */

  /**
   * Measure one call. Returns immediately - the submission is in flight in
   * the background. Close it with `done()`.
   */
  track(model: string, opts: TrackOptions = {}): Tracking {
    return new Tracking(this, model, opts);
  }

  /**
   * Measure whatever `fn` does. The measurement is closed for you, as
   * `failed` if `fn` throws - and the error is re-thrown untouched.
   *
   * ```ts
   * const out = await bw.measure('gpt-5.6-sol', { inputTokens: 9720 },
   *   async (t) => {
   *     const r = await runBatchJob();
   *     t.done({ outputTokens: r.usage.completion_tokens });
   *     return r;
   *   });
   * ```
   */
  async measure<T>(model: string, opts: TrackOptions,
                   fn: (t: Tracking) => Promise<T>): Promise<T> {
    const t = this.track(model, opts);
    try {
      const r = await fn(t);
      t.done();
      return r;
    } catch (e) {
      t.done({ status: 'failed' });
      throw e;
    }
  }

  /* --------------------------------------------------------------- job (#178) */

  /**
   * A high-level batch job: deadline guard (#178) + poll loop (#179) + partial
   * completion (#180).
   *
   * The epic's promise: *we take the callable, never the payload*. You give us
   * the two callables — the batch-create and the synchronous fallback — and we
   * run them, watch the deadline, poll the batch, and hand back a result. We
   * never see or construct the provider payload, exactly as with `track()`.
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
   * If the batch finishes before `deadline` you get its result. If the deadline
   * arrives first we cancel the batch (best-effort), run `onDeadline` and return
   * that instead — so the caller's job always gets an answer, on time. Every
   * fallback is reported down the existing #101 accuracy path
   * (`acted_verdict=false` on a completion) so the server can score the
   * prediction; nothing new is sent.
   *
   * `result()` owns the poll loop (#179): exponential backoff with jitter, a
   * rate-limit floor so it cannot hammer the provider, and a first cadence
   * informed by the model's measured p50 (read fail-open — an unreachable
   * batchwatch just polls on the fixed schedule). For an async / worker context,
   * `job.pollOnce()` drives the same state machine one step at a time. And
   * `job.split(results, customIds)` separates a partial batch into landed /
   * failed / expired mapped by `custom_id`, with `job.retryFailed(resubmit)`
   * resubmitting only the failed subset, idempotently (#180).
   *
   * Duck-typed by default against the OpenAI/Anthropic batch shape; pass
   * `poll` / `cancel` / `resultOf` / `succeeded` / `expired` callables for a
   * provider whose handle looks different.
   */
  batch(model: string, opts: BatchJobOptions = {}): BatchJob {
    return new BatchJob(this, model, opts);
  }

  /** @internal Report a deadline-guard outcome down the existing #101 path.
   *
   * The deadline guard is a shouldBatch-style prediction carried out: when it
   * falls back, the outcome is the server's `run_sync` case ("batching would
   * have missed"). #101 already carries exactly that — a completion measurement
   * bearing `acted_verdict` and `deadline_s`, which the server judges against
   * its own measured duration and rolls into `/v1/accuracy`. So we seed the same
   * per-model advice slot `shouldBatch` writes and emit a completion through the
   * SAME `track()` path — no second reporter, no new route.
   *
   * A completion in time carries `acted_verdict=true` (the batch held the
   * deadline); a fallback carries `false`. Both sides are reported, which is
   * what keeps the accuracy number honest. Percentiles are omitted, not invented
   * as zero (rule #30): the guard did not quote a p90. */
  _recordJobOutcome(model: string, provider: string, actedVerdict: boolean,
                    deadlineS: number | null): void {
    this.adviceByModel.set(model, {
      acted_verdict: actedVerdict,
      deadline_s: deadlineS,
      quoted_p50_s: null,
      quoted_p90_s: null,
    });
    // track() closes the measurement onto the background/fail-open path exactly
    // as should_batch's advice would: the completion carries acted_verdict +
    // deadline_s and rides the same submission thread as any other track(). We
    // do NOT await delivery — a lost telemetry call must never make the caller's
    // result() wait, and the test drives it to the wire with bw.flush().
    this.track(model, { provider, mode: 'batch' }).done();
  }

  /* ------------------------------------------------------------- spool */

  /**
   * Send everything waiting on disk. Returns the number accepted.
   *
   * Never rejects. Records the server rejects as invalid are dropped -
   * they will never become valid.
   */
  async flushSpool(timeoutMs?: number): Promise<number> {
    if (!this.spool || !this.enabled) return 0;
    const records = await this.spool.take();
    if (!records.length) return 0;
    let sent = 0;
    let rest = records;
    while (rest.length) {
      const group = rest.slice(0, MAX_BATCH);
      rest = rest.slice(MAX_BATCH);
      try {
        // The key is derived from the group itself: a replay after a crash
        // chunks the records the same way (the spool preserves order), so the
        // key is the same and the server dedups the double write (#30).
        const r = await this._call('/v1/calls/complete', 'POST', group,
                                   timeoutMs ?? Math.max(this.timeoutMs, 10000),
                                   idemComplete(group));
        sent += Number(r?.['accepted'] ?? 0);
      } catch (e) {
        this.onError(e);
        // The group that failed stays put together with the rest.
        await this.spool.keep([...group, ...rest]);
        return sent;
      }
    }
    await this.spool.keep([]);
    return sent;
  }

  /** @internal
   * Called AFTER a successful call - so we know the network is up right now,
   * and we avoid hammering a server that is not answering anyway.
   */
  async _maybeDrainSpool(): Promise<void> {
    if (!this.spool || this.spoolRunning) return;
    const now = Date.now();
    if (now - this.spoolLast < 60000) return;
    this.spoolLast = now;
    this.spoolRunning = true;
    try {
      await this.flushSpool();
    } catch (e) {
      this.onError(e);
    } finally {
      this.spoolRunning = false;
    }
  }

  /** @internal Store a COMPLETED measurement that could not be delivered. */
  async _spoolMeasurement(body: Body): Promise<void> {
    if (this.spool) await this.spool.append(body);
  }
}

/** Handle for one measurement in flight. Returned by `track()`. */
export class Tracking {
  private bw: Batchwatch;
  private body: Body;
  private model: string;
  private inputTokens: number | null;
  private t0 = new Date();
  private finished = false;
  private started_: Promise<string | null>;

  constructor(bw: Batchwatch, model: string, opts: TrackOptions) {
    this.bw = bw;
    this.model = model;
    this.body = {
      provider: opts.provider ?? 'openai',
      model,
      mode: opts.mode ?? 'batch',
      requests: opts.requests ?? 1,
      endpoint: opts.endpoint ?? null,
    };
    this.inputTokens = opts.inputTokens ?? null;

    if (!bw.enabled) {
      this.started_ = Promise.resolve(null);
      return;
    }
    const startBody = clean({
      ...this.body,
      input_tokens: this.inputTokens,
      started_at: iso(this.t0),
    });
    this.started_ = bw._call('/v1/calls', 'POST', startBody, undefined,
      idemStart(startBody)).then((r) => {
      void bw._maybeDrainSpool();
      return (r?.['id'] as string) ?? null;
    }).catch((e: unknown) => {
      bw.onError(e);
      return null;
    });
    bw._background(async () => { await this.started_; });
  }

  /** Update the token count when it is only known after submission. */
  started(inputTokens: number): void {
    this.inputTokens = inputTokens;
  }

  /**
   * Close the measurement.
   *
   * `outputTokens` stays null when you do not know it. It is never
   * defaulted to zero: zero is a measurement, absence is not, and the
   * server prices them differently on purpose.
   */
  done(opts: DoneOptions = {}): void {
    if (this.finished) return;
    this.finished = true;
    const endTime = new Date();
    const status = opts.status ?? 'completed';
    /* `?? null` and not `|| 0`: if the caller omits the number, the server
     * should see absence. Zero is a measured value and means something
     * entirely different. */
    const outputTokens = opts.outputTokens ?? null;
    const ttfbMs = opts.ttfbMs ?? null;
    /* The outcome measurement (#101): the latest advice for THIS model,
     * attached to the completion. No advice -> empty -> the fields are
     * omitted entirely. */
    const advice = outcomeFields(this.bw.getAdvice(this.model));

    this.bw._background(async () => {
      const id = await this.started_;
      const full = clean({
        ...this.body,
        input_tokens: this.inputTokens,
        output_tokens: outputTokens,
        status,
        ttfb_ms: ttfbMs,
        started_at: iso(this.t0),
        ended_at: iso(endTime),
        ...advice,
      });
      if (id) {
        try {
          await this.bw._call('/v1/calls/' + id, 'PATCH', clean({
            status, output_tokens: outputTokens, ttfb_ms: ttfbMs,
            ended_at: iso(endTime),
            ...advice,
          }));
          return;
        } catch (e) {
          /* The server already has the start. A spooled resubmission can
           * therefore produce a duplicate if the PATCH reached the server
           * anyway - chosen on purpose: a duplicate can be seen in the
           * dataset, a lost measurement cannot. */
          this.bw.onError(e);
          await this.bw._spoolMeasurement(full);
          return;
        }
      }
      // The start call never got through. Send the whole measurement at once.
      // The key is derived from the measurement, so a later spool replay of
      // this exact record carries the SAME key and is deduped (#30).
      try {
        await this.bw._call('/v1/calls/complete', 'POST', full, undefined,
          idemComplete([full]));
      } catch (e) {
        this.bw.onError(e);
        await this.bw._spoolMeasurement(full);
      }
    });
  }

  /** Record the job as not completed. An unfinished wait is not a wait. */
  failed(status: DoneOptions['status'] = 'failed'): void {
    this.done({ status });
  }

  /** Lets you write `using t = bw.track(...)` where the runtime supports it. */
  [DISPOSE](): void {
    this.done();
  }
}

let shared: Batchwatch | null = null;

/** Shortcut using a shared default client, for getting started fast. */
export function track(model: string, opts: TrackOptions = {}): Tracking {
  if (!shared) shared = new Batchwatch();
  return shared.track(model, opts);
}

export { Spool } from './spool.ts';
export {
  BatchJob, BatchJobError, BatchResult, PollState, defaultPoll,
} from './job.ts';
export type {
  BatchJobOptions, BatchHooks, CreateFn, Handle, ResultLine,
} from './job.ts';
