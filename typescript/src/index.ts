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
 * const bw = new Batchwatch({ token: 'tk_...' });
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
import { MAX_BATCH, Spool } from './spool.ts';

export const VERSION = '0.1.0';

/* Feltnavne der maa forlade maskinen. Alt andet findes ikke i kroppen.
 * Testen test/no-content.test.ts holder listen fast.
 *
 * De fire sidste (acted_verdict, deadline_s, quoted_p50_s, quoted_p90_s) er
 * udfaldsmaalingen (#101): raadet vi selv gav, haeftet paa den senere
 * afslutning saa SERVEREN kan sammenholde sin egen maalte varighed med hvad
 * vi lovede. Alt er tal og en beslutning vi selv traf - ingen ny PII. */
export const TILLADTE_FELTER: ReadonlySet<string> = new Set([
  'provider', 'model', 'mode', 'endpoint', 'requests',
  'input_tokens', 'output_tokens', 'started_at', 'ended_at',
  'status', 'ttfb_ms', 'source',
  'acted_verdict', 'deadline_s', 'quoted_p50_s', 'quoted_p90_s',
]);

/** Det raad vi gav for en model, gemt til den senere afslutning (#101). */
export interface Raad {
  acted_verdict: boolean;
  /** max_wait kalderen spurgte om, i sekunder. null hvis vi ikke kunne tyde det. */
  deadline_s: number | null;
  quoted_p50_s: number | null;
  quoted_p90_s: number | null;
}

/** Oversaet et maxWait til sekunder, eller null hvis vi ikke kan tyde det.
 *
 * Kalderen skriver typisk '15m', '1h', '30s' eller '2d' - samme sprog som
 * /v1/should-i-batch selv tager imod. Et blankt tal laeses som sekunder.
 * Kan vi ikke tyde det, sender vi hellere null end et gaet (regel #30). */
export function sekunder(maxWait?: string | number | null): number | null {
  if (maxWait == null) return null;
  if (typeof maxWait === 'number') return Number.isFinite(maxWait) ? maxWait : null;
  const s = maxWait.trim().toLowerCase();
  if (!s) return null;
  const faktor: Record<string, number> = { s: 1, m: 60, h: 3600, d: 86400 };
  const enhed = s.slice(-1);
  const mult = faktor[enhed];
  const [tal, gange] = mult !== undefined ? [s.slice(0, -1), mult] : [s, 1];
  const n = Number(tal);
  return Number.isFinite(n) && tal.trim() !== '' ? n * gange : null;
}

/** De felter fra et gemt raad der maa haeftes paa en afslutning (#101).
 *
 * Kun ikke-null vaerdier kommer med: mangler en percentil eller en frist,
 * UDELADES feltet helt - vi opfinder ikke et nul (regel #30). Uden raad
 * overhovedet er resultatet en tom Krop, saa ingenting haeftes paa. */
export function udfaldsfelter(raad?: Raad | null): Krop {
  if (!raad) return {};
  const ud: Krop = {};
  if (raad.acted_verdict != null) ud['acted_verdict'] = raad.acted_verdict;
  if (raad.deadline_s != null) ud['deadline_s'] = raad.deadline_s;
  if (raad.quoted_p50_s != null) ud['quoted_p50_s'] = raad.quoted_p50_s;
  if (raad.quoted_p90_s != null) ud['quoted_p90_s'] = raad.quoted_p90_s;
  return ud;
}

export type Krop = Record<string, unknown>;
export type Svar = Record<string, unknown>;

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

/** Kastes naar en handling KRAEVER en noegle og ingen er sat.
 *
 * Maalings-vejen fejler aabent - er der ingen noegle, degraderer den tavst,
 * for et manglende telemetrikald maa aldrig staa i vejen for brugerens job.
 * Men et abonnement er en EKSPLICIT handling mod en autoriseret rute: her
 * ville en tavs no-op vaere en loegn - brugeren tror han abonnerede, og gjorde
 * det ikke. Saa siger vi det hoejt i stedet. */
export class BatchwatchAuthError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'BatchwatchAuthError';
  }
}

function env(navn: string): string | undefined {
  /* Node og Deno laeser miljoeet hver sin vej, og ingen af dem findes i en
   * browser. Alle tre skal kunne importere filen uden at braende. */
  const g = globalThis as unknown as {
    process?: { env?: Record<string, string | undefined> };
    Deno?: { env?: { get(n: string): string | undefined } };
  };
  try {
    if (g.process?.env) return g.process.env[navn];
    if (g.Deno?.env) return g.Deno.env.get(navn);
  } catch {
    /* Deno uden --allow-env. Saa er svaret bare "ikke sat". */
  }
  return undefined;
}

function standardSpool(): string | null {
  const v = env('BATCHWATCH_SPOOL');
  if (v !== undefined) return v || null;      // tom streng slaar spoolen fra
  const tmp = env('TMPDIR') || env('TEMP') || env('TMP') || '/tmp';
  return tmp.replace(/[\\/]$/, '') + '/batchwatch-spool.jsonl';
}

/** Drop everything that is not on the allowlist.
 *
 * Sidste stop foer netvaerket. Selv om ingen offentlig metode tager imod
 * fritekst, skal DENNE funktion vaere det sted man peger paa naar nogen
 * spoerger hvordan vi ved at en prompt ikke kan slippe ud.
 */
export function rens(krop: Krop): Krop {
  const ud: Krop = {};
  for (const [k, v] of Object.entries(krop)) {
    if (TILLADTE_FELTER.has(k)) ud[k] = v;
  }
  return ud;
}

/* Symbol.dispose kom foerst i Node 20.5. En computed key paa en undefined
 * symbol kaster ved klassedefinitionen - altsaa ved import - og saa vaelter
 * hele biblioteket paa en aeldre runtime. Faldet tilbage her. */
const DISPOSE: symbol = (Symbol as { dispose?: symbol }).dispose
  ?? Symbol.for('batchwatch.dispose');

function iso(d: Date): string {
  return d.toISOString().replace(/\.\d{3}Z$/, 'Z');
}

export class Batchwatch {
  readonly token: string | null;
  readonly base: string;
  readonly timeoutMs: number;
  readonly enabled: boolean;
  readonly spool: Spool | null;
  readonly onError: (e: unknown) => void;

  private ivente = new Set<Promise<unknown>>();
  private spoolSidst = 0;
  private spoolKoerer = false;
  /* Sidste raad pr. model (#101). Naar shouldBatch svarer, gemmer vi her
   * hvad vi anbefalede + de citerede percentiler, saa den NAESTE afslutning
   * for samme model kan haefte dem paa. Korrelationen er en dokumenteret
   * tilnaermelse: seneste-raad-pr-model, ikke pr-job. */
  private raad = new Map<string, Raad>();

  constructor(opts: BatchwatchOptions = {}) {
    this.token = opts.token ?? env('BATCHWATCH_TOKEN') ?? null;
    this.base = (opts.baseUrl ?? env('BATCHWATCH_URL') ?? 'https://batchwatch.dev')
      .replace(/\/+$/, '');
    this.timeoutMs = opts.timeoutMs
      ?? (env('BATCHWATCH_TIMEOUT') ? Number(env('BATCHWATCH_TIMEOUT')) * 1000 : 2000);
    this.enabled = opts.enabled ?? true;
    this.onError = opts.onError ?? (() => {});
    const sti = opts.spool !== undefined ? opts.spool : standardSpool();
    /* Uden noegle kan /v1/calls/complete ikke tage imod, saa en spoolfil
     * ville aldrig kunne sendes. Saa lader vi vaere med at skrive den. */
    this.spool = sti && this.token ? new Spool(sti) : null;
    if (this.spool) this.spool.onError = this.onError;
  }

  /* ------------------------------------------------------------- kerne */

  /** @internal One HTTP call. Rejects on failure - only public methods swallow. */
  async _kald(sti: string, metode = 'GET', krop?: Krop | Krop[],
              timeoutMs?: number): Promise<Svar | null> {
    const headers: Record<string, string> = {
      'user-agent': 'batchwatch-typescript/' + VERSION,
    };
    if (krop !== undefined) headers['content-type'] = 'application/json';
    if (this.token) headers['authorization'] = 'Bearer ' + this.token;

    const r = await fetch(this.base + sti, {
      method: metode,
      headers,
      body: krop === undefined ? undefined : JSON.stringify(krop),
      signal: AbortSignal.timeout(timeoutMs ?? this.timeoutMs),
    });
    if (!r.ok) throw new Error('batchwatch ' + r.status + ' ' + r.statusText);
    const raa = await r.text();
    return raa.trim() ? (JSON.parse(raa) as Svar) : null;
  }

  /** @internal Fire and forget. Errors never reach the caller. */
  _baggrund(fn: () => Promise<void>): void {
    if (!this.enabled) return;
    const p = fn().catch((e: unknown) => this.onError(e));
    this.ivente.add(p);
    void p.finally(() => this.ivente.delete(p));
  }

  /** Wait for outstanding submissions. Call before the process exits. */
  async flush(): Promise<void> {
    while (this.ivente.size) {
      await Promise.allSettled([...this.ivente]);
    }
  }

  /* -------------------------------------------------------- beslutning */

  /** What the queue is doing right now, or null if we cannot say. */
  async waitNow(model: string, opts: { provider?: string; mode?: string } = {}):
      Promise<Svar | null> {
    const q = new URLSearchParams({
      provider: opts.provider ?? 'openai', model, mode: opts.mode ?? 'batch',
    });
    try {
      const r = await this._kald('/v1/wait?' + q.toString());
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
  async advice(model: string, opts: AdviceOptions = {}): Promise<Svar | null> {
    const q = new URLSearchParams({
      provider: opts.provider ?? 'openai', model, risk: opts.risk ?? 'p90',
    });
    if (opts.inputTokens != null) q.set('input_tokens', String(opts.inputTokens));
    if (opts.outputTokens != null) q.set('output_tokens', String(opts.outputTokens));
    if (opts.maxTokens != null) q.set('max_tokens', String(opts.maxTokens));
    if (opts.maxWait != null) q.set('max_wait', opts.maxWait);
    try {
      return await this._kald('/v1/should-i-batch?' + q.toString());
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
    let svar: boolean;
    if (v === 'run_batch') svar = true;
    else if (v === 'run_sync' || v === 'batch_at') svar = false;
    else svar = fallback;
    this.huskRaad(model, svar, opts.maxWait, r);
    return svar;
  }

  /** @internal Gem det raad vi lige gav for DENNE model (#101).
   *
   * Kun tal og vores egen beslutning ender her - intet brugerdata. De
   * citerede percentiler tages fra serverens svar; mangler et af dem, gemmer
   * vi null og haefter det simpelthen ikke paa (regel #30: intet opfundet 0). */
  huskRaad(model: string, actedVerdict: boolean,
           maxWait: string | undefined, svar: Svar): void {
    const tal = (x: unknown): number | null =>
      typeof x === 'number' && Number.isFinite(x) ? x : null;
    this.raad.set(model, {
      acted_verdict: actedVerdict,
      deadline_s: sekunder(maxWait),
      quoted_p50_s: tal(svar['p50_s']),
      quoted_p90_s: tal(svar['p90_s']),
    });
  }

  /** @internal Det seneste raad for en model, eller undefined. Tilnaermelsen
   * er seneste-raad-pr-model: det nyeste shouldBatch haefter paa den naeste
   * afslutning af samme model. */
  hentRaad(model: string): Raad | undefined {
    return this.raad.get(model);
  }

  /* -------------------------------------------------------- abonnement */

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
  async subscribe(opts: SubscribeOptions): Promise<Svar | null> {
    this.kraevNoegle('subscribe');
    const krop: Krop = { channel: opts.channel, target: opts.target };
    if (opts.secret != null) krop['secret'] = opts.secret;
    if (opts.providers != null) krop['providers'] = opts.providers;
    if (opts.models != null) krop['models'] = opts.models;
    if (opts.minSeverity != null) krop['min_severity'] = opts.minSeverity;
    return this._kald('/v1/subscriptions', 'POST', krop);
  }

  /** THIS key's active subscriptions, as an array. Never the secret. */
  async subscriptions(): Promise<Svar[]> {
    this.kraevNoegle('subscriptions');
    const r = await this._kald('/v1/subscriptions');
    return (r?.['subscriptions'] as Svar[]) ?? [];
  }

  /** Revoke one of THIS key's own subscriptions by numeric id. */
  async unsubscribe(id: number): Promise<Svar | null> {
    this.kraevNoegle('unsubscribe');
    return this._kald('/v1/subscriptions/' + id, 'DELETE');
  }

  /** Reject clearly when there is no key. The subscription routes are
   *  per-key - with none there is no key to bind the subscription to. */
  private kraevNoegle(handling: string): void {
    if (!this.token) {
      throw new BatchwatchAuthError(
        'batchwatch: ' + handling + ' kraever en noegle - saet token eller '
        + '$BATCHWATCH_TOKEN');
    }
  }

  /* ----------------------------------------------------------- maaling */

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

  /* ------------------------------------------------------------- spool */

  /**
   * Send everything waiting on disk. Returns the number accepted.
   *
   * Never rejects. Records the server rejects as invalid are dropped -
   * they will never become valid.
   */
  async flushSpool(timeoutMs?: number): Promise<number> {
    if (!this.spool || !this.enabled) return 0;
    const poster = await this.spool.take();
    if (!poster.length) return 0;
    let sendt = 0;
    let rest = poster;
    while (rest.length) {
      const gruppe = rest.slice(0, MAX_BATCH);
      rest = rest.slice(MAX_BATCH);
      try {
        const r = await this._kald('/v1/calls/complete', 'POST', gruppe,
                                   timeoutMs ?? Math.max(this.timeoutMs, 10000));
        sendt += Number(r?.['accepted'] ?? 0);
      } catch (e) {
        this.onError(e);
        // Gruppen der fejlede bliver liggende sammen med resten.
        await this.spool.keep([...gruppe, ...rest]);
        return sendt;
      }
    }
    await this.spool.keep([]);
    return sendt;
  }

  /** @internal
   * Kaldes EFTER et vellykket kald - saa ved vi at netvaerket er oppe lige
   * nu, og vi undgaar at hamre paa en server der alligevel ikke svarer.
   */
  async _maaskeToemSpool(): Promise<void> {
    if (!this.spool || this.spoolKoerer) return;
    const nu = Date.now();
    if (nu - this.spoolSidst < 60000) return;
    this.spoolSidst = nu;
    this.spoolKoerer = true;
    try {
      await this.flushSpool();
    } catch (e) {
      this.onError(e);
    } finally {
      this.spoolKoerer = false;
    }
  }

  /** @internal Gem en FAERDIG maaling der ikke kunne afleveres. */
  async _spoolMaaling(krop: Krop): Promise<void> {
    if (this.spool) await this.spool.append(krop);
  }
}

/** Handle for one measurement in flight. Returned by `track()`. */
export class Tracking {
  private bw: Batchwatch;
  private krop: Krop;
  private model: string;
  private inputTokens: number | null;
  private t0 = new Date();
  private afsluttet = false;
  private startet: Promise<string | null>;

  constructor(bw: Batchwatch, model: string, opts: TrackOptions) {
    this.bw = bw;
    this.model = model;
    this.krop = {
      provider: opts.provider ?? 'openai',
      model,
      mode: opts.mode ?? 'batch',
      requests: opts.requests ?? 1,
      endpoint: opts.endpoint ?? null,
    };
    this.inputTokens = opts.inputTokens ?? null;

    if (!bw.enabled) {
      this.startet = Promise.resolve(null);
      return;
    }
    this.startet = bw._kald('/v1/calls', 'POST', rens({
      ...this.krop,
      input_tokens: this.inputTokens,
      started_at: iso(this.t0),
    })).then((r) => {
      void bw._maaskeToemSpool();
      return (r?.['id'] as string) ?? null;
    }).catch((e: unknown) => {
      bw.onError(e);
      return null;
    });
    bw._baggrund(async () => { await this.startet; });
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
    if (this.afsluttet) return;
    this.afsluttet = true;
    const slut = new Date();
    const status = opts.status ?? 'completed';
    /* `?? null` og ikke `|| 0`: udelader kalderen tallet, skal serveren se
     * fravaer. Nul er et maalt tal og betyder noget helt andet. */
    const outputTokens = opts.outputTokens ?? null;
    const ttfbMs = opts.ttfbMs ?? null;
    /* Udfaldsmaalingen (#101): det seneste raad for DENNE model, haeftet paa
     * afslutningen. Intet raad -> tom -> felterne udelades helt. */
    const raad = udfaldsfelter(this.bw.hentRaad(this.model));

    this.bw._baggrund(async () => {
      const id = await this.startet;
      const fuld = rens({
        ...this.krop,
        input_tokens: this.inputTokens,
        output_tokens: outputTokens,
        status,
        ttfb_ms: ttfbMs,
        started_at: iso(this.t0),
        ended_at: iso(slut),
        ...raad,
      });
      if (id) {
        try {
          await this.bw._kald('/v1/calls/' + id, 'PATCH', rens({
            status, output_tokens: outputTokens, ttfb_ms: ttfbMs,
            ended_at: iso(slut),
            ...raad,
          }));
          return;
        } catch (e) {
          /* Serveren har allerede starten. En spoolet genindsendelse kan
           * derfor give en dublet hvis PATCH'en naaede frem alligevel -
           * valgt med vilje: en dublet kan ses i datasaettet, en tabt
           * maaling kan ikke. */
          this.bw.onError(e);
          await this.bw._spoolMaaling(fuld);
          return;
        }
      }
      // Start-kaldet naaede aldrig frem. Send hele maalingen paa een gang.
      try {
        await this.bw._kald('/v1/calls/complete', 'POST', fuld);
      } catch (e) {
        this.bw.onError(e);
        await this.bw._spoolMaaling(fuld);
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

let standard: Batchwatch | null = null;

/** Shortcut using a shared default client, for getting started fast. */
export function track(model: string, opts: TrackOptions = {}): Tracking {
  if (!standard) standard = new Batchwatch();
  return standard.track(model, opts);
}

export { Spool } from './spool.ts';
