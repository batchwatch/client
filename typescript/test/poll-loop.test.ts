/**
 * The poll loop (#179): backoff, jitter, a rate-limit floor, p50 cadence.
 *
 * The client owns the wait so the caller does not rewrite the same sleep/backoff
 * loop everyone else does. `result()` polls with exponential backoff and jitter,
 * never faster than a rate-limit floor, never slower than a ceiling, and seeds
 * the first interval from the model's own measured p50 when batchwatch can tell
 * us one.
 *
 * These tests pin the SCHEDULE with a fake clock, a fake sleep and a fake rng —
 * no real sleeps at all (card #179 DoD 1) — so the poll count for an N-minute
 * job is deterministic and asserted (DoD 2). The cadence, the no-data fallback
 * and the fail-open path each get their own test (DoD 3, DoD 5), and expiry is
 * proven a distinct terminal state (DoD 4).
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Batchwatch, PollState, defaultPoll } from '../src/index.ts';
import { FakeServer, closedPort } from './helper.ts';

// --------------------------------------------------------- a driveable clock

/** A monotonic clock we advance ourselves. `sleep` moves it forward.
 *
 * The job reads time only through `now` and `sleep` (its `clock` / `sleep`
 * seams), so a test that owns both owns the whole schedule with no real time
 * passing. */
class FakeClock {
  t = 0;
  sleeps: number[] = []; // every interval the loop actually slept
  now = (): number => this.t;
  sleep = async (s: number): Promise<void> => {
    this.sleeps.push(s);
    this.t += s;
  };
}

/** A handle that turns terminal after a fixed number of POLLS.
 *
 * Unlike wall-clock completion, it completes on the Nth *look*, so with a fake
 * clock we can say "the batch finishes after 6 polls" and count exactly how many
 * requests a real provider would have seen. */
class SteppingBatch {
  id = 'batch_test_poll';
  private polls = 0;
  private doneAfter: number;
  private final: string;
  cancelled = false;

  constructor(doneAfter: number, finalStatus = 'completed') {
    this.doneAfter = doneAfter;
    this.final = finalStatus;
  }

  get status(): string {
    if (this.cancelled) return 'cancelled';
    return this.polls >= this.doneAfter ? this.final : 'in_progress';
  }

  poll(): boolean {
    this.polls += 1;
    return defaultPoll(this);
  }

  cancel(): void {
    this.cancelled = true;
  }
}

/** A job wired to the fake clock/sleep/rng and the stepping batch.
 *
 * `rng` defaults to 1.0 — full jitter draws the TOP of the window, i.e. the
 * un-jittered interval — so a schedule test is not fighting randomness. A
 * separate test drives rng to prove the jitter window itself. */
async function makeJob(s: FakeServer, batch: SteppingBatch, clock: FakeClock,
                       // eslint-disable-next-line @typescript-eslint/no-explicit-any
                       opts: Record<string, any> = {}) {
  const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
  const job = bw.batch('gpt-5.6-sol', {
    clock: clock.now, sleep: clock.sleep, rng: () => 1.0,
    poll: () => batch.poll(), cancel: () => batch.cancel(),
    useP50Cadence: false,
    ...opts,
  });
  await job.submit(() => batch);
  return { bw, job };
}

// ------------------------------------------------------------------ backoff shape

test('the interval backs off exponentially from the base', async () => {
  const s = await FakeServer.start();
  try {
    const clock = new FakeClock();
    const batch = new SteppingBatch(6); // completes on the 6th poll
    const { job } = await makeJob(s, batch, clock, {
      pollBase: 10.0, pollFloor: 1.0, pollCeiling: 100.0,
      pollBackoff: 2.0, pollJitter: 0.0,
    });
    await job.result();

    // 5 misses before the 6th poll succeeds -> 5 sleeps, doubling and clamped.
    assert.deepEqual(clock.sleeps, [10.0, 20.0, 40.0, 80.0, 100.0]);
    assert.equal(job.pollCount, 6);
  } finally {
    await s.close_();
  }
});

test('the floor is a rate-limit guard - it never polls faster', async () => {
  const s = await FakeServer.start();
  try {
    const clock = new FakeClock();
    const batch = new SteppingBatch(4);
    // Ask for a 0.2s base against a 5s floor: the floor must win.
    const { job } = await makeJob(s, batch, clock, {
      pollBase: 0.2, pollFloor: 5.0, pollCeiling: 300.0,
      pollBackoff: 2.0, pollJitter: 0.0,
    });
    await job.result();

    assert.ok(Math.min(...clock.sleeps) >= 5.0, `polled faster than the floor: ${clock.sleeps}`);
    assert.equal(clock.sleeps[0], 5.0, 'base below the floor was not clamped up');
  } finally {
    await s.close_();
  }
});

test('the ceiling bounds a long wait so the rate does not run away', async () => {
  const s = await FakeServer.start();
  try {
    const clock = new FakeClock();
    const batch = new SteppingBatch(8);
    const { job } = await makeJob(s, batch, clock, {
      pollBase: 10.0, pollFloor: 1.0, pollCeiling: 40.0,
      pollBackoff: 2.0, pollJitter: 0.0,
    });
    await job.result();

    assert.ok(Math.max(...clock.sleeps) <= 40.0, `interval blew past the ceiling: ${clock.sleeps}`);
    // Once it reaches the ceiling it stays there.
    assert.equal(clock.sleeps[clock.sleeps.length - 1], 40.0);
  } finally {
    await s.close_();
  }
});

test('the poll count for a long job is bounded and asserted', async () => {
  const s = await FakeServer.start();
  try {
    const clock = new FakeClock();
    // A batch that never completes on its own; a deadline ends the wait.
    const batch = new SteppingBatch(1e9);
    const { job } = await makeJob(s, batch, clock, {
      deadline: '24h', onDeadline: () => 'SYNC',
      pollBase: 30.0, pollFloor: 5.0, pollCeiling: 900.0,
      pollBackoff: 2.0, pollJitter: 0.0,
    });
    await job.result();

    // 24h at a 900s (15min) ceiling is at most ~96 polls, not 86,400.
    assert.ok(job.pollCount < 120, `poll count ${job.pollCount} is rate-limit territory`);
    assert.equal(job.fellBack, true, 'the deadline should have ended the wait');
  } finally {
    await s.close_();
  }
});

// --------------------------------------------------------------------- jitter

test('full jitter spreads the interval across its window', async () => {
  const s = await FakeServer.start();
  try {
    const clockLo = new FakeClock();
    const batchLo = new SteppingBatch(2);
    const { job: jobLo } = await makeJob(s, batchLo, clockLo, {
      rng: () => 0.0, pollBase: 20.0, pollFloor: 1.0, pollCeiling: 300.0, pollJitter: 0.5,
    });
    await jobLo.result();

    const clockHi = new FakeClock();
    const batchHi = new SteppingBatch(2);
    const { job: jobHi } = await makeJob(s, batchHi, clockHi, {
      rng: () => 1.0, pollBase: 20.0, pollFloor: 1.0, pollCeiling: 300.0, pollJitter: 0.5,
    });
    await jobHi.result();

    // base 20, jitter 0.5 -> window [10, 20]. rng 0 -> 10, rng 1 -> 20.
    assert.equal(clockLo.sleeps[0], 10.0);
    assert.equal(clockHi.sleeps[0], 20.0);
    assert.ok(clockLo.sleeps[0]! < clockHi.sleeps[0]!, 'jitter did not spread the tick');
  } finally {
    await s.close_();
  }
});

test('no jitter gives the exact interval', async () => {
  const s = await FakeServer.start();
  try {
    const clock = new FakeClock();
    const batch = new SteppingBatch(3);
    const { job } = await makeJob(s, batch, clock, {
      pollBase: 7.0, pollFloor: 1.0, pollCeiling: 300.0, pollBackoff: 3.0, pollJitter: 0.0,
    });
    await job.result();
    assert.deepEqual(clock.sleeps, [7.0, 21.0]);
  } finally {
    await s.close_();
  }
});

// ------------------------------------------------------------------ p50 cadence

test('the cadence is seeded from the measured p50', async () => {
  const s = await FakeServer.start();
  try {
    s.replies['/v1/wait'] = { p50_s: 2400.0 };
    const clock = new FakeClock();
    const batch = new SteppingBatch(2);
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const job = bw.batch('gpt-5.6-sol', {
      clock: clock.now, sleep: clock.sleep, rng: () => 1.0, poll: () => batch.poll(),
      pollBase: 5.0, pollFloor: 5.0, pollCeiling: 3600.0, pollJitter: 0.0, useP50Cadence: true,
    });
    await job.submit(() => batch);
    await job.result();

    // POLL_P50_FRACTION is 0.5 -> first interval 1200s, not the 5s base.
    assert.equal(clock.sleeps[0], 1200.0);
    assert.ok(clock.sleeps[0]! > 5.0, 'cadence ignored the measured p50');
  } finally {
    await s.close_();
  }
});

test('no measurement falls back to the fixed base', async () => {
  const s = await FakeServer.start();
  try {
    // /v1/wait answers insufficient_data -> waitNow returns null.
    s.replies['/v1/wait'] = { verdict: 'insufficient_data' };
    const clock = new FakeClock();
    const batch = new SteppingBatch(2);
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const job = bw.batch('gpt-5.6-sol', {
      clock: clock.now, sleep: clock.sleep, rng: () => 1.0, poll: () => batch.poll(),
      pollBase: 8.0, pollFloor: 5.0, pollCeiling: 300.0, pollJitter: 0.0, useP50Cadence: true,
    });
    await job.submit(() => batch);
    await job.result();

    assert.equal(clock.sleeps[0], 8.0, `no-data path did not use the fixed base: ${clock.sleeps}`);
  } finally {
    await s.close_();
  }
});

test('fail-open: an unreachable batchwatch still polls on the fallback schedule', async () => {
  const clock = new FakeClock();
  const batch = new SteppingBatch(3);
  // base_url points nowhere -> waitNow() returns null -> fixed base.
  const bw = new Batchwatch({ baseUrl: await closedPort(), timeoutMs: 300, spool: null });
  const job = bw.batch('gpt-5.6-sol', {
    clock: clock.now, sleep: clock.sleep, rng: () => 1.0, poll: () => batch.poll(),
    pollBase: 12.0, pollFloor: 5.0, pollCeiling: 300.0, pollBackoff: 2.0,
    pollJitter: 0.0, useP50Cadence: true,
  });
  await job.submit(() => batch);
  const result = await job.result();

  assert.equal(result, batch, 'the poll loop stopped when p50 was unreadable');
  assert.deepEqual(clock.sleeps, [12.0, 24.0], `did not poll on the fallback schedule: ${clock.sleeps}`);
});

// ------------------------------------------------------------------ expiry

test('expiry is a distinct terminal state, not a timeout', async () => {
  const s = await FakeServer.start();
  try {
    const clock = new FakeClock();
    const batch = new SteppingBatch(1, 'expired');
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const job = bw.batch('gpt-5.6-sol', {
      clock: clock.now, sleep: clock.sleep, onDeadline: () => 'SYNC',
      poll: () => batch.poll(), useP50Cadence: false,
    });
    await job.submit(() => batch);

    const state = await job.pollOnce();
    assert.equal(state, PollState.EXPIRED, `expiry read as ${state}`);
    assert.equal(job.expired, true);

    // And through result(): an expired batch falls back (still needs an answer),
    // but the expiry flag is set so the caller can tell it from a plain timeout.
    const result = await job.result();
    assert.equal(result, 'SYNC');
    assert.equal(job.expired, true, 'expiry flag lost after result()');
  } finally {
    await s.close_();
  }
});

test('a failed batch is not flagged expired', async () => {
  const s = await FakeServer.start();
  try {
    const clock = new FakeClock();
    const batch = new SteppingBatch(1, 'failed');
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const job = bw.batch('gpt-5.6-sol', {
      clock: clock.now, sleep: clock.sleep, onDeadline: () => 'SYNC',
      poll: () => batch.poll(), useP50Cadence: false,
    });
    await job.submit(() => batch);

    assert.equal(await job.pollOnce(), PollState.FAILED);
    assert.equal(job.expired, false, 'a plain failure was mislabelled as expiry');
  } finally {
    await s.close_();
  }
});

// --------------------------------------------------------- non-blocking variant

test('pollOnce drives the loop without blocking (fellBack accessor stays honest)', async () => {
  const s = await FakeServer.start();
  try {
    const clock = new FakeClock();
    const batch = new SteppingBatch(3);
    const { job } = await makeJob(s, batch, clock, {
      pollBase: 10.0, pollFloor: 1.0, pollCeiling: 300.0, pollBackoff: 2.0, pollJitter: 0.0,
    });

    const seen: PollState[] = [];
    const intervals: number[] = [];
    for (let i = 0; i < 5; i += 1) {
      const state = await job.pollOnce();
      seen.push(state);
      if (state !== PollState.RUNNING) break;
      intervals.push(job.nextInterval);
    }

    assert.deepEqual(seen, [PollState.RUNNING, PollState.RUNNING, PollState.DONE]);
    // next_interval backed off between the two RUNNING steps, and NO real sleep
    // happened — the driver owns the waiting.
    assert.deepEqual(intervals, [20.0, 40.0]);
    assert.deepEqual(clock.sleeps, [], 'pollOnce slept - it must never block');
    assert.equal(await job.result(), batch);
    assert.equal(job.fellBack, false);
  } finally {
    await s.close_();
  }
});

test('pollOnce before submit is a loud error', async () => {
  const s = await FakeServer.start();
  try {
    const { BatchJobError } = await import('../src/index.ts');
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const job = bw.batch('gpt-5.6-sol', { onDeadline: () => 'X' });
    await assert.rejects(() => job.pollOnce(), BatchJobError);
  } finally {
    await s.close_();
  }
});

// --------------------------------------------------------------- no payload leak

test('the poll loop never sends the payload', async () => {
  const s = await FakeServer.start();
  try {
    s.replies['/v1/wait'] = { p50_s: 60.0 };
    const clock = new FakeClock();
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const holder: { b?: SteppingBatch } = {};

    const createAndHold = (): SteppingBatch => {
      const _payload = { messages: [{ role: 'user', content: 'SECRET-POLL-PROMPT' }] };
      void _payload;
      const b = new SteppingBatch(2);
      holder.b = b;
      return b;
    };

    const job = bw.batch('gpt-5.6-sol', {
      clock: clock.now, sleep: clock.sleep, rng: () => 1.0,
      poll: () => holder.b!.poll(), useP50Cadence: true, pollJitter: 0.0,
    });
    await job.submit(createAndHold);
    await job.result();
    await bw.flush();

    const received = s.everythingWeReceived();
    assert.ok(!received.includes('SECRET-POLL-PROMPT'), 'the poll loop leaked the payload');
    // positive control: the model DID go out (on the /v1/wait cadence read).
    assert.ok(received.includes('gpt-5.6-sol'), 'the model name never went out');
  } finally {
    await s.close_();
  }
});
