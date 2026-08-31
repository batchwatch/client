/**
 * The deadline guard (#178): shift a job to sync when it hits the deadline.
 *
 * The high-level `bw.batch(...)` job takes two callables — the batch-create and
 * the synchronous fallback — and runs them itself. If the batch does not finish
 * by the deadline, the guard cancels it, runs the fallback, returns that result,
 * and reports the outcome down the existing #101 accuracy path.
 *
 * The tests use a FAKE batch handle we control, so we can make a batch that
 * never completes (the deadline must fire) or completes on the Nth poll (it must
 * not). The outcome report lands on the real loopback server the other tests
 * use, so we assert it on the bytes the server actually received. A FAKE clock /
 * sleep drives the deadline so no real time passes.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Batchwatch, BatchJobError, defaultPoll } from '../src/index.ts';
import { FakeServer } from './helper.ts';
import type { Call } from './helper.ts';

/** A monotonic clock we advance ourselves. `sleep` moves it forward. */
class FakeClock {
  t = 0;
  sleeps: number[] = [];
  now = (): number => this.t;
  sleep = async (s: number): Promise<void> => {
    this.sleeps.push(s);
    this.t += s;
  };
}

/** A provider batch handle we can drive.
 *
 * `completesAfter` poll calls with a status the client reads as done; until then
 * it reports `in_progress`. `cancel()` records that it was called, matching the
 * `handle.cancel()` shape the default cancel hook duck-types against. */
class FakeBatch {
  id = 'batch_test_0001';
  private polls = 0;
  private completesAfter: number | null;
  private finalStatus: string;
  cancelled = false;

  constructor(completesAfter: number | null = null, finalStatus = 'completed') {
    this.completesAfter = completesAfter; // null -> never completes
    this.finalStatus = finalStatus;
  }

  get status(): string {
    if (this.cancelled) return 'cancelled';
    if (this.completesAfter !== null && this.polls >= this.completesAfter) {
      return this.finalStatus;
    }
    return 'in_progress';
  }

  // The default poll hook reads .status; count the reads so a test can say
  // "finish on the 2nd look".
  pollIt(): boolean {
    this.polls += 1;
    return defaultPoll(this);
  }

  cancel(): void {
    this.cancelled = true;
  }
}

/** The last completion measurement the server received, or null.
 *  /v1/calls (start) is POST too; the completion is a PATCH to /v1/calls/<id>. */
function outcome(s: FakeServer): Record<string, unknown> | null {
  const patches: Call[] = s.callsTo('/v1/calls/c_', 'PATCH');
  return patches.length ? (patches[patches.length - 1]!.body as Record<string, unknown>) : null;
}

// ------------------------------------------------------------ completes in time

test('completes in time returns the batch result, no fallback', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const batch = new FakeBatch(1); // done on the first poll
    const clock = new FakeClock();
    let fallbackRan = 0;
    const onDeadline = (): string => {
      fallbackRan += 1;
      return 'SYNC RESULT';
    };

    const job = bw.batch('gpt-5.6-sol', {
      deadline: '15m', onDeadline, poll: (h) => (h as FakeBatch).pollIt(),
      clock: clock.now, sleep: clock.sleep, useP50Cadence: false,
    });
    await job.submit(() => batch);
    const result = await job.result();

    assert.equal(result, batch, 'should hand back the completed batch handle');
    assert.equal(fallbackRan, 0, 'the fallback ran when the batch was fine');
    assert.equal(batch.cancelled, false, 'cancelled a batch that completed in time');
    assert.equal(job.fellBack, false);
  } finally {
    await s.close_();
  }
});

test('completes in time reports a run_batch hit (acted_verdict true)', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const batch = new FakeBatch(1);
    const clock = new FakeClock();

    const job = bw.batch('gpt-5.6-sol', {
      deadline: '15m', onDeadline: () => 'SYNC', poll: (h) => (h as FakeBatch).pollIt(),
      clock: clock.now, sleep: clock.sleep, useP50Cadence: false,
    });
    await job.submit(() => batch);
    await job.result();
    await bw.flush();

    const body = outcome(s);
    assert.ok(body, 'no outcome reported - the test proves nothing');
    assert.equal(body!['acted_verdict'], true);
    assert.equal(body!['deadline_s'], 900); // 15m
  } finally {
    await s.close_();
  }
});

// ------------------------------------------------------------------- deadline

test('deadline fires: cancels, runs fallback, returns its result', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const batch = new FakeBatch(null); // never completes
    const clock = new FakeClock();

    const job = bw.batch('gpt-5.6-sol', {
      deadline: '0.2s', pollInterval: 0.05,
      onDeadline: () => 'SYNC FALLBACK RESULT',
      poll: (h) => (h as FakeBatch).pollIt(),
      clock: clock.now, sleep: clock.sleep, useP50Cadence: false,
    });
    await job.submit(() => batch);
    const result = await job.result();

    assert.equal(result, 'SYNC FALLBACK RESULT', 'did not return the fallback');
    assert.equal(batch.cancelled, true, 'the batch was not cancelled on fallback');
    assert.equal(job.fellBack, true);
  } finally {
    await s.close_();
  }
});

test('deadline fallback reports a run_sync outcome (acted_verdict false)', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const batch = new FakeBatch(null);
    const clock = new FakeClock();

    const job = bw.batch('gpt-5.6-sol', {
      deadline: '0.2s', pollInterval: 0.05, onDeadline: () => 'SYNC',
      poll: (h) => (h as FakeBatch).pollIt(),
      clock: clock.now, sleep: clock.sleep, useP50Cadence: false,
    });
    await job.submit(() => batch);
    await job.result();
    await bw.flush();

    const body = outcome(s);
    assert.ok(body, 'no outcome reported on fallback');
    assert.equal(body!['acted_verdict'], false, 'a fallback is a run_sync outcome');
    assert.equal(body!['deadline_s'], 0.2, 'the deadline the guard used is reported');
  } finally {
    await s.close_();
  }
});

test('a failed batch falls back too', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const batch = new FakeBatch(1, 'failed');
    const clock = new FakeClock();

    const job = bw.batch('gpt-5.6-sol', {
      deadline: '15m', onDeadline: () => 'SYNC AFTER FAIL',
      poll: (h) => (h as FakeBatch).pollIt(),
      clock: clock.now, sleep: clock.sleep, useP50Cadence: false,
    });
    await job.submit(() => batch);
    const result = await job.result();

    assert.equal(result, 'SYNC AFTER FAIL');
    assert.equal(job.fellBack, true);
  } finally {
    await s.close_();
  }
});

// --------------------------------------------------------------------- misuse

test('result() before submit() is a loud error', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const job = bw.batch('gpt-5.6-sol', { deadline: '15m', onDeadline: () => 'X' });
    await assert.rejects(() => job.result(), BatchJobError);
  } finally {
    await s.close_();
  }
});

test('a fired deadline with no onDeadline is a loud error', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const batch = new FakeBatch(null);
    const clock = new FakeClock();

    const job = bw.batch('gpt-5.6-sol', {
      deadline: '0.1s', pollInterval: 0.02, onDeadline: null,
      poll: (h) => (h as FakeBatch).pollIt(),
      clock: clock.now, sleep: clock.sleep, useP50Cadence: false,
    });
    await job.submit(() => batch);
    await assert.rejects(() => job.result(), BatchJobError);
  } finally {
    await s.close_();
  }
});

test('double submit is a loud error', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const job = bw.batch('gpt-5.6-sol', { onDeadline: () => 'X' });
    await job.submit(() => new FakeBatch(1));
    await assert.rejects(() => job.submit(() => new FakeBatch(1)), BatchJobError);
  } finally {
    await s.close_();
  }
});

// ------------------------------------------------------------------ idempotency

test('result() is idempotent - a second call re-uses the first answer', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const batch = new FakeBatch(null);
    const clock = new FakeClock();
    let fallbacks = 0;
    const onDeadline = (): string => {
      fallbacks += 1;
      return 'SYNC';
    };

    const job = bw.batch('gpt-5.6-sol', {
      deadline: '0.2s', pollInterval: 0.05, onDeadline,
      poll: (h) => (h as FakeBatch).pollIt(),
      clock: clock.now, sleep: clock.sleep, useP50Cadence: false,
    });
    await job.submit(() => batch);
    const first = await job.result();
    const second = await job.result();

    assert.equal(first, 'SYNC');
    assert.equal(second, 'SYNC');
    assert.equal(fallbacks, 1, 'the fallback ran twice - result() re-ran');
  } finally {
    await s.close_();
  }
});

// ------------------------------------------------------------- no payload leaks

test('the job never sends the payload (secret prompt + fallback stay local)', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const clock = new FakeClock();

    const create = (): FakeBatch => {
      // A realistic provider call the client never inspects. If any of this
      // leaked, it would show up in what the server received.
      const _payload = { messages: [{ role: 'user', content: 'SECRET-PROMPT-DO-NOT-LEAK' }] };
      void _payload;
      return new FakeBatch(null);
    };

    const job = bw.batch('gpt-5.6-sol', {
      deadline: '0.2s', pollInterval: 0.05,
      onDeadline: () => 'SECRET-FALLBACK-RESULT',
      poll: (h) => (h as FakeBatch).pollIt(),
      clock: clock.now, sleep: clock.sleep, useP50Cadence: false,
    });
    await job.submit(create);
    await job.result();
    await bw.flush();

    const received = s.everythingWeReceived();
    assert.ok(!received.includes('SECRET-PROMPT-DO-NOT-LEAK'), 'the create payload leaked');
    assert.ok(!received.includes('SECRET-FALLBACK-RESULT'), 'the fallback result leaked');
    // positive control: the model DID go out, so this test is not vacuous.
    assert.ok(received.includes('gpt-5.6-sol'), 'the model name never went out');
  } finally {
    await s.close_();
  }
});

test('the default cancel/poll hooks duck-type a plain handle', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const batch = new FakeBatch(null); // .status + .cancel() only
    const clock = new FakeClock();

    // No poll/cancel given: the defaults must work against a plain handle.
    const job = bw.batch('gpt-5.6-sol', {
      deadline: '0.2s', pollInterval: 0.05, onDeadline: () => 'SYNC',
      clock: clock.now, sleep: clock.sleep, useP50Cadence: false,
    });
    await job.submit(() => batch);
    const result = await job.result();

    assert.equal(result, 'SYNC');
    assert.equal(batch.cancelled, true, 'the default cancel hook did not fire');
  } finally {
    await s.close_();
  }
});
