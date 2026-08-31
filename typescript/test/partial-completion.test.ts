/**
 * Partial completion (#180): landed / failed / expired, mapped by custom_id.
 *
 * A real batch is not binary. A job of 20,000 requests comes back with some
 * landed, some failed per-request, and some never returned before the 24h expiry
 * — and the gap between "the job completed" and "all 20,000 came back" is where
 * silent data loss lives. `job.split()` separates the three, mapped to the
 * caller's own objects by `custom_id` (never by index), and `retryFailed()`
 * resubmits only the failed subset, once.
 *
 * Fixtures cover all three shapes (DoD 1); the ordering test must fail against a
 * zip-by-index implementation (DoD 2); `retryFailed()` is proven idempotent
 * (DoD 3); and no expired job ever reports as complete (DoD 5).
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Batchwatch } from '../src/index.ts';
import type { ResultLine } from '../src/index.ts';
import { FakeServer } from './helper.ts';

// A provider batch output line is {custom_id, response|error}. These build the
// three shapes the card names.

function ok_(cid: string, value = 'ok'): ResultLine {
  return { custom_id: cid, response: { status_code: 200, body: value }, error: null };
}

function err_(cid: string, msg = 'boom'): ResultLine {
  return { custom_id: cid, response: null, error: { message: msg } };
}

function httpErr(cid: string, code = 500): ResultLine {
  return { custom_id: cid, response: { status_code: code }, error: null };
}

class DummyHandle {
  id = 'batch_partial';
  status: string;
  constructor(status = 'completed') {
    this.status = status;
  }
}

async function makeJob(s: FakeServer, handle?: DummyHandle) {
  const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
  const job = bw.batch('gpt-5.6-sol', {
    onDeadline: () => 'SYNC', poll: () => true, useP50Cadence: false,
  });
  await job.submit(() => handle ?? new DummyHandle());
  return { bw, job };
}

// ---------------------------------------------------------- shape 1: fully landed

test('fully landed is complete', async () => {
  const s = await FakeServer.start();
  try {
    const { job } = await makeJob(s);
    const submitted = ['r-1', 'r-2', 'r-3'];
    const results = [ok_('r-1'), ok_('r-2'), ok_('r-3')];

    const res = job.split(results, submitted);
    assert.equal(res.landed, 3);
    assert.equal(res.failed, 0);
    assert.equal(res.expired, 0);
    assert.equal(res.complete, true);
    assert.deepEqual([...res.landedIds].sort(), ['r-1', 'r-2', 'r-3']);
  } finally {
    await s.close_();
  }
});

// ------------------------------------------------ shape 2: partial per-request fail

test('partial per-request failures split landed from failed', async () => {
  const s = await FakeServer.start();
  try {
    const { job } = await makeJob(s);
    const submitted = ['r-1', 'r-2', 'r-3', 'r-4'];
    // Both an error field and a non-2xx status_code count as failed.
    const results = [ok_('r-1'), err_('r-2'), httpErr('r-3', 429), ok_('r-4')];

    const res = job.split(results, submitted);
    assert.equal(res.landed, 2);
    assert.equal(res.failed, 2);
    assert.equal(res.expired, 0);
    assert.deepEqual([...res.landedIds].sort(), ['r-1', 'r-4']);
    assert.deepEqual([...res.failedIds].sort(), ['r-2', 'r-3']);
    assert.equal(res.complete, false, 'a job with failures reported complete');
  } finally {
    await s.close_();
  }
});

// ------------------------------------------------------ shape 3: expired outstanding

test('expired with work outstanding is never complete', async () => {
  const s = await FakeServer.start();
  try {
    const { job } = await makeJob(s);
    const submitted = ['r-1', 'r-2', 'r-3', 'r-4', 'r-5'];
    // Only 1-3 came back before the 24h cutoff; 4 and 5 are outstanding.
    const results = [ok_('r-1'), ok_('r-2'), err_('r-3')];

    const res = job.split(results, submitted);
    assert.equal(res.landed, 2);
    assert.equal(res.failed, 1);
    assert.equal(res.expired, 2);
    assert.deepEqual([...res.expiredIds].sort(), ['r-4', 'r-5']);
    assert.equal(res.complete, false, 'an expired job reported as complete - silent loss');
    assert.equal(res.total, 5, `the split lost requests: ${res.total} != 5`);
  } finally {
    await s.close_();
  }
});

// ------------------------------------------------------------------- ordering (DoD 2)

test('out-of-order results map to the right caller objects (by custom_id)', async () => {
  const s = await FakeServer.start();
  try {
    const { job } = await makeJob(s);
    const submitted = ['alpha', 'beta', 'gamma'];
    // Results come back in a DIFFERENT order, each body naming its true owner.
    const results = [
      ok_('gamma', 'BODY-FOR-GAMMA'),
      ok_('alpha', 'BODY-FOR-ALPHA'),
      ok_('beta', 'BODY-FOR-BETA'),
    ];

    const res = job.split(results, submitted);

    // The map-back is by id: each caller object gets ITS body.
    assert.equal((res.resultFor('alpha')!['response'] as Record<string, unknown>)['body'], 'BODY-FOR-ALPHA');
    assert.equal((res.resultFor('beta')!['response'] as Record<string, unknown>)['body'], 'BODY-FOR-BETA');
    assert.equal((res.resultFor('gamma')!['response'] as Record<string, unknown>)['body'], 'BODY-FOR-GAMMA');

    // The zip-by-index bug would map submitted[0]='alpha' to results[0]=gamma's
    // body. Assert explicitly that did NOT happen.
    assert.notEqual(
      (res.resultFor('alpha')!['response'] as Record<string, unknown>)['body'],
      'BODY-FOR-GAMMA',
      'zip-by-index mapping: alpha got gamma\'s result',
    );
  } finally {
    await s.close_();
  }
});

test('a zip-by-index baseline would get it wrong (negative control)', async () => {
  const s = await FakeServer.start();
  try {
    const submitted = ['alpha', 'beta', 'gamma'];
    const results = [
      ok_('gamma', 'BODY-FOR-GAMMA'),
      ok_('alpha', 'BODY-FOR-ALPHA'),
      ok_('beta', 'BODY-FOR-BETA'),
    ];
    // The mistake the SDK must not make:
    const zipMap = new Map(submitted.map((cid, i) => [cid, results[i]!]));
    assert.equal(
      (zipMap.get('alpha')!['response'] as Record<string, unknown>)['body'],
      'BODY-FOR-GAMMA',
      'fixture no longer exercises the ordering bug',
    );

    // The SDK does it right:
    const { job } = await makeJob(s);
    const res = job.split(results, submitted);
    assert.equal((res.resultFor('alpha')!['response'] as Record<string, unknown>)['body'], 'BODY-FOR-ALPHA');
  } finally {
    await s.close_();
  }
});

// -------------------------------------------------------- retryFailed (DoD 3)

test('retryFailed resubmits only the failed subset', async () => {
  const s = await FakeServer.start();
  try {
    const { job } = await makeJob(s);
    const submitted = ['r-1', 'r-2', 'r-3'];
    const results = [ok_('r-1'), err_('r-2'), err_('r-3')];
    const res = job.split(results, submitted);

    let got: string[] = [];
    const resubmit = (failedIds: string[]): DummyHandle => {
      got = [...failedIds];
      return new DummyHandle();
    };

    const child = job.retryFailed(resubmit, res);
    assert.ok(child !== null);
    assert.deepEqual([...got].sort(), ['r-2', 'r-3'], 'retried the wrong subset');
    assert.ok(!got.includes('r-1'), 'retried a request that landed');
  } finally {
    await s.close_();
  }
});

test('retryFailed is idempotent - two calls, one retry', async () => {
  const s = await FakeServer.start();
  try {
    const { job } = await makeJob(s);
    const submitted = ['r-1', 'r-2', 'r-3'];
    const results = [ok_('r-1'), err_('r-2'), err_('r-3')];
    const res = job.split(results, submitted);

    let n = 0;
    const resubmit = (_failedIds: string[]): DummyHandle => {
      n += 1;
      return new DummyHandle();
    };

    const first = job.retryFailed(resubmit, res);
    const second = job.retryFailed(resubmit, res);

    assert.equal(n, 1, `retryFailed submitted ${n} times, not once`);
    assert.equal(first, second, 'a second retryFailed made a different child');
  } finally {
    await s.close_();
  }
});

test('retryFailed with nothing failed is a no-op', async () => {
  const s = await FakeServer.start();
  try {
    const { job } = await makeJob(s);
    const submitted = ['r-1', 'r-2'];
    const results = [ok_('r-1'), ok_('r-2')];
    const res = job.split(results, submitted);

    let n = 0;
    const resubmit = (_failedIds: string[]): DummyHandle => {
      n += 1;
      return new DummyHandle();
    };

    const child = job.retryFailed(resubmit, res);
    assert.equal(child, null);
    assert.equal(n, 0, 'submitted an empty retry batch');
  } finally {
    await s.close_();
  }
});

test('a different failure set is a different retry', async () => {
  const s = await FakeServer.start();
  try {
    const { job } = await makeJob(s);

    const resA = job.split([ok_('r-1'), err_('r-2')], ['r-1', 'r-2']);
    const resB = job.split([err_('r-3'), err_('r-4')], ['r-3', 'r-4']);

    let n = 0;
    const resubmit = (_failedIds: string[]): DummyHandle => {
      n += 1;
      return new DummyHandle();
    };

    job.retryFailed(resubmit, resA);
    job.retryFailed(resubmit, resB);
    assert.equal(n, 2, 'a different failure set was wrongly deduped');
  } finally {
    await s.close_();
  }
});

// ------------------------------------------------- handle-status fallback (coarse)

test('split from the handle status when no lines are given (expired handle)', async () => {
  const s = await FakeServer.start();
  try {
    const { job } = await makeJob(s, new DummyHandle('expired'));
    const res = job.split(); // no results, no customIds
    assert.equal(res.expired, 1);
    assert.equal(res.landed, 0);
    assert.equal(res.complete, false);
  } finally {
    await s.close_();
  }
});

test('split from a completed handle is landed', async () => {
  const s = await FakeServer.start();
  try {
    const { job } = await makeJob(s, new DummyHandle('completed'));
    const res = job.split();
    assert.equal(res.landed, 1);
    assert.equal(res.complete, true);
  } finally {
    await s.close_();
  }
});

// --------------------------------------------------------------- no payload leak

test('split and retry never send the payload', async () => {
  const s = await FakeServer.start();
  try {
    const { bw, job } = await makeJob(s);
    const submitted = ['r-1', 'r-2'];
    const results = [ok_('r-1', 'SECRET-RESULT-BODY'), err_('r-2')];
    const res = job.split(results, submitted);

    const resubmit = (_failedIds: string[]): DummyHandle => {
      const _secret = { prompt: 'SECRET-RETRY-PROMPT' };
      void _secret;
      return new DummyHandle();
    };

    const child = job.retryFailed(resubmit, res);
    // Resolve the child so it actually contacts batchwatch (reports the outcome
    // of the retried batch) — that is the path a leak would ride out on.
    await child!.result();
    await bw.flush();

    const received = s.everythingWeReceived();
    assert.ok(!received.includes('SECRET-RESULT-BODY'), 'a result body leaked');
    assert.ok(!received.includes('SECRET-RETRY-PROMPT'), 'a retry prompt leaked');
    // positive control: resolving the child DID report a job outcome for the
    // model, so batchwatch was genuinely called — the test is not vacuous.
    assert.ok(received.includes('gpt-5.6-sol'), 'the model name never went out');
  } finally {
    await s.close_();
  }
});
