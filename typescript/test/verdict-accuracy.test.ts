/**
 * Outcome measurement (#101): the advice we gave is attached to the later
 * completion.
 *
 * So the server can later show "our p90 held X % of the time", the client
 * must remember what it recommended - and attach it to the completion of the
 * SAME job. The correlation is a documented approximation:
 * latest-advice-per-model.
 *
 * No new PII: only the model, the timestamps we already send, and the numbers
 * we got back from the server ourselves. If we have no advice, we attach
 * nothing - and certainly not an invented zero.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Batchwatch, seconds, ALLOWED_FIELDS } from '../src/index.ts';
import { FakeServer } from './helper.ts';
import type { Call } from './helper.ts';

// should-i-batch reply with real percentiles, so there is something to quote.
// verdict=run_batch -> shouldBatch gives true.
const REPLY = { verdict: 'run_batch', p50_s: 1234, p90_s: 5678, p95_s: 9000 };

function completion(s: FakeServer, field = '/v1/calls/c_', method = 'PATCH'): Record<string, unknown> {
  const calls: Call[] = s.callsTo(field, method);
  assert.ok(calls.length, 'no completion captured - so the test proves nothing');
  return calls[calls.length - 1]!.body as Record<string, unknown>;
}

test('completion carries the advice after shouldBatch', async () => {
  const s = await FakeServer.start();
  try {
    s.replies['/v1/should-i-batch'] = REPLY;
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });

    assert.equal(await bw.shouldBatch('gpt-5.6-sol', { maxWait: '15m' }), true);

    const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
    t.done({ outputTokens: 4519 });
    await bw.flush();

    const body = completion(s);
    assert.equal(body['acted_verdict'], true);
    assert.equal(body['deadline_s'], 900);       // 15m -> 900 seconds
    assert.equal(body['quoted_p90_s'], 5678);
    assert.equal(body['quoted_p50_s'], 1234);    // optional, but we send it
  } finally {
    await s.close_();
  }
});

test('a completion without preceding advice carries nothing', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });

    // No shouldBatch call for this model first.
    const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
    t.done({ outputTokens: 4519 });
    await bw.flush();

    const body = completion(s);
    for (const field of ['acted_verdict', 'deadline_s', 'quoted_p50_s', 'quoted_p90_s']) {
      assert.ok(!(field in body), `attached ${field} with no advice`);
    }
  } finally {
    await s.close_();
  }
});

test('the advice is per model', async () => {
  const s = await FakeServer.start();
  try {
    s.replies['/v1/should-i-batch'] = REPLY;
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });

    await bw.shouldBatch('gpt-5.6-sol', { maxWait: '15m' });

    // Complete a COMPLETELY different model - it has no advice.
    const t = bw.track('claude-4-haiku', { inputTokens: 100 });
    t.done({ outputTokens: 50 });
    await bw.flush();

    const body = completion(s);
    assert.ok(!('acted_verdict' in body), 'the advice leaked across models');
  } finally {
    await s.close_();
  }
});

test('run_sync gives acted_verdict false', async () => {
  const s = await FakeServer.start();
  try {
    s.replies['/v1/should-i-batch'] = { verdict: 'run_sync', p50_s: 12, p90_s: 34 };
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });

    assert.equal(await bw.shouldBatch('gpt-5.6-sol', { maxWait: '5m' }), false);

    const t = bw.track('gpt-5.6-sol', { inputTokens: 10 });
    t.done({ outputTokens: 5 });
    await bw.flush();

    const body = completion(s);
    assert.equal(body['acted_verdict'], false);
    assert.equal(body['deadline_s'], 300);
    assert.equal(body['quoted_p90_s'], 34);
  } finally {
    await s.close_();
  }
});

test('a missing percentile is omitted, not invented', async () => {
  const s = await FakeServer.start();
  try {
    s.replies['/v1/should-i-batch'] = { verdict: 'run_batch', p50_s: 7 };
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });

    await bw.shouldBatch('gpt-5.6-sol', { maxWait: '15m' });
    const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
    t.done({ outputTokens: 4519 });
    await bw.flush();

    const body = completion(s);
    assert.equal(body['acted_verdict'], true);
    assert.equal(body['quoted_p50_s'], 7);
    assert.ok(!('quoted_p90_s' in body), 'invented a missing p90');
  } finally {
    await s.close_();
  }
});

test('the advice fields are on the allowlist', () => {
  for (const field of ['acted_verdict', 'deadline_s', 'quoted_p50_s', 'quoted_p90_s']) {
    assert.ok(ALLOWED_FIELDS.has(field));
  }
});

test('seconds parses the units, otherwise null', () => {
  assert.equal(seconds('15m'), 900);
  assert.equal(seconds('1h'), 3600);
  assert.equal(seconds('30s'), 30);
  assert.equal(seconds('2d'), 172800);
  assert.equal(seconds('45'), 45);              // bare number = seconds
  assert.equal(seconds(90), 90);
  assert.equal(seconds(undefined), null);
  assert.equal(seconds(null), null);
  assert.equal(seconds('gibberish'), null);     // unintelligible -> null, not a guess
});
