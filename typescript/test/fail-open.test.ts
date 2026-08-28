/**
 * The most important requirement: a batchwatch outage must never stop the
 * user's job.
 *
 * The tests run against a port nobody listens on, and against a socket that
 * listens but never answers. Neither must be noticeable to the caller -
 * neither as an exception nor as a wait that matters.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Batchwatch } from '../src/index.ts';
import { FakeServer, closedPort, BlackHole } from './helper.ts';

test('track() does not throw when the server is gone', async () => {
  const bw = new Batchwatch({ baseUrl: await closedPort(), timeoutMs: 500, spool: null });
  const t = bw.track('gpt-5.6-sol', { inputTokens: 10 });
  const result = 2 + 2;
  t.done({ outputTokens: 5 });
  await bw.flush();
  assert.equal(result, 4);
});

test('track() does not block when the server hangs', async () => {
  const hole = await BlackHole.start();
  try {
    const bw = new Batchwatch({ baseUrl: hole.url, timeoutMs: 500, spool: null });
    const t0 = Date.now();
    const t = bw.track('gpt-5.6-sol', { inputTokens: 10 });
    t.done({ outputTokens: 5 });
    const elapsed = Date.now() - t0;
    // The calls themselves are synchronous and must cost nothing: all the
    // network work happens in the background.
    assert.ok(elapsed < 200, `track()+done() took ${elapsed} ms`);
    await bw.flush();
  } finally {
    await hole.close_();
  }
});

test('the caller\'s own exception passes through measure()', async () => {
  const bw = new Batchwatch({ baseUrl: await closedPort(), timeoutMs: 500, spool: null });
  await assert.rejects(
    () => bw.measure('gpt-5.6-sol', { inputTokens: 10 }, async () => {
      throw new Error('the caller\'s own error');
    }),
    /the caller's own error/,
  );
  await bw.flush();
});

test('shouldBatch() returns the caller\'s fallback', async () => {
  const bw = new Batchwatch({ baseUrl: await closedPort(), timeoutMs: 500, spool: null });
  assert.equal(await bw.shouldBatch('gpt-5.6-sol', { maxWait: '15m' }), false);
  assert.equal(await bw.shouldBatch('gpt-5.6-sol', { maxWait: '15m', fallback: true }), true);
});

test('shouldBatch() holds the timeout when the server hangs', async () => {
  const hole = await BlackHole.start();
  try {
    const bw = new Batchwatch({ baseUrl: hole.url, timeoutMs: 500, spool: null });
    const t0 = Date.now();
    assert.equal(await bw.shouldBatch('gpt-5.6-sol'), false);
    const elapsed = Date.now() - t0;
    assert.ok(elapsed < 3000, `shouldBatch waited ${elapsed} ms on a dead server`);
  } finally {
    await hole.close_();
  }
});

test('advice() and waitNow() return null', async () => {
  const bw = new Batchwatch({ baseUrl: await closedPort(), timeoutMs: 500, spool: null });
  assert.equal(await bw.advice('gpt-5.6-sol'), null);
  assert.equal(await bw.waitNow('gpt-5.6-sol'), null);
});

test('a 500 from a server that IS there is also swallowed', async () => {
  const s = await FakeServer.start();
  try {
    s.replies['/v1'] = { error: 'boom' };
    s.status['/v1'] = 500;
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 1000, spool: null });
    assert.equal(await bw.shouldBatch('gpt-5.6-sol'), false);
    const t = bw.track('gpt-5.6-sol', { inputTokens: 10 });
    t.done({ outputTokens: 5 });
    await bw.flush();
  } finally {
    await s.close_();
  }
});

test('enabled:false sends nothing', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, enabled: false, spool: null });
    const t = bw.track('gpt-5.6-sol', { inputTokens: 10 });
    t.done({ outputTokens: 5 });
    await bw.flush();
    assert.equal(s.calls.length, 0);
  } finally {
    await s.close_();
  }
});

test('positive control: the server does otherwise get called', async () => {
  // Without this the tests above prove nothing - a client that never sends
  // anything would also pass all of them.
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const t = bw.track('gpt-5.6-sol', { inputTokens: 10 });
    t.done({ outputTokens: 5 });
    await bw.flush();
    assert.ok(s.callsTo('/v1/calls', 'POST').length > 0, 'no POST /v1/calls');
    assert.ok(s.callsTo('/v1/calls/c_', 'PATCH').length > 0, 'no PATCH');
  } finally {
    await s.close_();
  }
});
