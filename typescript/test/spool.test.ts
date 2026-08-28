/**
 * The spool: measurements are not lost because the network was down.
 *
 * A measurement is at its most interesting exactly when things are
 * struggling, so that is also exactly where a client without a spool loses
 * what you would have wanted to know.
 */
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import { test } from 'node:test';

import { Batchwatch } from '../src/index.ts';
import { Spool } from '../src/spool.ts';
import { FakeServer, lines, closedPort, tempPath } from './helper.ts';

test('the measurement lands on disk when the server is down', async () => {
  const path = tempPath();
  const bw = new Batchwatch({
    baseUrl: await closedPort(), token: 'tk_test', timeoutMs: 500, spool: path,
  });
  const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
  t.done({ outputTokens: 4519 });
  await bw.flush();

  const records = lines(path);
  assert.equal(records.length, 1);
  const p = records[0]!;
  // The whole measurement must be there - otherwise /v1/calls/complete
  // cannot accept it later.
  assert.equal(p['model'], 'gpt-5.6-sol');
  assert.equal(p['provider'], 'openai');
  assert.equal(p['mode'], 'batch');
  assert.equal(p['input_tokens'], 9720);
  assert.equal(p['output_tokens'], 4519);
  assert.equal(p['status'], 'completed');
  assert.ok(String(p['started_at']).endsWith('Z'));
  assert.ok(String(p['ended_at']).endsWith('Z'));
});

test('what was spooled is sent later', async () => {
  const path = tempPath();
  const down = new Batchwatch({
    baseUrl: await closedPort(), token: 'tk_test', timeoutMs: 500, spool: path,
  });
  for (let i = 0; i < 3; i++) {
    const t = down.track('gpt-5.6-sol', { inputTokens: 100 });
    t.done({ outputTokens: 40 });
  }
  await down.flush();
  assert.equal(lines(path).length, 3);

  const s = await FakeServer.start();
  try {
    const up = new Batchwatch({
      baseUrl: s.url, token: 'tk_test', timeoutMs: 2000, spool: path,
    });
    assert.equal(await up.flushSpool(), 3);

    const calls = s.callsTo('/v1/calls/complete', 'POST');
    assert.equal(calls.length, 1);
    assert.equal((calls[0]!.body as unknown[]).length, 3);
    assert.equal(calls[0]!.headers['authorization'], 'Bearer tk_test');
    assert.ok(!fs.existsSync(path));
    assert.ok(!fs.existsSync(path + '.pending'));
  } finally {
    await s.close_();
  }
});

test('a failed send loses nothing', async () => {
  const path = tempPath();
  const s = new Spool(path);
  await s.append({ model: 'm', input_tokens: 1 });
  await s.append({ model: 'm', input_tokens: 2 });

  const bw = new Batchwatch({
    baseUrl: await closedPort(), token: 'tk_test', timeoutMs: 500, spool: path,
  });
  assert.equal(await bw.flushSpool(), 0);
  assert.equal(lines(path + '.pending').length, 2);
  // ... and the next attempt takes them along again.
  assert.equal(await new Spool(path).size(), 2);
});

test('without a token nothing is spooled', async () => {
  // /v1/calls/complete requires a key. A file we can never send is not data
  // protection, it is a disk leak - so we leave it be.
  const path = tempPath();
  const bw = new Batchwatch({ baseUrl: await closedPort(), timeoutMs: 500, spool: path });
  assert.equal(bw.spool, null);
  const t = bw.track('gpt-5.6-sol', { inputTokens: 10 });
  t.done({ outputTokens: 5 });
  await bw.flush();
  assert.ok(!fs.existsSync(path));
});

test('the spool can be turned off', async () => {
  const bw = new Batchwatch({
    baseUrl: await closedPort(), token: 'tk_test', timeoutMs: 500, spool: null,
  });
  assert.equal(bw.spool, null);
  assert.equal(await bw.flushSpool(), 0);
});

test('the spool has a cap', async () => {
  // A week-long outage must not fill up the user's disk.
  const path = tempPath();
  const s = new Spool(path, 100);
  assert.equal(await s.append({ model: 'm'.repeat(150) }), true);
  assert.equal(await s.append({ model: 'one more' }), false);
  assert.equal(lines(path).length, 1);
});

test('a half line after a crash does not cost the rest', async () => {
  const path = tempPath();
  const s = new Spool(path);
  await s.append({ model: 'a' });
  fs.appendFileSync(path, '{"model": "b", "inp');       // crash mid-line
  await s.append({ model: 'c' });
  const records = await s.take();
  assert.deepEqual(records.map((p) => p['model']), ['a', 'c']);
});

test('concurrent completions do not lose measurements', async () => {
  /* The same regression test as in the Python client, where the bug was:
   * "find the end of the file, write" is not atomic. Here the write is
   * synchronous and cannot be interrupted, but the test must catch it if
   * someone later makes it asynchronous. */
  const path = tempPath();
  const s = new Spool(path);
  await Promise.all(
    Array.from({ length: 40 }, (_, i) => s.append({ model: 'gpt-5.6-sol', input_tokens: i })),
  );
  const records = lines(path);
  assert.equal(records.length, 40);
  assert.deepEqual(
    records.map((p) => p['input_tokens']).sort((a, b) => Number(a) - Number(b)),
    Array.from({ length: 40 }, (_, i) => i),
  );
});

test('drains itself when the network comes back', async () => {
  /* The user who never calls flushSpool must also get their data out. We
   * try right after a successful call - because then we KNOW the network is
   * up. */
  const path = tempPath();
  const s = new Spool(path);
  await s.append({
    provider: 'openai', model: 'gpt-5.6-sol', mode: 'batch', input_tokens: 100,
    output_tokens: null, status: 'completed',
    started_at: '2026-08-25T10:00:00Z', ended_at: '2026-08-25T10:04:00Z',
  });

  const srv = await FakeServer.start();
  try {
    const bw = new Batchwatch({
      baseUrl: srv.url, token: 'tk_test', timeoutMs: 2000, spool: path,
    });
    const t = bw.track('gpt-5.6-sol', { inputTokens: 10 });
    t.done({ outputTokens: 5 });
    await bw.flush();

    assert.ok(srv.callsTo('/v1/calls/complete', 'POST').length > 0,
      'the spool did not drain itself');
    assert.ok(!fs.existsSync(path));
  } finally {
    await srv.close_();
  }
});
