/**
 * The idempotency key on submission (#30).
 *
 * WHAT IS TESTED: the dataset does not count the same job twice because a
 * client dies and replays its spool.
 *
 * The server dedups on an Idempotency-Key. The safeguard works ONLY if the
 * replay carries the SAME key as the first attempt. A fresh key per send
 * would give two different keys -> no dedup -> the bug is not fixed.
 * Therefore: (a) the key is SET on the write, and (b) it is the SAME when the
 * record is sent again from the spool.
 */
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import { test } from 'node:test';

import { Batchwatch, idemComplete, idemStart } from '../src/index.ts';
import { FakeServer, lines, closedPort, tempPath } from './helper.ts';

test('the start call carries an idempotency-key', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000 });
    const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
    t.done({ outputTokens: 4519 });
    await bw.flush();

    const start = s.callsTo('/v1/calls', 'POST');
    assert.ok(start.length, 'no POST /v1/calls');
    const key = start[start.length - 1]!.headers['idempotency-key'];
    assert.ok(key, 'the start call sent no idempotency-key');
    assert.ok(key!.startsWith('bw-start-'));
  } finally {
    await s.close_();
  }
});

test('the complete fallback carries a key', async () => {
  const s = await FakeServer.start();
  s.replies['/v1/calls'] = {};              // no "id" -> falls back to complete
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000 });
    const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
    t.done({ outputTokens: 4519 });
    await bw.flush();

    const complete = s.callsTo('/v1/calls/complete', 'POST');
    assert.ok(complete.length, 'no complete fallback');
    const key = complete[complete.length - 1]!.headers['idempotency-key'];
    assert.ok(key, 'the complete fallback sent no idempotency-key');
    assert.ok(key!.startsWith('bw-complete-'));
  } finally {
    await s.close_();
  }
});

test('a replay from the spool carries the SAME key', async () => {
  // The core of #30. A record sitting in the spool and sent twice must carry
  // the SAME key both times, otherwise the server does not dedup.
  const path = tempPath();
  const down = new Batchwatch({
    baseUrl: await closedPort(), token: 'tk_test', timeoutMs: 500, spool: path,
  });
  const t = down.track('gpt-5.6-sol', { inputTokens: 100 });
  t.done({ outputTokens: 40 });
  await down.flush();
  const records = lines(path);
  assert.equal(records.length, 1, 'the measurement did not reach the spool');

  const expected = idemComplete(records);
  assert.ok(expected && expected.startsWith('bw-complete-'));

  const srv = await FakeServer.start();
  try {
    const up = new Batchwatch({
      baseUrl: srv.url, token: 'tk_test', timeoutMs: 2000, spool: path,
    });
    assert.equal(await up.flushSpool(), 1);
    const calls1 = srv.callsTo('/v1/calls/complete', 'POST');
    const key1 = calls1[calls1.length - 1]!.headers['idempotency-key'];
    assert.equal(key1, expected);

    // ANOTHER client replays the SAME record: the key must be identical.
    const path2 = tempPath('spool2.jsonl');
    fs.writeFileSync(path2, JSON.stringify(records[0]) + '\n');
    const again = new Batchwatch({
      baseUrl: srv.url, token: 'tk_test', timeoutMs: 2000, spool: path2,
    });
    assert.equal(await again.flushSpool(), 1);
    const calls2 = srv.callsTo('/v1/calls/complete', 'POST');
    const key2 = calls2[calls2.length - 1]!.headers['idempotency-key'];
    assert.equal(key2, key1, '#30 not fixed: the replay used a different key');
  } finally {
    await srv.close_();
  }
});

test('the key is deterministic and honors the server contract', () => {
  const record = {
    provider: 'openai', model: 'gpt-5.6-sol', mode: 'batch',
    started_at: '2026-08-25T10:00:00Z', ended_at: '2026-08-25T10:04:00Z',
    status: 'completed',
  };
  assert.equal(idemStart(record), idemStart({ ...record }));
  assert.equal(idemComplete([record]), idemComplete([{ ...record }]));
  for (const k of [idemStart(record), idemComplete([record])!]) {
    assert.ok(k.length > 0 && k.length <= 255);
    // no control chars
    assert.ok(![...k].some((c) => c.charCodeAt(0) < 0x20 || c.charCodeAt(0) === 0x7f));
  }
});

test('two distinct measurements in one second get DIFFERENT start keys', () => {
  // Regression for the live 409 body_differs collision: started_at is
  // second-resolution, so two DISTINCT same-second measurements of the same
  // provider+model must NOT share a start key, or the server refuses the second
  // write and it is lost. Same key + different body is exactly what the server
  // rejects.
  const rec = (inputTokens: number) => ({
    provider: 'openai', model: 'gpt-5.6-sol', mode: 'batch',
    started_at: '2026-08-25T10:00:00Z', input_tokens: inputTokens,
  });

  const ka = idemStart(rec(100));
  const kb = idemStart(rec(999));
  assert.ok(ka.startsWith('bw-start-') && kb.startsWith('bw-start-'),
    `keys lost the readable prefix: ${ka} / ${kb}`);
  assert.notEqual(ka, kb,
    `two distinct same-second measurements shared a start key (${ka}) - `
    + 'the server would 409 the second and drop it');

  // An identical body still hashes to the same key (retry / replay dedup).
  assert.equal(idemStart(rec(100)), ka,
    'an identical body produced a different key - dedup would break');
});
