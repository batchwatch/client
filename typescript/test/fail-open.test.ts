/**
 * Det vigtigste krav: et batchwatch-udfald maa aldrig stoppe brugerens job.
 *
 * Testene koerer mod en port ingen lytter paa, og mod en socket der lytter
 * men aldrig svarer. Ingen af delene maa kunne maerkes af kalderen -
 * hverken som en undtagelse eller som en ventetid der betyder noget.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Batchwatch } from '../src/index.ts';
import { FalskServer, lukketPort, SortHul } from './helper.ts';

test('track() kaster ikke naar serveren er vaek', async () => {
  const bw = new Batchwatch({ baseUrl: await lukketPort(), timeoutMs: 500, spool: null });
  const t = bw.track('gpt-5.6-sol', { inputTokens: 10 });
  const resultat = 2 + 2;
  t.done({ outputTokens: 5 });
  await bw.flush();
  assert.equal(resultat, 4);
});

test('track() blokerer ikke naar serveren haenger', async () => {
  const hul = await SortHul.start();
  try {
    const bw = new Batchwatch({ baseUrl: hul.url, timeoutMs: 500, spool: null });
    const t0 = Date.now();
    const t = bw.track('gpt-5.6-sol', { inputTokens: 10 });
    t.done({ outputTokens: 5 });
    const brugt = Date.now() - t0;
    // Selve kaldene er synkrone og maa ikke koste noget: alt netvaerk
    // ligger i baggrunden.
    assert.ok(brugt < 200, `track()+done() tog ${brugt} ms`);
    await bw.flush();
  } finally {
    await hul.luk();
  }
});

test('brugerens egen undtagelse slipper igennem measure()', async () => {
  const bw = new Batchwatch({ baseUrl: await lukketPort(), timeoutMs: 500, spool: null });
  await assert.rejects(
    () => bw.measure('gpt-5.6-sol', { inputTokens: 10 }, async () => {
      throw new Error('kalderens egen fejl');
    }),
    /kalderens egen fejl/,
  );
  await bw.flush();
});

test('shouldBatch() giver kalderens fallback tilbage', async () => {
  const bw = new Batchwatch({ baseUrl: await lukketPort(), timeoutMs: 500, spool: null });
  assert.equal(await bw.shouldBatch('gpt-5.6-sol', { maxWait: '15m' }), false);
  assert.equal(await bw.shouldBatch('gpt-5.6-sol', { maxWait: '15m', fallback: true }), true);
});

test('shouldBatch() holder timeouten naar serveren haenger', async () => {
  const hul = await SortHul.start();
  try {
    const bw = new Batchwatch({ baseUrl: hul.url, timeoutMs: 500, spool: null });
    const t0 = Date.now();
    assert.equal(await bw.shouldBatch('gpt-5.6-sol'), false);
    const brugt = Date.now() - t0;
    assert.ok(brugt < 3000, `shouldBatch ventede ${brugt} ms paa en doed server`);
  } finally {
    await hul.luk();
  }
});

test('advice() og waitNow() returnerer null', async () => {
  const bw = new Batchwatch({ baseUrl: await lukketPort(), timeoutMs: 500, spool: null });
  assert.equal(await bw.advice('gpt-5.6-sol'), null);
  assert.equal(await bw.waitNow('gpt-5.6-sol'), null);
});

test('500 fra en server der ER der bliver ogsaa slugt', async () => {
  const s = await FalskServer.start();
  try {
    s.svar['/v1'] = { error: 'boom' };
    s.status['/v1'] = 500;
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 1000, spool: null });
    assert.equal(await bw.shouldBatch('gpt-5.6-sol'), false);
    const t = bw.track('gpt-5.6-sol', { inputTokens: 10 });
    t.done({ outputTokens: 5 });
    await bw.flush();
  } finally {
    await s.luk();
  }
});

test('enabled:false sender intet', async () => {
  const s = await FalskServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, enabled: false, spool: null });
    const t = bw.track('gpt-5.6-sol', { inputTokens: 10 });
    t.done({ outputTokens: 5 });
    await bw.flush();
    assert.equal(s.kald.length, 0);
  } finally {
    await s.luk();
  }
});

test('positiv kontrol: serveren bliver ellers kaldt', async () => {
  // Uden den her beviser testene ovenfor ingenting - en klient der aldrig
  // sender noget ville ogsaa bestaa dem alle sammen.
  const s = await FalskServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const t = bw.track('gpt-5.6-sol', { inputTokens: 10 });
    t.done({ outputTokens: 5 });
    await bw.flush();
    assert.ok(s.kaldTil('/v1/calls', 'POST').length > 0, 'ingen POST /v1/calls');
    assert.ok(s.kaldTil('/v1/calls/c_', 'PATCH').length > 0, 'ingen PATCH');
  } finally {
    await s.luk();
  }
});
