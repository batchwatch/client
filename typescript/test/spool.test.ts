/**
 * Spoolen: maalinger gaar ikke tabt fordi netvaerket var nede.
 *
 * Det er praecis naar det halter at maalingen er interessant, saa det er
 * ogsaa praecis der en klient uden spool taber det man ville have vidst.
 */
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import { test } from 'node:test';

import { Batchwatch } from '../src/index.ts';
import { Spool } from '../src/spool.ts';
import { FalskServer, linjer, lukketPort, tempSti } from './helper.ts';

test('maalingen lander paa disken naar serveren er nede', async () => {
  const sti = tempSti();
  const bw = new Batchwatch({
    baseUrl: await lukketPort(), token: 'tk_test', timeoutMs: 500, spool: sti,
  });
  const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
  t.done({ outputTokens: 4519 });
  await bw.flush();

  const poster = linjer(sti);
  assert.equal(poster.length, 1);
  const p = poster[0]!;
  // Hele maalingen skal vaere der - ellers kan /v1/calls/complete ikke tage
  // imod den senere.
  assert.equal(p['model'], 'gpt-5.6-sol');
  assert.equal(p['provider'], 'openai');
  assert.equal(p['mode'], 'batch');
  assert.equal(p['input_tokens'], 9720);
  assert.equal(p['output_tokens'], 4519);
  assert.equal(p['status'], 'completed');
  assert.ok(String(p['started_at']).endsWith('Z'));
  assert.ok(String(p['ended_at']).endsWith('Z'));
});

test('det spoolede bliver sendt senere', async () => {
  const sti = tempSti();
  const nede = new Batchwatch({
    baseUrl: await lukketPort(), token: 'tk_test', timeoutMs: 500, spool: sti,
  });
  for (let i = 0; i < 3; i++) {
    const t = nede.track('gpt-5.6-sol', { inputTokens: 100 });
    t.done({ outputTokens: 40 });
  }
  await nede.flush();
  assert.equal(linjer(sti).length, 3);

  const s = await FalskServer.start();
  try {
    const oppe = new Batchwatch({
      baseUrl: s.url, token: 'tk_test', timeoutMs: 2000, spool: sti,
    });
    assert.equal(await oppe.flushSpool(), 3);

    const kald = s.kaldTil('/v1/calls/complete', 'POST');
    assert.equal(kald.length, 1);
    assert.equal((kald[0]!.body as unknown[]).length, 3);
    assert.equal(kald[0]!.headers['authorization'], 'Bearer tk_test');
    assert.ok(!fs.existsSync(sti));
    assert.ok(!fs.existsSync(sti + '.pending'));
  } finally {
    await s.luk();
  }
});

test('fejlet afsendelse taber ikke noget', async () => {
  const sti = tempSti();
  const s = new Spool(sti);
  await s.append({ model: 'm', input_tokens: 1 });
  await s.append({ model: 'm', input_tokens: 2 });

  const bw = new Batchwatch({
    baseUrl: await lukketPort(), token: 'tk_test', timeoutMs: 500, spool: sti,
  });
  assert.equal(await bw.flushSpool(), 0);
  assert.equal(linjer(sti + '.pending').length, 2);
  // ... og naeste forsoeg tager dem med igen.
  assert.equal(await new Spool(sti).size(), 2);
});

test('uden token spooles der ikke', async () => {
  // /v1/calls/complete kraever en noegle. En fil vi aldrig kan sende er
  // ikke datasikring, det er en disklaek - saa lader vi den vaere.
  const sti = tempSti();
  const bw = new Batchwatch({ baseUrl: await lukketPort(), timeoutMs: 500, spool: sti });
  assert.equal(bw.spool, null);
  const t = bw.track('gpt-5.6-sol', { inputTokens: 10 });
  t.done({ outputTokens: 5 });
  await bw.flush();
  assert.ok(!fs.existsSync(sti));
});

test('spoolen kan slaas fra', async () => {
  const bw = new Batchwatch({
    baseUrl: await lukketPort(), token: 'tk_test', timeoutMs: 500, spool: null,
  });
  assert.equal(bw.spool, null);
  assert.equal(await bw.flushSpool(), 0);
});

test('spoolen har et loft', async () => {
  // En uges nedbrud maa ikke fylde brugerens disk.
  const sti = tempSti();
  const s = new Spool(sti, 100);
  assert.equal(await s.append({ model: 'm'.repeat(150) }), true);
  assert.equal(await s.append({ model: 'endnu en' }), false);
  assert.equal(linjer(sti).length, 1);
});

test('halv linje efter nedbrud koster ikke resten', async () => {
  const sti = tempSti();
  const s = new Spool(sti);
  await s.append({ model: 'a' });
  fs.appendFileSync(sti, '{"model": "b", "inp');       // nedbrud midt i
  await s.append({ model: 'c' });
  const poster = await s.take();
  assert.deepEqual(poster.map((p) => p['model']), ['a', 'c']);
});

test('samtidige afslutninger taber ikke maalinger', async () => {
  /* Samme regressionstest som i Python-klienten, hvor fejlen var der:
   * "find enden af filen, skriv" er ikke atomart. Her er skrivningen
   * synkron og kan ikke afbrydes, men testen skal fange det hvis nogen
   * senere goer den asynkron. */
  const sti = tempSti();
  const s = new Spool(sti);
  await Promise.all(
    Array.from({ length: 40 }, (_, i) => s.append({ model: 'gpt-5.6-sol', input_tokens: i })),
  );
  const poster = linjer(sti);
  assert.equal(poster.length, 40);
  assert.deepEqual(
    poster.map((p) => p['input_tokens']).sort((a, b) => Number(a) - Number(b)),
    Array.from({ length: 40 }, (_, i) => i),
  );
});

test('toemmes af sig selv naar netvaerket kommer tilbage', async () => {
  /* Den bruger der aldrig kalder flushSpool skal ogsaa faa sine data
   * afsted. Vi proever naar vi lige har haft et vellykket kald - saa VED
   * vi at netvaerket er oppe. */
  const sti = tempSti();
  const s = new Spool(sti);
  await s.append({
    provider: 'openai', model: 'gpt-5.6-sol', mode: 'batch', input_tokens: 100,
    output_tokens: null, status: 'completed',
    started_at: '2026-08-25T10:00:00Z', ended_at: '2026-08-25T10:04:00Z',
  });

  const srv = await FalskServer.start();
  try {
    const bw = new Batchwatch({
      baseUrl: srv.url, token: 'tk_test', timeoutMs: 2000, spool: sti,
    });
    const t = bw.track('gpt-5.6-sol', { inputTokens: 10 });
    t.done({ outputTokens: 5 });
    await bw.flush();

    assert.ok(srv.kaldTil('/v1/calls/complete', 'POST').length > 0,
      'spoolen blev ikke toemt af sig selv');
    assert.ok(!fs.existsSync(sti));
  } finally {
    await srv.luk();
  }
});
