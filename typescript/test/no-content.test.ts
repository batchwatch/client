/**
 * Klienten sender tider og tokental. Aldrig prompt, aldrig svar.
 *
 * Og: output_tokens defaulter til null, ALDRIG 0. Nul er en maaling,
 * fravaer er ikke, og serveren prissaetter dem forskelligt med vilje -
 * output koster fem-seks gange saa meget som input, saa et default paa nul
 * giver en systematisk for lav besparelse uden at nogen kan se det.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Batchwatch, rens, TILLADTE_FELTER } from '../src/index.ts';
import { FalskServer, linjer, lukketPort, tempSti } from './helper.ts';

const HEMMELIG_PROMPT = 'SECRET-PROMPT-kundens-journal-cpr-0101781234';
const HEMMELIGT_SVAR = 'SECRET-COMPLETION-diagnosen-er-fortrolig';

test('ingen prompt eller svar forlader maskinen', async () => {
  const s = await FalskServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const prompt = HEMMELIG_PROMPT;            // brugerens data, i hans egen kode
    const svar = HEMMELIGT_SVAR;
    const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
    t.done({ outputTokens: svar.split('-').length });
    await bw.flush();

    const alt = s.altViModtog();
    assert.ok(!alt.includes(HEMMELIG_PROMPT));
    assert.ok(!alt.includes(HEMMELIGT_SVAR));
    assert.ok(!alt.includes(prompt));

    // Positiv kontrol: optageren VIRKER. Uden den her ville testen ovenfor
    // ogsaa bestaa hvis klienten slet ikke havde sendt noget.
    assert.ok(alt.includes('gpt-5.6-sol'));
    assert.ok(alt.includes('9720'));
  } finally {
    await s.luk();
  }
});

test('kroppen indeholder kun tilladte felter', async () => {
  const s = await FalskServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const t = bw.track('gpt-5.6-sol', {
      inputTokens: 9720, endpoint: '/v1/chat/completions',
    });
    t.done({ outputTokens: 4519 });
    await bw.flush();

    const kald = s.kaldTil('/v1/calls');
    assert.ok(kald.length > 0, 'klienten sendte ingenting - testen beviser intet');
    for (const k of kald) {
      for (const navn of Object.keys((k.body ?? {}) as object)) {
        assert.ok(TILLADTE_FELTER.has(navn), 'ukendt felt sendt: ' + navn);
      }
    }
  } finally {
    await s.luk();
  }
});

test('rens() smider alt udenfor listen vaek', () => {
  // Enhedstesten paa selve spaerren.
  assert.deepEqual(
    rens({
      model: 'm', prompt: HEMMELIG_PROMPT,
      messages: [{ content: HEMMELIGT_SVAR }], input_tokens: 5,
    }),
    { model: 'm', input_tokens: 5 },
  );
});

test('output_tokens er null og ikke nul naar de er ukendte', async () => {
  const s = await FalskServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
    t.done();                                   // vi kender dem ikke
    await bw.flush();

    const patch = s.kaldTil('/v1/calls/c_', 'PATCH');
    assert.ok(patch.length > 0, 'ingen PATCH - saa er der ikke noget at bevise');
    const krop = patch[patch.length - 1]!.body as Record<string, unknown>;
    assert.ok('output_tokens' in krop, 'feltet blev helt udeladt');
    assert.equal(krop['output_tokens'], null);
  } finally {
    await s.luk();
  }
});

test('output_tokens 0 bliver sendt som 0', async () => {
  // Nul er et gyldigt maalt tal. Vi maa ikke lave det om til fravaer.
  const s = await FalskServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
    t.done({ outputTokens: 0 });
    await bw.flush();
    const patch = s.kaldTil('/v1/calls/c_', 'PATCH');
    const krop = patch[patch.length - 1]!.body as Record<string, unknown>;
    assert.equal(krop['output_tokens'], 0);
  } finally {
    await s.luk();
  }
});

test('advice() udelader output_tokens naar de ikke er oplyst', async () => {
  const s = await FalskServer.start();
  try {
    s.svar['/v1/should-i-batch'] = { verdict: 'run_batch' };
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    assert.equal(await bw.shouldBatch('gpt-5.6-sol', { maxWait: '15m' }), true);
    const sti = s.kaldTil('/v1/should-i-batch').pop()!.path;
    assert.ok(!sti.includes('output_tokens'));
    assert.ok(sti.includes('max_wait=15m'));

    // Positiv kontrol paa selve query-bygningen.
    await bw.advice('gpt-5.6-sol', { outputTokens: 4519 });
    assert.ok(s.kaldTil('/v1/should-i-batch').pop()!.path.includes('output_tokens=4519'));
  } finally {
    await s.luk();
  }
});

test('en spoolet maaling har ogsaa null paa disken', async () => {
  const sti = tempSti();
  const bw = new Batchwatch({
    baseUrl: await lukketPort(), token: 'tk_test', timeoutMs: 500, spool: sti,
  });
  const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
  t.done();
  await bw.flush();

  const poster = linjer(sti);
  assert.equal(poster.length, 1);
  assert.equal(poster[0]!['output_tokens'], null);
  assert.ok('output_tokens' in poster[0]!);
});
