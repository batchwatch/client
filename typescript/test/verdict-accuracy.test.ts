/**
 * Udfaldsmaaling (#101): raadet vi gav haeftes paa den senere afslutning.
 *
 * Saa serveren senere kan vise "vores p90 holdt X % af tiden", skal klienten
 * huske hvad den anbefalede - og haefte det paa afslutningen af det SAMME
 * job. Korrelationen er en dokumenteret tilnaermelse: seneste-raad-pr-model.
 *
 * Ingen ny PII: kun modellen, tiderne vi allerede sender, og de tal vi selv
 * fik tilbage fra serveren. Har vi intet raad, haefter vi ingenting - og slet
 * ikke et opfundet nul.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Batchwatch, sekunder, TILLADTE_FELTER } from '../src/index.ts';
import { FalskServer } from './helper.ts';
import type { Kald } from './helper.ts';

// should-i-batch-svar med rigtige percentiler, saa der er noget at citere.
// verdict=run_batch -> shouldBatch giver true.
const SVAR = { verdict: 'run_batch', p50_s: 1234, p90_s: 5678, p95_s: 9000 };

function afslut(s: FalskServer, felt = '/v1/calls/c_', metode = 'PATCH'): Record<string, unknown> {
  const kald: Kald[] = s.kaldTil(felt, metode);
  assert.ok(kald.length, 'ingen afslutning fanget - saa beviser testen intet');
  return kald[kald.length - 1]!.body as Record<string, unknown>;
}

test('afslutning baerer raadet efter shouldBatch', async () => {
  const s = await FalskServer.start();
  try {
    s.svar['/v1/should-i-batch'] = SVAR;
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });

    assert.equal(await bw.shouldBatch('gpt-5.6-sol', { maxWait: '15m' }), true);

    const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
    t.done({ outputTokens: 4519 });
    await bw.flush();

    const krop = afslut(s);
    assert.equal(krop['acted_verdict'], true);
    assert.equal(krop['deadline_s'], 900);       // 15m -> 900 sekunder
    assert.equal(krop['quoted_p90_s'], 5678);
    assert.equal(krop['quoted_p50_s'], 1234);    // valgfri, men vi sender den
  } finally {
    await s.luk();
  }
});

test('afslutning uden forudgaaende raad baerer ingenting', async () => {
  const s = await FalskServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });

    // Intet shouldBatch-kald for denne model foerst.
    const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
    t.done({ outputTokens: 4519 });
    await bw.flush();

    const krop = afslut(s);
    for (const felt of ['acted_verdict', 'deadline_s', 'quoted_p50_s', 'quoted_p90_s']) {
      assert.ok(!(felt in krop), `haeftede ${felt} uden noget raad`);
    }
  } finally {
    await s.luk();
  }
});

test('raadet er pr model', async () => {
  const s = await FalskServer.start();
  try {
    s.svar['/v1/should-i-batch'] = SVAR;
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });

    await bw.shouldBatch('gpt-5.6-sol', { maxWait: '15m' });

    // Afslut en HELT anden model - den har intet raad.
    const t = bw.track('claude-4-haiku', { inputTokens: 100 });
    t.done({ outputTokens: 50 });
    await bw.flush();

    const krop = afslut(s);
    assert.ok(!('acted_verdict' in krop), 'raadet laekkede paa tvaers af modeller');
  } finally {
    await s.luk();
  }
});

test('run_sync giver acted_verdict false', async () => {
  const s = await FalskServer.start();
  try {
    s.svar['/v1/should-i-batch'] = { verdict: 'run_sync', p50_s: 12, p90_s: 34 };
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });

    assert.equal(await bw.shouldBatch('gpt-5.6-sol', { maxWait: '5m' }), false);

    const t = bw.track('gpt-5.6-sol', { inputTokens: 10 });
    t.done({ outputTokens: 5 });
    await bw.flush();

    const krop = afslut(s);
    assert.equal(krop['acted_verdict'], false);
    assert.equal(krop['deadline_s'], 300);
    assert.equal(krop['quoted_p90_s'], 34);
  } finally {
    await s.luk();
  }
});

test('manglende percentil udelades, opfindes ikke', async () => {
  const s = await FalskServer.start();
  try {
    s.svar['/v1/should-i-batch'] = { verdict: 'run_batch', p50_s: 7 };
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });

    await bw.shouldBatch('gpt-5.6-sol', { maxWait: '15m' });
    const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
    t.done({ outputTokens: 4519 });
    await bw.flush();

    const krop = afslut(s);
    assert.equal(krop['acted_verdict'], true);
    assert.equal(krop['quoted_p50_s'], 7);
    assert.ok(!('quoted_p90_s' in krop), 'opfandt en manglende p90');
  } finally {
    await s.luk();
  }
});

test('raadfelterne er paa tilladelseslisten', () => {
  for (const felt of ['acted_verdict', 'deadline_s', 'quoted_p50_s', 'quoted_p90_s']) {
    assert.ok(TILLADTE_FELTER.has(felt));
  }
});

test('sekunder tyder enhederne, ellers null', () => {
  assert.equal(sekunder('15m'), 900);
  assert.equal(sekunder('1h'), 3600);
  assert.equal(sekunder('30s'), 30);
  assert.equal(sekunder('2d'), 172800);
  assert.equal(sekunder('45'), 45);              // blankt tal = sekunder
  assert.equal(sekunder(90), 90);
  assert.equal(sekunder(undefined), null);
  assert.equal(sekunder(null), null);
  assert.equal(sekunder('vroevl'), null);        // uforstaaeligt -> null, ikke gaet
});
