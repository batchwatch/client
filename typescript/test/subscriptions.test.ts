/**
 * Abonnement paa udfaldsvarsling fra klienten.
 *
 * Serverruten er pr. noegle: alle tre kald baerer kalderens Bearer-token, og
 * uden en noegle er der ingen at binde abonnementet til. Derfor fejler DE HER
 * metoder IKKE aabent som maalings-vejen - de kaster en klar fejl, saa en
 * bruger der tror han abonnerede ikke tavst stod uden.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Batchwatch, BatchwatchAuthError } from '../src/index.ts';
import { FalskServer } from './helper.ts';

/* Serverens svar-former, taget ordret fra den dokumenterede kontrakt
 * paa /v1/subscriptions (se /docs/alerts): POST returnerer den oprettede
 * raekke (med klartekst-secret KUN naar serveren selv fandt paa den),
 * GET pakker listen i {"subscriptions": [...]}, DELETE svarer
 * {id, revoked}. */
const GENERERET_SECRET = 'whsec_serveren_fandt_paa_den_her_een_gang';

test('subscribe() POSTer stien og kroppen og returnerer raekken', async () => {
  const s = await FalskServer.start();
  try {
    s.svar['/v1/subscriptions'] = {
      id: 5, channel: 'webhook', target: 'https://eksempel.dk/hook',
      providers: ['openai'], models: null, min_severity: 'severe',
      created_at: 111, has_secret: true,
      secret: GENERERET_SECRET,
      secret_note: 'gemmes krypteret; vises kun her og aldrig igen',
    };
    s.status['/v1/subscriptions'] = 201;
    const bw = new Batchwatch({ baseUrl: s.url, token: 'tk_test', timeoutMs: 2000, spool: null });
    const r = await bw.subscribe({
      channel: 'webhook', target: 'https://eksempel.dk/hook',
      providers: 'openai', minSeverity: 'severe',
    });

    // Vi fik raekken tilbage - inkl. engangs-hemmeligheden serveren genererede.
    assert.equal(r?.['id'], 5);
    assert.equal(r?.['secret'], GENERERET_SECRET);

    const kald = s.kaldTil('/v1/subscriptions', 'POST');
    assert.equal(kald.length, 1, 'der blev ikke POSTet praecis eet abonnement');
    assert.equal(kald[0]!.path, '/v1/subscriptions');
    assert.equal(kald[0]!.headers['authorization'], 'Bearer tk_test');
    // Kroppen bygges KUN af de felter der ikke er undefined; minSeverity
    // mappes til wire-feltet min_severity.
    assert.deepEqual(kald[0]!.body, {
      channel: 'webhook', target: 'https://eksempel.dk/hook',
      providers: 'openai', min_severity: 'severe',
    });
  } finally {
    await s.luk();
  }
});

test('subscribe() slack uden secret', async () => {
  const s = await FalskServer.start();
  try {
    s.svar['/v1/subscriptions'] = {
      id: 6, channel: 'slack', target: 'https://hooks.slack.com/x',
      providers: null, models: null, min_severity: null,
      created_at: 222, has_secret: false,
    };
    s.status['/v1/subscriptions'] = 201;
    const bw = new Batchwatch({ baseUrl: s.url, token: 'tk_test', timeoutMs: 2000, spool: null });
    const r = await bw.subscribe({ channel: 'slack', target: 'https://hooks.slack.com/x' });

    assert.equal(r?.['channel'], 'slack');
    assert.equal(r?.['has_secret'], false);
    // Slack faar aldrig en secret - og vi sender heller ikke feltet med.
    const kald = s.kaldTil('/v1/subscriptions', 'POST');
    assert.deepEqual(kald[0]!.body, {
      channel: 'slack', target: 'https://hooks.slack.com/x',
    });
    assert.ok(!('secret' in (r ?? {})));
  } finally {
    await s.luk();
  }
});

test('subscriptions() GETter listen (pakket ud)', async () => {
  const s = await FalskServer.start();
  try {
    s.svar['/v1/subscriptions'] = { subscriptions: [
      { id: 1, channel: 'webhook', target: 'https://a.dk/h',
        providers: null, models: null, min_severity: null,
        created_at: 1, last_ok_at: null, fail_streak: 0, has_secret: true },
      { id: 2, channel: 'slack', target: 'https://hooks.slack.com/y',
        providers: ['openai'], models: null, min_severity: 'degraded',
        created_at: 2, last_ok_at: 9, fail_streak: 0, has_secret: false },
    ] };
    const bw = new Batchwatch({ baseUrl: s.url, token: 'tk_test', timeoutMs: 2000, spool: null });
    const liste = await bw.subscriptions();

    // Metoden pakker { subscriptions: [...] } ud og giver selve listen tilbage.
    assert.ok(Array.isArray(liste));
    assert.deepEqual(liste.map((x) => x['id']), [1, 2]);

    const kald = s.kaldTil('/v1/subscriptions', 'GET');
    assert.equal(kald.length, 1);
    assert.equal(kald[0]!.headers['authorization'], 'Bearer tk_test');
  } finally {
    await s.luk();
  }
});

test('subscriptions() giver tom liste naar intet findes', async () => {
  const s = await FalskServer.start();
  try {
    s.svar['/v1/subscriptions'] = { subscriptions: [] };
    const bw = new Batchwatch({ baseUrl: s.url, token: 'tk_test', timeoutMs: 2000, spool: null });
    assert.deepEqual(await bw.subscriptions(), []);
  } finally {
    await s.luk();
  }
});

test('unsubscribe() DELETEr paa id', async () => {
  const s = await FalskServer.start();
  try {
    // Det specifikke praefiks foerst: svarFor matcher paa foerste startsWith.
    s.svar['/v1/subscriptions/7'] = { id: 7, revoked: true };
    const bw = new Batchwatch({ baseUrl: s.url, token: 'tk_test', timeoutMs: 2000, spool: null });
    const r = await bw.unsubscribe(7);

    assert.deepEqual(r, { id: 7, revoked: true });
    const kald = s.kaldTil('/v1/subscriptions/7', 'DELETE');
    assert.equal(kald.length, 1, 'der blev ikke sendt praecis eet DELETE');
    assert.equal(kald[0]!.path, '/v1/subscriptions/7');
    assert.equal(kald[0]!.headers['authorization'], 'Bearer tk_test');
  } finally {
    await s.luk();
  }
});

test('uden token kastes en klar fejl og der kaldes ikke', async () => {
  // Ingen tavs no-op: uden noegle er abonnementet en loegn, saa vi siger det.
  const s = await FalskServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null }); // ingen token
    assert.equal(bw.token, null);

    await assert.rejects(
      () => bw.subscribe({ channel: 'webhook', target: 'https://eksempel.dk/hook' }),
      BatchwatchAuthError,
    );
    await assert.rejects(() => bw.subscriptions(), BatchwatchAuthError);
    await assert.rejects(() => bw.unsubscribe(7), BatchwatchAuthError);

    // Og vi naaede aldrig netvaerket - fejlen faldt foer kaldet.
    assert.equal(s.kald.length, 0);
  } finally {
    await s.luk();
  }
});
