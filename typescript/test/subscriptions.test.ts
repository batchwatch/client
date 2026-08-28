/**
 * Subscription to outage alerts from the client.
 *
 * The server route is per-key: all three calls carry the caller's Bearer
 * token, and with no key there is no one to bind the subscription to. So
 * THESE methods do NOT fail open like the measurement path - they throw a
 * clear error, so a user who thinks they subscribed is not silently left
 * without.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Batchwatch, BatchwatchAuthError } from '../src/index.ts';
import { FakeServer } from './helper.ts';

/* The server's reply shapes, taken verbatim from the documented contract on
 * /v1/subscriptions (see /docs/alerts): POST returns the created row (with the
 * plaintext secret ONLY when the server made it up itself), GET wraps the list
 * in {"subscriptions": [...]}, DELETE answers {id, revoked}. */
const GENERATED_SECRET = 'whsec_the_server_made_this_up_once';

test('subscribe() POSTs the path and body and returns the row', async () => {
  const s = await FakeServer.start();
  try {
    s.replies['/v1/subscriptions'] = {
      id: 5, channel: 'webhook', target: 'https://example.com/hook',
      providers: ['openai'], models: null, min_severity: 'severe',
      created_at: 111, has_secret: true,
      secret: GENERATED_SECRET,
      secret_note: 'stored encrypted; shown only here and never again',
    };
    s.status['/v1/subscriptions'] = 201;
    const bw = new Batchwatch({ baseUrl: s.url, token: 'tk_test', timeoutMs: 2000, spool: null });
    const r = await bw.subscribe({
      channel: 'webhook', target: 'https://example.com/hook',
      providers: 'openai', minSeverity: 'severe',
    });

    // We got the row back - including the one-time secret the server generated.
    assert.equal(r?.['id'], 5);
    assert.equal(r?.['secret'], GENERATED_SECRET);

    const calls = s.callsTo('/v1/subscriptions', 'POST');
    assert.equal(calls.length, 1, 'exactly one subscription was not POSTed');
    assert.equal(calls[0]!.path, '/v1/subscriptions');
    assert.equal(calls[0]!.headers['authorization'], 'Bearer tk_test');
    // The body is built ONLY from the fields that are not undefined;
    // minSeverity maps to the wire field min_severity.
    assert.deepEqual(calls[0]!.body, {
      channel: 'webhook', target: 'https://example.com/hook',
      providers: 'openai', min_severity: 'severe',
    });
  } finally {
    await s.close_();
  }
});

test('subscribe() slack without secret', async () => {
  const s = await FakeServer.start();
  try {
    s.replies['/v1/subscriptions'] = {
      id: 6, channel: 'slack', target: 'https://hooks.slack.com/x',
      providers: null, models: null, min_severity: null,
      created_at: 222, has_secret: false,
    };
    s.status['/v1/subscriptions'] = 201;
    const bw = new Batchwatch({ baseUrl: s.url, token: 'tk_test', timeoutMs: 2000, spool: null });
    const r = await bw.subscribe({ channel: 'slack', target: 'https://hooks.slack.com/x' });

    assert.equal(r?.['channel'], 'slack');
    assert.equal(r?.['has_secret'], false);
    // Slack never gets a secret - and we do not send the field either.
    const calls = s.callsTo('/v1/subscriptions', 'POST');
    assert.deepEqual(calls[0]!.body, {
      channel: 'slack', target: 'https://hooks.slack.com/x',
    });
    assert.ok(!('secret' in (r ?? {})));
  } finally {
    await s.close_();
  }
});

test('subscriptions() GETs the list (unwrapped)', async () => {
  const s = await FakeServer.start();
  try {
    s.replies['/v1/subscriptions'] = { subscriptions: [
      { id: 1, channel: 'webhook', target: 'https://a.example/h',
        providers: null, models: null, min_severity: null,
        created_at: 1, last_ok_at: null, fail_streak: 0, has_secret: true },
      { id: 2, channel: 'slack', target: 'https://hooks.slack.com/y',
        providers: ['openai'], models: null, min_severity: 'degraded',
        created_at: 2, last_ok_at: 9, fail_streak: 0, has_secret: false },
    ] };
    const bw = new Batchwatch({ baseUrl: s.url, token: 'tk_test', timeoutMs: 2000, spool: null });
    const list = await bw.subscriptions();

    // The method unwraps { subscriptions: [...] } and returns the list itself.
    assert.ok(Array.isArray(list));
    assert.deepEqual(list.map((x) => x['id']), [1, 2]);

    const calls = s.callsTo('/v1/subscriptions', 'GET');
    assert.equal(calls.length, 1);
    assert.equal(calls[0]!.headers['authorization'], 'Bearer tk_test');
  } finally {
    await s.close_();
  }
});

test('subscriptions() gives an empty list when there are none', async () => {
  const s = await FakeServer.start();
  try {
    s.replies['/v1/subscriptions'] = { subscriptions: [] };
    const bw = new Batchwatch({ baseUrl: s.url, token: 'tk_test', timeoutMs: 2000, spool: null });
    assert.deepEqual(await bw.subscriptions(), []);
  } finally {
    await s.close_();
  }
});

test('unsubscribe() DELETEs by id', async () => {
  const s = await FakeServer.start();
  try {
    // The specific prefix first: replyFor matches on the first startsWith.
    s.replies['/v1/subscriptions/7'] = { id: 7, revoked: true };
    const bw = new Batchwatch({ baseUrl: s.url, token: 'tk_test', timeoutMs: 2000, spool: null });
    const r = await bw.unsubscribe(7);

    assert.deepEqual(r, { id: 7, revoked: true });
    const calls = s.callsTo('/v1/subscriptions/7', 'DELETE');
    assert.equal(calls.length, 1, 'exactly one DELETE was not sent');
    assert.equal(calls[0]!.path, '/v1/subscriptions/7');
    assert.equal(calls[0]!.headers['authorization'], 'Bearer tk_test');
  } finally {
    await s.close_();
  }
});

test('without a token a clear error is thrown and nothing is called', async () => {
  // No silent no-op: with no key the subscription is a lie, so we say it.
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null }); // no token
    assert.equal(bw.token, null);

    await assert.rejects(
      () => bw.subscribe({ channel: 'webhook', target: 'https://example.com/hook' }),
      BatchwatchAuthError,
    );
    await assert.rejects(() => bw.subscriptions(), BatchwatchAuthError);
    await assert.rejects(() => bw.unsubscribe(7), BatchwatchAuthError);

    // And we never reached the network - the error came before the call.
    assert.equal(s.calls.length, 0);
  } finally {
    await s.close_();
  }
});
