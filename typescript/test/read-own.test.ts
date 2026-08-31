/**
 * Reading back the caller's OWN contributions from the client.
 *
 * `GET /v1/calls/mine` and `GET /v1/keys/current` are both per-key routes:
 * they carry the caller's Bearer token, and with no key there is no one whose
 * calls to read. So - exactly like the subscription methods - they do NOT
 * fail open like the measurement path: with no key they throw a clear error
 * and never touch the network. The server's row comes back verbatim.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Batchwatch, BatchwatchAuthError } from '../src/index.ts';
import { FakeServer } from './helper.ts';

/* The server's reply shapes, taken verbatim from the documented contract.
 * /v1/calls/mine returns { label, count, next, calls, note } with a full
 * measurement row per entry; /v1/keys/current returns the tier/quota row. */
const MINE_ROW = {
  label: 'prod-pipeline',
  count: 2,
  next: '/v1/calls/mine?after=1787666964&limit=2',
  calls: [
    {
      id: 'c_0000000000000000000000001', mode: 'batch', provider: 'openai',
      model: 'gpt-5.6-sol', endpoint: null, requests: 1,
      input_tokens: 9720, output_tokens: 512,
      started_client: '2026-08-01T00:00:00Z', ended_client: '2026-08-01T00:05:00Z',
      started_server: 1787666900, ended_server: 1787667200,
      status: 'completed', ttfb_ms: null, region: 'us', source: 'client',
      excluded: false, clock_skew_s: 0, provider_job_id: null,
      started_at: '2026-08-01T00:00:00Z', ended_at: '2026-08-01T00:05:00Z',
      duration_s: 300,
    },
    {
      id: 'c_0000000000000000000000002', mode: 'batch', provider: 'openai',
      model: 'gpt-5.6-sol', endpoint: null, requests: 1,
      input_tokens: 4000, output_tokens: null,
      started_client: '2026-08-01T01:00:00Z', ended_client: '2026-08-01T01:10:00Z',
      started_server: 1787666964, ended_server: 1787667564,
      status: 'completed', ttfb_ms: null, region: 'us', source: 'client',
      excluded: false, clock_skew_s: 0, provider_job_id: null,
      started_at: '2026-08-01T01:00:00Z', ended_at: '2026-08-01T01:10:00Z',
      duration_s: 600,
    },
  ],
  note: 'your own contributed measurements; there is no per-id route',
};

const KEY_ROW = {
  label: 'prod-pipeline', tier: 'contributor', contributing: true,
  recent_measurements: 42, required: 10, window_days: 7, delayed_by_s: 0,
  live: true,
  quota: { calls_used: 42, calls_limit: 1000, calls_left: 958, window: '1h' },
};

test('myCalls() GETs /v1/calls/mine and returns the row verbatim', async () => {
  const s = await FakeServer.start();
  try {
    s.replies['/v1/calls/mine'] = MINE_ROW;
    const bw = new Batchwatch({ baseUrl: s.url, token: 'tk_test', timeoutMs: 2000, spool: null });
    const r = await bw.myCalls();

    // The row comes back untouched - keys are never renamed.
    assert.deepEqual(r, MINE_ROW);

    const calls = s.callsTo('/v1/calls/mine', 'GET');
    assert.equal(calls.length, 1, 'exactly one GET was not sent');
    assert.equal(calls[0]!.path, '/v1/calls/mine');
    assert.equal(calls[0]!.headers['authorization'], 'Bearer tk_test');
  } finally {
    await s.close_();
  }
});

test('myCalls() turns after/limit into query params, and omits them otherwise', async () => {
  const s = await FakeServer.start();
  try {
    s.replies['/v1/calls/mine'] = MINE_ROW;
    const bw = new Batchwatch({ baseUrl: s.url, token: 'tk_test', timeoutMs: 2000, spool: null });

    // No opts - no query string at all.
    await bw.myCalls();
    // Both opts present - both become query params.
    await bw.myCalls({ after: 1787666964, limit: 2 });

    const calls = s.callsTo('/v1/calls/mine', 'GET');
    assert.equal(calls.length, 2);
    assert.equal(calls[0]!.path, '/v1/calls/mine');
    assert.equal(calls[1]!.path, '/v1/calls/mine?after=1787666964&limit=2');
  } finally {
    await s.close_();
  }
});

test('keyStatus() GETs /v1/keys/current and returns the row verbatim', async () => {
  const s = await FakeServer.start();
  try {
    s.replies['/v1/keys/current'] = KEY_ROW;
    const bw = new Batchwatch({ baseUrl: s.url, token: 'tk_test', timeoutMs: 2000, spool: null });
    const r = await bw.keyStatus();

    assert.deepEqual(r, KEY_ROW);

    const calls = s.callsTo('/v1/keys/current', 'GET');
    assert.equal(calls.length, 1, 'exactly one GET was not sent');
    assert.equal(calls[0]!.path, '/v1/keys/current');
    assert.equal(calls[0]!.headers['authorization'], 'Bearer tk_test');
  } finally {
    await s.close_();
  }
});

test('without a token both reject and nothing is called', async () => {
  // No silent no-op: reading your own calls is an authed action, so with no
  // key we say it out loud rather than returning an empty answer.
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null }); // no token
    assert.equal(bw.token, null);

    await assert.rejects(() => bw.myCalls(), BatchwatchAuthError);
    await assert.rejects(() => bw.myCalls({ after: 1, limit: 2 }), BatchwatchAuthError);
    await assert.rejects(() => bw.keyStatus(), BatchwatchAuthError);

    // The error came before the call - the network was never reached.
    assert.equal(s.calls.length, 0);
  } finally {
    await s.close_();
  }
});
