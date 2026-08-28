/**
 * The client sends timestamps and token counts. Never the prompt, never the
 * response.
 *
 * And: output_tokens defaults to null, NEVER 0. Zero is a measurement,
 * absence is not, and the server prices them differently on purpose - output
 * costs five to six times as much as input, so a default of zero gives a
 * systematically too-low saving without anyone being able to see it.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Batchwatch, clean, ALLOWED_FIELDS } from '../src/index.ts';
import { FakeServer, lines, closedPort, tempPath } from './helper.ts';

const SECRET_PROMPT = 'SECRET-PROMPT-customer-record-ssn-0101781234';
const SECRET_REPLY = 'SECRET-COMPLETION-the-diagnosis-is-confidential';

test('no prompt or response leaves the machine', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const prompt = SECRET_PROMPT;              // the user's data, in their own code
    const reply = SECRET_REPLY;
    const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
    t.done({ outputTokens: reply.split('-').length });
    await bw.flush();

    const all = s.everythingWeReceived();
    assert.ok(!all.includes(SECRET_PROMPT));
    assert.ok(!all.includes(SECRET_REPLY));
    assert.ok(!all.includes(prompt));

    // Positive control: the recorder WORKS. Without this the test above
    // would also pass if the client had not sent anything at all.
    assert.ok(all.includes('gpt-5.6-sol'));
    assert.ok(all.includes('9720'));
  } finally {
    await s.close_();
  }
});

test('the body contains only allowed fields', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const t = bw.track('gpt-5.6-sol', {
      inputTokens: 9720, endpoint: '/v1/chat/completions',
    });
    t.done({ outputTokens: 4519 });
    await bw.flush();

    const calls = s.callsTo('/v1/calls');
    assert.ok(calls.length > 0, 'the client sent nothing - the test proves nothing');
    for (const k of calls) {
      for (const name of Object.keys((k.body ?? {}) as object)) {
        assert.ok(ALLOWED_FIELDS.has(name), 'unknown field sent: ' + name);
      }
    }
  } finally {
    await s.close_();
  }
});

test('clean() drops everything outside the list', () => {
  // The unit test on the gate itself.
  assert.deepEqual(
    clean({
      model: 'm', prompt: SECRET_PROMPT,
      messages: [{ content: SECRET_REPLY }], input_tokens: 5,
    }),
    { model: 'm', input_tokens: 5 },
  );
});

test('output_tokens is null and not zero when unknown', async () => {
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
    t.done();                                   // we do not know them
    await bw.flush();

    const patch = s.callsTo('/v1/calls/c_', 'PATCH');
    assert.ok(patch.length > 0, 'no PATCH - so there is nothing to prove');
    const body = patch[patch.length - 1]!.body as Record<string, unknown>;
    assert.ok('output_tokens' in body, 'the field was omitted entirely');
    assert.equal(body['output_tokens'], null);
  } finally {
    await s.close_();
  }
});

test('output_tokens 0 is sent as 0', async () => {
  // Zero is a valid measured value. We must not turn it into absence.
  const s = await FakeServer.start();
  try {
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
    t.done({ outputTokens: 0 });
    await bw.flush();
    const patch = s.callsTo('/v1/calls/c_', 'PATCH');
    const body = patch[patch.length - 1]!.body as Record<string, unknown>;
    assert.equal(body['output_tokens'], 0);
  } finally {
    await s.close_();
  }
});

test('advice() omits output_tokens when not provided', async () => {
  const s = await FakeServer.start();
  try {
    s.replies['/v1/should-i-batch'] = { verdict: 'run_batch' };
    const bw = new Batchwatch({ baseUrl: s.url, timeoutMs: 2000, spool: null });
    assert.equal(await bw.shouldBatch('gpt-5.6-sol', { maxWait: '15m' }), true);
    const path = s.callsTo('/v1/should-i-batch').pop()!.path;
    assert.ok(!path.includes('output_tokens'));
    assert.ok(path.includes('max_wait=15m'));

    // Positive control on the query building itself.
    await bw.advice('gpt-5.6-sol', { outputTokens: 4519 });
    assert.ok(s.callsTo('/v1/should-i-batch').pop()!.path.includes('output_tokens=4519'));
  } finally {
    await s.close_();
  }
});

test('a spooled measurement also has null on disk', async () => {
  const path = tempPath();
  const bw = new Batchwatch({
    baseUrl: await closedPort(), token: 'tk_test', timeoutMs: 500, spool: path,
  });
  const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
  t.done();
  await bw.flush();

  const records = lines(path);
  assert.equal(records.length, 1);
  assert.equal(records[0]!['output_tokens'], null);
  assert.ok('output_tokens' in records[0]!);
});
