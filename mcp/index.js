#!/usr/bin/env node
/*
 * batchwatch — MCP server.
 *
 * The point: when an agent (Claude, Cursor, Cline ...) has a job and must
 * decide "batch or synchronous?", it should be able to ASK batchwatch instead
 * of guessing. We expose the existing READ routes as MCP tools. The server
 * makes no decision and invents no numbers: it forwards the provider's answer
 * verbatim, with the n, the confidence, the why, the basis and the freshness
 * the API already carries.
 *
 * GROUND RULE (same as the rest of the project): we never fabricate data. If
 * the API is down or slow, the caller gets an ERROR — never a number.
 *
 * Deliberate boundary: there are tools ONLY for routes the batchwatch API
 * actually serves. KRAVSPEC names /v1/tradeoff as the product's sharpest
 * feature, but that route is not built yet — so there is no tradeoff tool
 * here either. A tool for a route that does not answer would be exactly the
 * kind of fabricated capability we do not ship.
 *
 * No build step (cf. ARCHITECTURE.md §2): plain ESM, runs on `node`.
 */

import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import {
  ListToolsRequestSchema,
  CallToolRequestSchema,
} from '@modelcontextprotocol/sdk/types.js';

const BASE = (process.env.BATCHWATCH_URL || 'https://batchwatch.dev').replace(/\/+$/, '');
const TOKEN = process.env.BATCHWATCH_TOKEN || null; // optional: without a key the data is delayed, not absent
const TIMEOUT_MS = Number(process.env.BATCHWATCH_TIMEOUT_MS || 8000);
const VERSION = '0.1.0';

/* One place to explain the whole product to the calling model, so it does not
 * present a p50 as an arrival time. Reused in the server info and in the
 * should_i_batch description. */
const PRODUCT_NOTE =
  'batchwatch measures how long jobs ACTUALLY wait in LLM providers\' async batch queues. ' +
  'It reports distributions and current conditions, never a point ETA — a personal history of ' +
  '3-minute medians once produced a 480-minute job, so "your job finishes at 14:32" is a lie the ' +
  'one time it matters. batchwatch does NOT decide for you: you pass your own max_wait and it says ' +
  'whether the queue currently honours it. Every answer carries n (how many measurements), a graded ' +
  'confidence with a plain-English why, a basis naming the evidence, and freshness (how old the newest ' +
  'measurement is). Without an API key the data is delayed, not absent. Absence is reported as absence, ' +
  'never as zero.';

/* -------------------------------------------------------------- HTTP core */

/* Build a query string. Omitted fields (null/undefined/"") are NOT sent —
 * and a numeric field that is not set is NEVER sent as 0 (the same rule the
 * server's /v1/should-i-batch route applies to input_tokens: "null, not 0" —
 * if the caller omits its tokens we do not know them, so no price should come
 * out). */
function qs(params) {
  const u = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v === null || v === undefined || v === '') continue;
    u.set(k, String(v));
  }
  const s = u.toString();
  return s ? '?' + s : '';
}

/* One GET call against the live API. Throws on failure — the caller (the tool
 * handler) turns that into an isError result. We NEVER return a fabricated
 * answer on failure. */
async function apiGet(path, params) {
  const url = BASE + path + qs(params || {});
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), TIMEOUT_MS);
  try {
    const headers = { 'user-agent': `batchwatch-mcp/${VERSION}`, accept: 'application/json' };
    if (TOKEN) headers.authorization = `Bearer ${TOKEN}`;
    const res = await fetch(url, { method: 'GET', headers, signal: ac.signal });
    const text = await res.text();
    if (!res.ok) {
      const err = new Error(`batchwatch ${res.status} on ${path}`);
      err.status = res.status;
      err.body = text;
      throw err;
    }
    return text; // verbatim pass-through — we do not reshape the provider's JSON
  } catch (e) {
    if (e.name === 'AbortError') {
      const err = new Error(`batchwatch timed out after ${TIMEOUT_MS}ms on ${path}`);
      err.status = 504;
      throw err;
    }
    throw e;
  } finally {
    clearTimeout(timer);
  }
}

/* ------------------------------------------------------------- the tools
 *
 * Each tool: one real batchwatch read route, faithfully wrapped. inputSchema is
 * plain JSON Schema (no zod dependency). The descriptions govern HOW the model
 * uses the answer — which is why they are explicit about distribution-not-ETA.
 */

const PROVIDER_ENUM = ['openai', 'anthropic', 'google', 'mistral'];

const TOOLS = [
  {
    name: 'should_i_batch',
    description:
      'The verdict: given a model and your own max_wait, does the batch queue currently honour it? ' +
      'Returns the batch p50/p90 wait, the sync comparison if known, the cost saving basis, and a graded ' +
      'confidence + why + freshness. It does not decide for you — it reports whether the queue fits YOUR ' +
      'tolerance. ' + PRODUCT_NOTE,
    inputSchema: {
      type: 'object',
      properties: {
        model: { type: 'string', description: 'Exact model name, e.g. "gpt-5.6-sol". Required.' },
        provider: { type: 'string', enum: PROVIDER_ENUM, default: 'openai', description: 'Defaults to openai.' },
        max_wait: { type: 'string', description: 'How long you can tolerate waiting, e.g. "15m", "2h", "24h". This is the whole question — send it.' },
        input_tokens: { type: 'integer', description: 'Optional. Prompt tokens, used to compute the cost saving. Omit if unknown — do NOT send 0.' },
        output_tokens: { type: 'integer', description: 'Optional. Completion tokens, or max_tokens as an upper bound.' },
        risk: { type: 'string', enum: ['p50', 'p90'], default: 'p90', description: 'Which percentile to judge against. p90 is the cautious planning number.' },
      },
      required: ['model'],
    },
    call: (a) => apiGet('/v1/should-i-batch', {
      provider: a.provider, model: a.model, max_wait: a.max_wait,
      input_tokens: a.input_tokens, output_tokens: a.output_tokens, risk: a.risk,
    }),
  },
  {
    name: 'estimate_batchtime',
    description:
      'How long is MY job likely to wait? Returns the batch-wait distribution (p50/p90) for the model, ' +
      'with n, confidence and freshness. A distribution, never a single ETA. ' + PRODUCT_NOTE,
    inputSchema: {
      type: 'object',
      properties: {
        model: { type: 'string', description: 'Exact model name. Required.' },
        provider: { type: 'string', enum: PROVIDER_ENUM, default: 'openai' },
        input_tokens: { type: 'integer', description: 'Optional. Omit if unknown — do not send 0.' },
        risk: { type: 'string', enum: ['p50', 'p90'], default: 'p90' },
      },
      required: ['model'],
    },
    call: (a) => apiGet('/v1/estimate-batchtime', {
      provider: a.provider, model: a.model, input_tokens: a.input_tokens, risk: a.risk,
    }),
  },
  {
    name: 'conditions',
    description:
      'Current queue conditions for a model right now vs its recent norm — "is it me or them?". ' +
      'Traffic report, not arrival time. Carries n, confidence, freshness. ' + PRODUCT_NOTE,
    inputSchema: {
      type: 'object',
      properties: {
        model: { type: 'string', description: 'Exact model name. Required.' },
        provider: { type: 'string', enum: PROVIDER_ENUM, default: 'openai' },
      },
      required: ['model'],
    },
    call: (a) => apiGet('/v1/conditions', { provider: a.provider, model: a.model }),
  },
  {
    name: 'distribution',
    description:
      'The full measured wait distribution for a model + mode over a window. The raw evidence behind ' +
      'the verdict. Returns absence as absence (never zero) when there is no data. ' + PRODUCT_NOTE,
    inputSchema: {
      type: 'object',
      properties: {
        model: { type: 'string', description: 'Exact model name. Required.' },
        provider: { type: 'string', enum: PROVIDER_ENUM, default: 'openai' },
        mode: { type: 'string', enum: ['batch', 'sync'], default: 'batch' },
        window: { type: 'string', description: 'Time window, e.g. "30d", "7d". Optional.' },
      },
      required: ['model'],
    },
    call: (a) => apiGet('/v1/distribution', {
      provider: a.provider, model: a.model, mode: a.mode, window: a.window,
    }),
  },
  {
    name: 'coverage',
    description:
      'Which provider+model combinations batchwatch currently has data for, and how answerable each is ' +
      '(n, contributors, confidence). Call this first if you are unsure whether a model is measured. ' + PRODUCT_NOTE,
    inputSchema: { type: 'object', properties: {} },
    call: () => apiGet('/v1/coverage', {}),
  },
  {
    name: 'wait',
    description:
      'The public "is the queue moving now?" reading for a model (delayed without a key). Lighter than ' +
      'should_i_batch — no max_wait judgement, just the current wait numbers with confidence + freshness. ' + PRODUCT_NOTE,
    inputSchema: {
      type: 'object',
      properties: {
        model: { type: 'string', description: 'Exact model name. Required.' },
        provider: { type: 'string', enum: PROVIDER_ENUM, default: 'openai' },
      },
      required: ['model'],
    },
    call: (a) => apiGet('/v1/wait', { provider: a.provider, model: a.model }),
  },
];

const TOOL_BY_NAME = new Map(TOOLS.map((t) => [t.name, t]));

/* --------------------------------------------------------------- the server */

const server = new Server(
  { name: 'batchwatch', version: VERSION },
  { capabilities: { tools: {} } },
);

server.setRequestHandler(ListToolsRequestSchema, async () => ({
  tools: TOOLS.map(({ name, description, inputSchema }) => ({ name, description, inputSchema })),
}));

server.setRequestHandler(CallToolRequestSchema, async (request) => {
  const { name, arguments: args } = request.params;
  const tool = TOOL_BY_NAME.get(name);
  if (!tool) {
    return { isError: true, content: [{ type: 'text', text: `unknown tool: ${name}` }] };
  }
  if (tool.inputSchema.required) {
    for (const req of tool.inputSchema.required) {
      if (args?.[req] === undefined || args?.[req] === null || args?.[req] === '') {
        return { isError: true, content: [{ type: 'text', text: `missing required argument: ${req}` }] };
      }
    }
  }
  try {
    const body = await tool.call(args || {});
    return { content: [{ type: 'text', text: body }] };
  } catch (e) {
    /* Errors are surfaced verbatim — we NEVER invent a number to "help".
     * The model must see that the source was unavailable, not a guess. */
    const parts = [`batchwatch API error: ${e.message}`];
    if (e.body) parts.push(`response body: ${String(e.body).slice(0, 500)}`);
    parts.push('No number is returned on error — batchwatch never fabricates data.');
    return { isError: true, content: [{ type: 'text', text: parts.join('\n') }] };
  }
});

async function main() {
  const transport = new StdioServerTransport();
  await server.connect(transport);
  // stdio: nothing on stdout (that is the protocol); a single line on stderr is fine.
  process.stderr.write(`batchwatch-mcp ${VERSION} on ${BASE}${TOKEN ? ' (keyed)' : ' (keyless — delayed data)'}\n`);
}

/* Only raise stdio when the file is RUN directly. When it is imported by a
 * test, main() must not start (or the test hangs on stdin). */
import { fileURLToPath } from 'node:url';
const isMain = process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1];
if (isMain) {
  main().catch((e) => {
    process.stderr.write(`batchwatch-mcp fatal: ${e.stack || e.message}\n`);
    process.exit(1);
  });
}

/* Exported for tests — the handler and the route lookup without raising stdio. */
export { TOOLS, TOOL_BY_NAME, apiGet, qs, server };
