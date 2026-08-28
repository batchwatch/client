/**
 * Shared test harness.
 *
 * The tests run against a REAL HTTP server on loopback rather than a stubbed
 * fetch. It is the network behaviour that must be proven, so the network
 * should be in it.
 *
 * Everything binds to port 0. Port numbers are shared with everything else on
 * the machine, and a fixed port would make the test flaky for reasons that
 * have nothing to do with batchwatch.
 */
import * as fs from 'node:fs';
import * as http from 'node:http';
import * as net from 'node:net';
import * as os from 'node:os';
import * as path from 'node:path';

export interface Call {
  method: string;
  path: string;
  headers: Record<string, string>;
  body: unknown;
  raw: string;
}

export class FakeServer {
  calls: Call[] = [];
  replies: Record<string, unknown> = {};
  status: Record<string, number> = {};
  url = '';
  private srv: http.Server;

  private constructor(srv: http.Server) {
    this.srv = srv;
  }

  static async start(): Promise<FakeServer> {
    let self!: FakeServer;
    const srv = http.createServer((req, res) => {
      // Uint8Array and not Buffer: @types/node and TS 5.9 disagree about
      // Buffer's generic parameter, and it is not our problem to solve.
      const chunks: Uint8Array[] = [];
      req.on('data', (d: Uint8Array) => chunks.push(d));
      req.on('end', () => {
        const raw = Buffer.concat(chunks).toString('utf8');
        let body: unknown = null;
        try {
          body = raw ? JSON.parse(raw) : null;
        } catch {
          body = null;
        }
        const headers: Record<string, string> = {};
        for (const [k, v] of Object.entries(req.headers)) {
          headers[k.toLowerCase()] = String(v);
        }
        self.calls.push({ method: req.method ?? '', path: req.url ?? '', headers, body, raw });

        const reqPath = (req.url ?? '').split('?')[0] ?? '';
        const [body_, code] = self.replyFor(reqPath, req.method ?? '', body);
        const data = JSON.stringify(body_);
        res.writeHead(code, { 'content-type': 'application/json' });
        res.end(data);
      });
    });
    await new Promise<void>((ok) => srv.listen(0, '127.0.0.1', ok));
    self = new FakeServer(srv);
    const addr = srv.address() as net.AddressInfo;
    self.url = `http://127.0.0.1:${addr.port}`;
    return self;
  }

  private replyFor(reqPath: string, method: string, body: unknown): [unknown, number] {
    for (const [prefix, body_] of Object.entries(this.replies)) {
      if (reqPath.startsWith(prefix)) return [body_, this.status[prefix] ?? 200];
    }
    if (reqPath.startsWith('/v1/calls/complete')) {
      const n = Array.isArray(body) ? body.length : 1;
      return [{ accepted: n, rejected: 0, ids: [], errors: [] }, 201];
    }
    if (reqPath === '/v1/calls' && method === 'POST') {
      return [{ id: 'c_test0000000000000001', recorded_at: 0 }, 201];
    }
    if (reqPath.startsWith('/v1/calls/')) {
      return [{ id: reqPath.split('/').pop(), duration_s: 1, status: 'completed' }, 200];
    }
    return [{ verdict: 'run_batch' }, 200];
  }

  callsTo(prefix: string, method?: string): Call[] {
    return this.calls.filter((k) => k.path.startsWith(prefix)
      && (method === undefined || k.method === method));
  }

  /** Everything we received: paths, headers and bodies, as one string. */
  everythingWeReceived(): string {
    return this.calls.map((k) => [k.path, JSON.stringify(k.headers), k.raw].join('\n')).join('\n');
  }

  async close_(): Promise<void> {
    /* fetch keeps the connection open (keep-alive), and close() waits for
     * the open connections to close on their own. Without this the test
     * hangs instead of failing - seen once, 120 seconds. */
    this.srv.closeAllConnections();
    await new Promise<void>((ok) => this.srv.close(() => ok()));
  }
}

/**
 * Listens, but never answers. For proving that the timeout holds.
 *
 * A closed port gives connection refused immediately and so tests only the
 * error handling, not the timeout.
 */
export class BlackHole {
  url = '';
  private srv: net.Server;
  private sockets: net.Socket[] = [];

  private constructor(srv: net.Server) {
    this.srv = srv;
  }

  static async start(): Promise<BlackHole> {
    let self!: BlackHole;
    const srv = net.createServer((s) => {
      self.sockets.push(s);           // never a reply - but keep it, so
      s.on('error', () => {});         // we can tear it down afterwards
    });
    await new Promise<void>((ok) => srv.listen(0, '127.0.0.1', ok));
    self = new BlackHole(srv);
    self.url = `http://127.0.0.1:${(srv.address() as net.AddressInfo).port}`;
    return self;
  }

  async close_(): Promise<void> {
    for (const s of this.sockets) s.destroy();
    await new Promise<void>((ok) => this.srv.close(() => ok()));
  }
}

/** A port nobody listens on. Gives immediate connection refused. */
export async function closedPort(): Promise<string> {
  const srv = net.createServer();
  await new Promise<void>((ok) => srv.listen(0, '127.0.0.1', ok));
  const port = (srv.address() as net.AddressInfo).port;
  await new Promise<void>((ok) => srv.close(() => ok()));
  return `http://127.0.0.1:${port}`;
}

export function tempPath(name = 'spool.jsonl'): string {
  const d = fs.mkdtempSync(path.join(os.tmpdir(), 'batchwatch-test-'));
  return path.join(d, name);
}

export function lines(path: string): Record<string, unknown>[] {
  if (!fs.existsSync(path)) return [];
  return fs.readFileSync(path, 'utf8').split('\n')
    .filter((l) => l.trim())
    .map((l) => JSON.parse(l) as Record<string, unknown>);
}
