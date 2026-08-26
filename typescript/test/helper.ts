/**
 * Faelles testudstyr.
 *
 * Testene koerer mod en RIGTIG HTTP-server paa loopback i stedet for en
 * stubbet fetch. Det er netvaerksopfoerslen der skal bevises, saa skal
 * netvaerket ogsaa vaere med.
 *
 * Alt binder til port 0. Portnumre deles med alt andet paa maskinen, og en
 * fast port ville goere testen flaky af grunde der intet har med
 * batchwatch at goere.
 */
import * as fs from 'node:fs';
import * as http from 'node:http';
import * as net from 'node:net';
import * as os from 'node:os';
import * as path from 'node:path';

export interface Kald {
  method: string;
  path: string;
  headers: Record<string, string>;
  body: unknown;
  raw: string;
}

export class FalskServer {
  kald: Kald[] = [];
  svar: Record<string, unknown> = {};
  status: Record<string, number> = {};
  url = '';
  private srv: http.Server;

  private constructor(srv: http.Server) {
    this.srv = srv;
  }

  static async start(): Promise<FalskServer> {
    let selv!: FalskServer;
    const srv = http.createServer((req, res) => {
      // Uint8Array og ikke Buffer: @types/node og TS 5.9 er uenige om
      // Buffer's generiske parameter, og det er ikke vores problem at loese.
      const bidder: Uint8Array[] = [];
      req.on('data', (d: Uint8Array) => bidder.push(d));
      req.on('end', () => {
        const raw = Buffer.concat(bidder).toString('utf8');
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
        selv.kald.push({ method: req.method ?? '', path: req.url ?? '', headers, body, raw });

        const sti = (req.url ?? '').split('?')[0] ?? '';
        const [krop, kode] = selv.svarFor(sti, req.method ?? '', body);
        const data = JSON.stringify(krop);
        res.writeHead(kode, { 'content-type': 'application/json' });
        res.end(data);
      });
    });
    await new Promise<void>((ok) => srv.listen(0, '127.0.0.1', ok));
    selv = new FalskServer(srv);
    const adr = srv.address() as net.AddressInfo;
    selv.url = `http://127.0.0.1:${adr.port}`;
    return selv;
  }

  private svarFor(sti: string, metode: string, body: unknown): [unknown, number] {
    for (const [praefiks, krop] of Object.entries(this.svar)) {
      if (sti.startsWith(praefiks)) return [krop, this.status[praefiks] ?? 200];
    }
    if (sti.startsWith('/v1/calls/complete')) {
      const n = Array.isArray(body) ? body.length : 1;
      return [{ accepted: n, rejected: 0, ids: [], errors: [] }, 201];
    }
    if (sti === '/v1/calls' && metode === 'POST') {
      return [{ id: 'c_test0000000000000001', recorded_at: 0 }, 201];
    }
    if (sti.startsWith('/v1/calls/')) {
      return [{ id: sti.split('/').pop(), duration_s: 1, status: 'completed' }, 200];
    }
    return [{ verdict: 'run_batch' }, 200];
  }

  kaldTil(praefiks: string, metode?: string): Kald[] {
    return this.kald.filter((k) => k.path.startsWith(praefiks)
      && (metode === undefined || k.method === metode));
  }

  /** Alt vi modtog: stier, headere og kroppe, som een streng. */
  altViModtog(): string {
    return this.kald.map((k) => [k.path, JSON.stringify(k.headers), k.raw].join('\n')).join('\n');
  }

  async luk(): Promise<void> {
    /* fetch holder forbindelsen aaben (keep-alive), og close() venter paa
     * at de aabne forbindelser lukker af sig selv. Uden den her haenger
     * testen i stedet for at fejle - set een gang, 120 sekunder. */
    this.srv.closeAllConnections();
    await new Promise<void>((ok) => this.srv.close(() => ok()));
  }
}

/**
 * Lytter, men svarer aldrig. Til at bevise at timeouten holder.
 *
 * En lukket port giver connection refused med det samme og tester dermed
 * kun fejlhaandteringen, ikke timeouten.
 */
export class SortHul {
  url = '';
  private srv: net.Server;
  private sokler: net.Socket[] = [];

  private constructor(srv: net.Server) {
    this.srv = srv;
  }

  static async start(): Promise<SortHul> {
    let selv!: SortHul;
    const srv = net.createServer((s) => {
      selv.sokler.push(s);           // aldrig et svar - men gem den, saa
      s.on('error', () => {});        // vi kan rive den ned bagefter
    });
    await new Promise<void>((ok) => srv.listen(0, '127.0.0.1', ok));
    selv = new SortHul(srv);
    selv.url = `http://127.0.0.1:${(srv.address() as net.AddressInfo).port}`;
    return selv;
  }

  async luk(): Promise<void> {
    for (const s of this.sokler) s.destroy();
    await new Promise<void>((ok) => this.srv.close(() => ok()));
  }
}

/** En port ingen lytter paa. Giver oejeblikkelig connection refused. */
export async function lukketPort(): Promise<string> {
  const srv = net.createServer();
  await new Promise<void>((ok) => srv.listen(0, '127.0.0.1', ok));
  const port = (srv.address() as net.AddressInfo).port;
  await new Promise<void>((ok) => srv.close(() => ok()));
  return `http://127.0.0.1:${port}`;
}

export function tempSti(navn = 'spool.jsonl'): string {
  const d = fs.mkdtempSync(path.join(os.tmpdir(), 'batchwatch-test-'));
  return path.join(d, navn);
}

export function linjer(sti: string): Record<string, unknown>[] {
  if (!fs.existsSync(sti)) return [];
  return fs.readFileSync(sti, 'utf8').split('\n')
    .filter((l) => l.trim())
    .map((l) => JSON.parse(l) as Record<string, unknown>);
}
