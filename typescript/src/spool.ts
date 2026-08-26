/**
 * On-disk spool for measurements that could not be delivered.
 *
 * A measurement is worth the most precisely when the network is
 * misbehaving, so that is the worst possible moment to drop one.
 * Undeliverable *completed* measurements are appended to a JSONL file and
 * replayed later through `POST /v1/calls/complete`.
 *
 * One JSON object per line, in exactly the shape `/v1/calls/complete`
 * accepts - the same format the Python and .NET clients use, so a file
 * written by one can be flushed by another.
 *
 * Filesystem access is loaded lazily through `node:fs`, which works in Node
 * and in Deno. Where there is no filesystem (workers, browsers) the spool
 * quietly turns itself off rather than failing.
 */

/* Serverens loft paa een POST /v1/calls/complete. */
export const MAX_BATCH = 500;

/* Loft paa spoolfilen. Er batchwatch nede i en uge, skal en travl pipeline
 * ikke fylde brugerens disk op. Naar loftet er naaet, tabes maalingen -
 * hans maskine er ikke vores lager. */
export const MAX_BYTES = 5 * 1024 * 1024;

export type Record_ = Record<string, unknown>;

type FS = typeof import('node:fs');

let fsModul: FS | null | undefined;

/** Load `node:fs` once. Returns null where there is no filesystem. */
async function fs(): Promise<FS | null> {
  if (fsModul !== undefined) return fsModul;
  try {
    fsModul = (await import('node:fs')) as FS;
  } catch {
    fsModul = null;
  }
  return fsModul;
}

export class Spool {
  readonly path: string;
  readonly pending: string;
  readonly maxBytes: number;
  /** Debug hook: fires on every swallowed error. */
  onError: (e: unknown) => void = () => {};

  constructor(path: string, maxBytes: number = MAX_BYTES) {
    this.path = path;
    this.pending = path + '.pending';
    this.maxBytes = maxBytes;
  }

  /**
   * Store one completed measurement. Resolves to true if it was stored.
   *
   * Never rejects: failing to spool must not be worse than the network
   * failure that caused the spooling.
   */
  async append(record: Record_): Promise<boolean> {
    const f = await fs();
    if (!f) return false;
    try {
      if (f.existsSync(this.path) && f.statSync(this.path).size >= this.maxBytes) {
        return false;
      }
      const mappe = this.path.replace(/[\\/][^\\/]*$/, '');
      if (mappe && mappe !== this.path && !f.existsSync(mappe)) {
        f.mkdirSync(mappe, { recursive: true });
      }
      /* Alt herunder er SYNKRONT med vilje. To maalinger der afsluttes i
       * samme tick maa ikke kunne flette sig ind i hinandens skrivning, og
       * i JavaScript er den eneste maade at garantere det paa at der ikke
       * er et await imellem. */
      const fd = f.openSync(this.path, 'a+');
      try {
        const stoerrelse = f.fstatSync(fd).size;
        let foran = '';
        if (stoerrelse > 0) {
          /* Slutter filen midt i en linje efter et nedbrud, maa den naeste
           * maaling ikke limes fast paa den - saa taber vi ikke bare den
           * halve linje, men ogsaa den hele. */
          const b = new Uint8Array(1);
          f.readSync(fd, b, 0, 1, stoerrelse - 1);
          if (b[0] !== 0x0a) foran = '\n';
        }
        // EEN skrivning: deles den op, kan en anden skriver komme imellem.
        f.writeSync(fd, foran + JSON.stringify(record) + '\n');
      } finally {
        f.closeSync(fd);
      }
      return true;
    } catch (e) {
      this.onError(e);
      return false;
    }
  }

  /**
   * Move everything spooled into the pending file and return it.
   *
   * An empty array means there is nothing to send - including when the
   * spool could not be read at all.
   */
  async take(): Promise<Record_[]> {
    const f = await fs();
    if (!f) return [];
    try {
      const poster = [...this.read(f, this.pending), ...this.read(f, this.path)];
      if (poster.length === 0) return [];
      /* Raekkefoelgen er med vilje: skriv pending FOER kilden fjernes. Et
       * nedbrud midt imellem skal give dubletter, ikke tab - en dublet kan
       * ses og filtreres fra, en tabt maaling findes ikke. */
      this.write(f, this.pending, poster);
      if (f.existsSync(this.path)) f.unlinkSync(this.path);
      return poster;
    } catch (e) {
      this.onError(e);
      return [];
    }
  }

  /** Put records back after a partial or failed flush. */
  async keep(remaining: Record_[]): Promise<void> {
    const f = await fs();
    if (!f) return;
    try {
      if (remaining.length) this.write(f, this.pending, remaining);
      else if (f.existsSync(this.pending)) f.unlinkSync(this.pending);
    } catch (e) {
      this.onError(e);
    }
  }

  /** Number of records waiting on disk. Best effort, never rejects. */
  async size(): Promise<number> {
    const f = await fs();
    if (!f) return 0;
    try {
      return this.read(f, this.pending).length + this.read(f, this.path).length;
    } catch (e) {
      this.onError(e);
      return 0;
    }
  }

  private read(f: FS, sti: string): Record_[] {
    if (!f.existsSync(sti)) return [];
    const ud: Record_[] = [];
    for (const linje of f.readFileSync(sti, 'utf8').split('\n')) {
      if (!linje.trim()) continue;
      try {
        ud.push(JSON.parse(linje) as Record_);
      } catch {
        // En halvskreven linje efter et nedbrud. Spring den over i stedet
        // for at tabe resten af filen.
      }
    }
    return ud;
  }

  private write(f: FS, sti: string, poster: Record_[]): void {
    f.writeFileSync(sti, poster.map((p) => JSON.stringify(p) + '\n').join(''), 'utf8');
  }
}
