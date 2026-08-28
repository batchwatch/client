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

/* The server's cap on a single POST /v1/calls/complete. */
export const MAX_BATCH = 500;

/* Cap on the spool file. If batchwatch is down for a week, a busy pipeline
 * must not fill up the user's disk. When the cap is reached, the measurement
 * is dropped - their machine is not our storage. */
export const MAX_BYTES = 5 * 1024 * 1024;

export type Record_ = Record<string, unknown>;

type FS = typeof import('node:fs');

let fsModule: FS | null | undefined;

/** Load `node:fs` once. Returns null where there is no filesystem. */
async function fs(): Promise<FS | null> {
  if (fsModule !== undefined) return fsModule;
  try {
    fsModule = (await import('node:fs')) as FS;
  } catch {
    fsModule = null;
  }
  return fsModule;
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
      const dir = this.path.replace(/[\\/][^\\/]*$/, '');
      if (dir && dir !== this.path && !f.existsSync(dir)) {
        f.mkdirSync(dir, { recursive: true });
      }
      /* Everything below is SYNCHRONOUS on purpose. Two measurements that
       * finish in the same tick must not be able to interleave into each
       * other's write, and in JavaScript the only way to guarantee that is
       * to have no await in between. */
      const fd = f.openSync(this.path, 'a+');
      try {
        const size = f.fstatSync(fd).size;
        let prefix = '';
        if (size > 0) {
          /* If the file ends mid-line after a crash, the next measurement
           * must not be glued onto it - otherwise we lose not just the half
           * line but the whole one too. */
          const b = new Uint8Array(1);
          f.readSync(fd, b, 0, 1, size - 1);
          if (b[0] !== 0x0a) prefix = '\n';
        }
        // ONE write: if it is split up, another writer can slip in between.
        f.writeSync(fd, prefix + JSON.stringify(record) + '\n');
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
      const records = [...this.read(f, this.pending), ...this.read(f, this.path)];
      if (records.length === 0) return [];
      /* The ordering is on purpose: write pending BEFORE the source is
       * removed. A crash in between must yield duplicates, not loss - a
       * duplicate can be seen and filtered out, a lost measurement does not
       * exist. */
      this.write(f, this.pending, records);
      if (f.existsSync(this.path)) f.unlinkSync(this.path);
      return records;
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

  private read(f: FS, path: string): Record_[] {
    if (!f.existsSync(path)) return [];
    const out: Record_[] = [];
    for (const line of f.readFileSync(path, 'utf8').split('\n')) {
      if (!line.trim()) continue;
      try {
        out.push(JSON.parse(line) as Record_);
      } catch {
        // A half-written line after a crash. Skip it instead of losing the
        // rest of the file.
      }
    }
    return out;
  }

  private write(f: FS, path: string, records: Record_[]): void {
    f.writeFileSync(path, records.map((p) => JSON.stringify(p) + '\n').join(''), 'utf8');
  }
}
