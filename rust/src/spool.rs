//! On-disk spool for measurements that could not be delivered.
//!
//! A measurement is worth most precisely when the network is misbehaving, so
//! that is the worst possible moment to lose one. Undeliverable *completed*
//! measurements are therefore written to a JSONL file and replayed later
//! through `POST /v1/calls/complete`.
//!
//! The file format is one JSON object per line, in exactly the form
//! `/v1/calls/complete` accepts - the same format as the Python, Go, Java,
//! TypeScript, Ruby, PHP and .NET clients, so a spool file written by one can be
//! drained by another.
//!
//! Replay requires an API key: `/v1/calls/complete` takes the caller's own
//! timestamps and is closed to anonymous callers for that reason. A client with
//! no token therefore does not spool at all - a file no one can send is just a
//! disk leak (see the [`crate::Batchwatch`] constructor).
//!
//! Threads are handled with a `Mutex`; separate processes sharing one spool
//! file are not. Give each process its own `BATCHWATCH_SPOOL` if it matters.

use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::fields::MAX_BYTES;
use crate::json::{self, Value};

/// A measurement: a JSON object (preserved key order) in the form
/// `/v1/calls/complete` accepts.
pub type Record = Vec<(String, Value)>;

/// Append-only JSONL file of completed measurements waiting for delivery.
///
/// Every method is safe under concurrent threads and none of them ever returns
/// the caller an error that would matter: failing a spool must not be worse
/// than the network error that triggered it.
pub struct Spool {
    path: PathBuf,
    pending: PathBuf,
    max_bytes: u64,
    // The measurements come from background threads, one per finished call.
    // Without the lock, two concurrent completions lose one of themselves:
    // "find the end, write" is not atomic. Seen in a test with three at once:
    // two lines got through.
    lock: Mutex<()>,
    on_error: Box<dyn Fn(&str) + Send + Sync>,
}

impl Spool {
    /// New spool with the default cap (5 MB) and a silent error logger.
    pub fn new<P: AsRef<Path>>(path: P) -> Self {
        Self::with_max_bytes(path, MAX_BYTES)
    }

    /// New spool with an explicit cap.
    pub fn with_max_bytes<P: AsRef<Path>>(path: P, max_bytes: u64) -> Self {
        let p = path.as_ref().to_path_buf();
        let mut pending = p.clone().into_os_string();
        pending.push(".pending");
        Spool {
            path: p,
            pending: PathBuf::from(pending),
            max_bytes,
            lock: Mutex::new(()),
            on_error: Box::new(|_| {}),
        }
    }

    /// Set an error logger (called on every swallowed error, for debug).
    pub fn set_logger(&mut self, f: Box<dyn Fn(&str) + Send + Sync>) {
        self.on_error = f;
    }

    /// The path to the spool file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The path to the pending file.
    pub fn pending_path(&self) -> &Path {
        &self.pending
    }

    fn debug(&self, msg: &str) {
        (self.on_error)(msg);
    }

    // --------------------------------------------------------------- write

    /// Store one completed measurement. `true` if it was stored.
    ///
    /// Never returns an error: failing a spool must not be worse than the
    /// network error that triggered it.
    pub fn append(&self, record: &Record) -> bool {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        match self.write_one(record) {
            Ok(ok) => ok,
            Err(e) => {
                self.debug(&format!("batchwatch: could not spool: {}", e));
                false
            }
        }
    }

    fn write_one(&self, record: &Record) -> std::io::Result<bool> {
        // The cap is checked BEFORE, not after: the first (large) append still
        // lands, so a single fat measurement is not dropped on an empty file.
        if let Ok(meta) = fs::metadata(&self.path) {
            if meta.len() >= self.max_bytes {
                self.debug(&format!(
                    "batchwatch: spool is full ({}) - the measurement is dropped",
                    self.path.display()
                ));
                return Ok(false);
            }
        }
        if let Some(dir) = self.path.parent() {
            if !dir.as_os_str().is_empty() {
                fs::create_dir_all(dir)?;
            }
        }

        let line = json::write(&Value::Object(record.clone()));

        // O_RDWR (not pure append): we need to be able to READ the last byte.
        // If the file ends mid-line after a crash, the next measurement must
        // not be glued onto it - otherwise we lose not just the half line but
        // the whole one too. We read the last byte and prepend a newline if it
        // is missing.
        let mut f = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&self.path)?;

        let size = f.seek(SeekFrom::End(0))?;
        let mut prefix = String::new();
        if size > 0 {
            f.seek(SeekFrom::Start(size - 1))?;
            let mut b = [0u8; 1];
            if f.read_exact(&mut b).is_ok() && b[0] != b'\n' {
                prefix.push('\n');
            }
            f.seek(SeekFrom::End(0))?;
        }
        // ONE write. If it is split, another writer can slip its line in
        // between the two halves. (The Mutex serializes writers in the process;
        // the single write also protects the shape on disk.)
        let out = format!("{}{}\n", prefix, line);
        f.write_all(out.as_bytes())?;
        self.debug(&format!(
            "batchwatch: measurement spooled to {}",
            self.path.display()
        ));
        Ok(true)
    }

    // ---------------------------------------------------------------- read

    /// Move everything spooled into the pending file and return it.
    ///
    /// An empty list means there is nothing to send - also when the spool could
    /// not be read at all.
    pub fn take(&self) -> Vec<Record> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        match self.take_inner() {
            Ok(recs) => recs,
            Err(e) => {
                self.debug(&format!("batchwatch: could not read spool: {}", e));
                Vec::new()
            }
        }
    }

    fn take_inner(&self) -> std::io::Result<Vec<Record>> {
        let mut recs = self.read_file(&self.pending);
        recs.extend(self.read_file(&self.path));
        if recs.is_empty() {
            return Ok(Vec::new());
        }
        // The order is deliberate: write pending BEFORE the source is removed. A
        // crash in between must produce duplicates, not loss - a duplicate can
        // be seen and filtered out, a lost measurement does not exist.
        self.write_all_records(&self.pending, &recs)?;
        if self.path.exists() {
            fs::remove_file(&self.path)?;
        }
        Ok(recs)
    }

    /// Put records back after a partial or failed drain.
    pub fn keep(&self, remaining: &[Record]) {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let res = if !remaining.is_empty() {
            self.write_all_records(&self.pending, remaining)
        } else if self.pending.exists() {
            fs::remove_file(&self.pending)
        } else {
            Ok(())
        };
        if let Err(e) = res {
            self.debug(&format!(
                "batchwatch: could not write spool back: {}",
                e
            ));
        }
    }

    /// Number of records waiting on disk. Best effort, never throws.
    pub fn size(&self) -> usize {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        self.read_file(&self.pending).len() + self.read_file(&self.path).len()
    }

    // -------------------------------------------------------------- private

    fn read_file(&self, path: &Path) -> Vec<Record> {
        let content = match fs::read_to_string(path) {
            Ok(c) => c,
            Err(_) => return Vec::new(), // not found == no records
        };
        let mut out = Vec::new();
        for line in content.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            match json::read(trimmed) {
                Ok(Value::Object(pairs)) => out.push(pairs),
                _ => {
                    // A half-written line after a crash. Skip it instead of
                    // losing the rest of the file.
                    self.debug("batchwatch: unusable line in spool skipped");
                }
            }
        }
        out
    }

    fn write_all_records(&self, path: &Path, recs: &[Record]) -> std::io::Result<()> {
        if let Some(dir) = path.parent() {
            if !dir.as_os_str().is_empty() {
                fs::create_dir_all(dir)?;
            }
        }
        let mut s = String::new();
        for r in recs {
            s.push_str(&json::write(&Value::Object(r.clone())));
            s.push('\n');
        }
        fs::write(path, s.as_bytes())
    }
}
