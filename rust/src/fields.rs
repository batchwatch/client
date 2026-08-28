//! The allowlist, `strip`, `iso` and defaults derived from environment variables.
//!
//! They live together here because both [`crate::client`] and [`crate::spool`]
//! share some of them (`MAX_BATCH`/`MAX_BYTES`) - a single module avoids a
//! circular dependency, exactly like `Fields.java` in the Java client and
//! `functions.php` in the PHP client.

use std::time::{SystemTime, UNIX_EPOCH};

use crate::json::Value;

/// The client's version, sent in the user-agent.
pub const VERSION: &str = "0.2.0";

/// How often, at most, we try to drain the spool by ourselves (seconds).
pub const SPOOL_INTERVAL_S: f64 = 60.0;

/// How long the completion waits for the start call's id to land (seconds).
/// Only the background thread waits - the caller is long gone.
pub const ID_WAIT_S: f64 = 3.0;

/// The server's cap on a single `POST /v1/calls/complete`.
pub const MAX_BATCH: usize = 500;

/// Cap on the spool file. If batchwatch is down for a week, a busy pipeline
/// must not fill up the user's disk. When the cap is reached the measurement
/// is dropped - and that is the right choice: his machine is not our storage.
pub const MAX_BYTES: u64 = 5 * 1024 * 1024;

/// Field names that may leave the machine. Everything else does not exist in
/// the body. The `no_content.rs` test holds the list fixed. Same fields as the
/// Python, Go, Java, TypeScript, Ruby, PHP and .NET clients.
///
/// The last four (acted_verdict, deadline_s, quoted_p50_s, quoted_p90_s) are
/// the verdict-accuracy measurement (#101): the advice we gave ourselves,
/// attached to the later completion so the SERVER can compare its own measured
/// duration with what we promised. Everything is numbers and a decision we made
/// ourselves - no new PII.
pub const ALLOWED_FIELDS: [&str; 16] = [
    "provider",
    "model",
    "mode",
    "endpoint",
    "requests",
    "input_tokens",
    "output_tokens",
    "started_at",
    "ended_at",
    "status",
    "ttfb_ms",
    "source",
    "acted_verdict",
    "deadline_s",
    "quoted_p50_s",
    "quoted_p90_s",
];

/// Translate a max_wait into seconds, or `None` if we cannot make sense of it.
///
/// The caller typically writes "15m", "1h", "30s" or "2d" - the same language
/// `/v1/should-i-batch` itself accepts. A bare number is read as seconds. If we
/// cannot make sense of it, we send `None` rather than a guess (rule #30).
pub fn parse_seconds(max_wait: &str) -> Option<f64> {
    let s = max_wait.trim().to_ascii_lowercase();
    if s.is_empty() {
        return None;
    }
    let last = s.chars().last().unwrap();
    let (number, mult) = match last {
        's' => (&s[..s.len() - 1], 1.0),
        'm' => (&s[..s.len() - 1], 60.0),
        'h' => (&s[..s.len() - 1], 3600.0),
        'd' => (&s[..s.len() - 1], 86400.0),
        _ => (s.as_str(), 1.0),
    };
    number.trim().parse::<f64>().ok().map(|n| n * mult)
}

/// Is `name` on the allowlist?
pub fn is_allowed(name: &str) -> bool {
    ALLOWED_FIELDS.contains(&name)
}

/// Drop everything that is not on the allowlist.
///
/// Last stop before the network. Even though no public method accepts free
/// text, THIS function must be the place you can point at when someone asks
/// "how do you know a prompt cannot escape". Order is preserved, so a `null`
/// never disappears along the way.
pub fn strip(body: Vec<(String, Value)>) -> Vec<(String, Value)> {
    body.into_iter().filter(|(k, _)| is_allowed(k)).collect()
}

/// ISO-8601 UTC, second resolution with a trailing `Z` - like the other
/// clients. `ts` is seconds since epoch.
pub fn iso(ts: f64) -> String {
    // We avoid a date crate by computing the Gregorian date by hand from
    // seconds-since-epoch. The format is fixed: YYYY-MM-DDTHH:MM:SSZ.
    let secs = ts as i64;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let hour = rem / 3600;
    let minute = (rem % 3600) / 60;
    let second = rem % 60;
    let (year, month, day) = civil_from_days(days);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        year, month, day, hour, minute, second
    )
}

/// Current time as seconds since epoch (float). Monotonic is not required here
/// - the timestamps must be wall-clock time, and the spool interval tolerates a
/// jump just fine.
pub fn now_s() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Howard Hinnant's `civil_from_days`: days-since-epoch (1970-01-01) to
/// (year, month, day). Valid across the whole proleptic Gregorian calendar
/// range and handles leap years correctly without a date crate.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as i64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32; // [1, 12]
    let year = if m <= 2 { y + 1 } else { y };
    (year, m, d)
}

// --------------------------------------------------------------- idempotency
//
// The die-and-reflush problem: the process dies with a completed measurement on
// disk, starts again and replays it. If the first attempt already got through,
// the replay must NOT count the same job twice - a duplicate row drags the
// percentiles (the whole product) toward the slow tail, because the slow calls
// are precisely the ones that time out and get sent again.
//
// The fix is an Idempotency-Key that the server dedups on. The rule that makes
// it work: the key is DERIVED FROM THE MEASUREMENT, deterministically, so the
// replay reconstructs exactly the same key as the first attempt. A fresh key at
// send time (a UUID per call) would give the replay a DIFFERENT key, the server
// would see two different ones, and nothing would be deduped. The key is a pure
// function of the measurement's content - the record IS its own stored key
// material, carried on the spool line without a schema change.
//
// The scheme follows backfill.py's send(): a readable, named string built from
// the identifying fields; printable ASCII with no control chars, so the
// server's key contract (non-empty, <=255, no control chars) always holds.

/// Read a string field from a record, or "" if it is missing / not a string.
fn str_field(body: &[(String, Value)], key: &str) -> String {
    body.iter()
        .find(|(k, _)| k == key)
        .and_then(|(_, v)| v.as_str())
        .unwrap_or("")
        .to_string()
}

/// Per-record key for `POST /v1/calls` (the start call).
pub fn idem_start(body: &[(String, Value)]) -> String {
    format!(
        "bw-start-{}-{}-{}",
        str_field(body, "provider"),
        str_field(body, "model"),
        str_field(body, "started_at")
    )
}

/// Per-request key for `POST /v1/calls/complete`. Derived from the group being
/// sent, exactly like backfill.py: a single record is just a group of one. A
/// replay of the SAME records chunks them identically (the spool preserves
/// order), so the same request carries the same key.
pub fn idem_complete(group: &[Vec<(String, Value)>]) -> Option<String> {
    let first = group.first()?;
    let last = group.last()?;
    Some(format!(
        "bw-complete-{}-{}-{}-{}",
        str_field(first, "provider"),
        str_field(first, "started_at"),
        group.len(),
        str_field(last, "ended_at")
    ))
}

/// Default URL: `$BATCHWATCH_URL` or `https://batchwatch.dev`.
pub fn standard_url() -> String {
    match std::env::var("BATCHWATCH_URL") {
        Ok(v) if !v.is_empty() => v,
        _ => "https://batchwatch.dev".to_string(),
    }
}

/// Default timeout in seconds: `$BATCHWATCH_TIMEOUT` or `2.0`.
pub fn standard_timeout() -> f64 {
    match std::env::var("BATCHWATCH_TIMEOUT") {
        Ok(v) if !v.is_empty() => v.parse::<f64>().unwrap_or(2.0),
        _ => 2.0,
    }
}

/// Default spool path. `$BATCHWATCH_SPOOL` controls it:
/// - set and non-empty -> that path
/// - set and empty -> `None` (spooling off)
/// - unset -> a file in the temp directory
pub fn standard_spool() -> Option<String> {
    match std::env::var("BATCHWATCH_SPOOL") {
        Ok(v) => {
            if v.is_empty() {
                None // an empty string turns the spool off
            } else {
                Some(v)
            }
        }
        Err(_) => {
            let mut dir = std::env::temp_dir();
            dir.push("batchwatch-spool.jsonl");
            Some(dir.to_string_lossy().into_owned())
        }
    }
}
