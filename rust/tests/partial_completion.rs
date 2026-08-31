//! Partial completion (#180): landed / failed / expired, mapped by custom_id.
//!
//! A real batch is not binary. A job of 20,000 requests comes back with some
//! landed, some failed per-request, and some never returned before the 24h expiry
//! - and the gap between "the job completed" and "all 20,000 came back" is where
//! silent data loss lives. `job.split()` separates the three, mapped to the
//! caller's own objects by `custom_id` (never by index), and `retry_failed()`
//! resubmits only the failed subset, once.
//!
//! Fixtures cover all three shapes; the ordering test must fail against a
//! zip-by-index implementation; `retry_failed()` is proven idempotent; and no
//! expired job ever reports as complete.

mod helper;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use batchwatch::json::{object, Value};
use batchwatch::{BatchJob, BatchJobError, BatchOpts, Batchwatch, Handle, Options};
use helper::FakeServer;

// A provider batch output line is {custom_id, response|error}. These build the
// three shapes the card names.
fn ok(cid: &str, value: &str) -> Value {
    object(vec![
        ("custom_id", Value::Str(cid.to_string())),
        (
            "response",
            object(vec![
                ("status_code", Value::Int(200)),
                ("body", Value::Str(value.to_string())),
            ]),
        ),
        ("error", Value::Null),
    ])
}

fn err(cid: &str) -> Value {
    object(vec![
        ("custom_id", Value::Str(cid.to_string())),
        ("response", Value::Null),
        ("error", object(vec![("message", Value::Str("boom".to_string()))])),
    ])
}

fn http_err(cid: &str, code: i64) -> Value {
    object(vec![
        ("custom_id", Value::Str(cid.to_string())),
        ("response", object(vec![("status_code", Value::Int(code))])),
        ("error", Value::Null),
    ])
}

fn ids(strs: &[&str]) -> Vec<String> {
    strs.iter().map(|s| s.to_string()).collect()
}

/// A submitted job over a plain completed handle, ready to split.
fn job_with(s: &FakeServer, handle: Handle) -> (Arc<Batchwatch>, BatchJob<Handle>) {
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let mut job = bw.batch(
        "gpt-5.6-sol",
        BatchOpts::default()
            .on_deadline(|| Ok(Handle::new("SYNC")))
            .use_p50_cadence(false),
    );
    let h = handle.clone();
    job.submit::<_, BatchJobError>(|| Ok(h)).unwrap();
    (bw, job)
}

// ---------------------------------------------------------- shape 1: fully landed

#[test]
fn fully_landed_is_complete() {
    let s = FakeServer::start();
    let (_bw, job) = job_with(&s, Handle::new("completed"));
    let submitted = ids(&["r-1", "r-2", "r-3"]);
    let results = vec![ok("r-1", "a"), ok("r-2", "b"), ok("r-3", "c")];

    let res = job.split(Some(&results), Some(&submitted));
    assert_eq!(res.landed(), 3);
    assert_eq!(res.failed(), 0);
    assert_eq!(res.expired(), 0);
    assert!(res.complete());
    let mut landed = res.landed_ids.clone();
    landed.sort();
    assert_eq!(landed, ids(&["r-1", "r-2", "r-3"]));
}

// ------------------------------------------------ shape 2: partial per-request fail

#[test]
fn partial_with_per_request_failures_splits_landed_from_failed() {
    // Both an error field and a non-2xx status_code count as failed.
    let s = FakeServer::start();
    let (_bw, job) = job_with(&s, Handle::new("completed"));
    let submitted = ids(&["r-1", "r-2", "r-3", "r-4"]);
    let results = vec![ok("r-1", "a"), err("r-2"), http_err("r-3", 429), ok("r-4", "d")];

    let res = job.split(Some(&results), Some(&submitted));
    assert_eq!(res.landed(), 2);
    assert_eq!(res.failed(), 2);
    assert_eq!(res.expired(), 0);
    let mut landed = res.landed_ids.clone();
    landed.sort();
    let mut failed = res.failed_ids.clone();
    failed.sort();
    assert_eq!(landed, ids(&["r-1", "r-4"]));
    assert_eq!(failed, ids(&["r-2", "r-3"]));
    assert!(!res.complete(), "a job with failures reported complete");
}

// ------------------------------------------------------ shape 3: expired outstanding

#[test]
fn expired_with_work_outstanding_is_never_complete() {
    // Requests submitted but never returned are expired. A job with outstanding
    // work at expiry must NEVER read as complete.
    let s = FakeServer::start();
    let (_bw, job) = job_with(&s, Handle::new("completed"));
    let submitted = ids(&["r-1", "r-2", "r-3", "r-4", "r-5"]);
    // Only 1-3 came back before the 24h cutoff; 4 and 5 are outstanding.
    let results = vec![ok("r-1", "a"), ok("r-2", "b"), err("r-3")];

    let res = job.split(Some(&results), Some(&submitted));
    assert_eq!(res.landed(), 2);
    assert_eq!(res.failed(), 1);
    assert_eq!(res.expired(), 2);
    let mut expired = res.expired_ids.clone();
    expired.sort();
    assert_eq!(expired, ids(&["r-4", "r-5"]));
    assert!(!res.complete(), "an expired job reported as complete - silent loss");
    assert_eq!(res.total(), 5, "the split lost requests");
}

// ------------------------------------------------------------------- ordering

#[test]
fn out_of_order_results_map_to_the_right_caller_objects() {
    // Provider ordering is not guaranteed. Results returned out of order must map
    // to the correct caller objects - by custom_id, never by index. This test is
    // CONSTRUCTED to fail a zip-by-index implementation: the submit order and the
    // result order disagree, and the result BODY names the object it belongs to.
    let s = FakeServer::start();
    let (_bw, job) = job_with(&s, Handle::new("completed"));
    let submitted = ids(&["alpha", "beta", "gamma"]);
    let results = vec![
        ok("gamma", "BODY-FOR-GAMMA"),
        ok("alpha", "BODY-FOR-ALPHA"),
        ok("beta", "BODY-FOR-BETA"),
    ];

    let res = job.split(Some(&results), Some(&submitted));

    let body_of = |cid: &str| -> Option<String> {
        res.result_for(cid)
            .and_then(|v| v.get("response"))
            .and_then(|r| r.get("body"))
            .and_then(|b| b.as_str())
            .map(|s| s.to_string())
    };
    assert_eq!(body_of("alpha").as_deref(), Some("BODY-FOR-ALPHA"));
    assert_eq!(body_of("beta").as_deref(), Some("BODY-FOR-BETA"));
    assert_eq!(body_of("gamma").as_deref(), Some("BODY-FOR-GAMMA"));

    // The zip-by-index bug would map submitted[0]='alpha' to results[0]=gamma's
    // body. Assert explicitly that did NOT happen.
    assert_ne!(body_of("alpha").as_deref(), Some("BODY-FOR-GAMMA"), "zip-by-index: alpha got gamma's result");
}

// -------------------------------------------------------- retry_failed

#[test]
fn retry_failed_resubmits_only_the_failed_subset() {
    let s = FakeServer::start();
    let (_bw, mut job) = job_with(&s, Handle::new("completed"));
    let submitted = ids(&["r-1", "r-2", "r-3"]);
    let results = vec![ok("r-1", "a"), err("r-2"), err("r-3")];
    let res = job.split(Some(&results), Some(&submitted));

    let got: Arc<std::sync::Mutex<Vec<String>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let g = Arc::clone(&got);
    let child = job.retry_failed(
        move |failed_ids| {
            *g.lock().unwrap() = failed_ids.to_vec();
            Handle::new("completed")
        },
        Some(&res),
    );
    assert!(child.is_some());
    let mut seen = got.lock().unwrap().clone();
    seen.sort();
    assert_eq!(seen, ids(&["r-2", "r-3"]), "retried the wrong subset");
    assert!(!seen.contains(&"r-1".to_string()), "retried a request that landed");
}

#[test]
fn retry_failed_is_idempotent_two_calls_one_retry() {
    // Calling retry_failed twice with the SAME failure set submits ONE retry and
    // returns the SAME cached child both times (identity), never None and never a
    // second submit - the contract every SDK carries. Duplicating a 20,000-request
    // job is an expensive failure a library must make impossible.
    let s = FakeServer::start();
    let (_bw, mut job) = job_with(&s, Handle::new("completed"));
    let submitted = ids(&["r-1", "r-2", "r-3"]);
    let results = vec![ok("r-1", "a"), err("r-2"), err("r-3")];
    let res = job.split(Some(&results), Some(&submitted));

    let calls = Arc::new(AtomicU64::new(0));
    let c1 = Arc::clone(&calls);
    let c2 = Arc::clone(&calls);

    // The `&mut` child borrows `job`, so each call is scoped and we capture only a
    // stable identity token (the child's address) to compare across the two calls.
    let first_addr = {
        let first = job
            .retry_failed(
                move |_failed| {
                    c1.fetch_add(1, Ordering::SeqCst);
                    Handle::new("completed")
                },
                Some(&res),
            )
            .expect("first retry did not run");
        first as *const _ as usize
    };
    let second_addr = {
        let second = job
            .retry_failed(
                move |_failed| {
                    c2.fetch_add(1, Ordering::SeqCst);
                    Handle::new("completed")
                },
                Some(&res),
            )
            .expect("a repeat of the same failure set must return the cached child, not None");
        second as *const _ as usize
    };

    assert_eq!(calls.load(Ordering::SeqCst), 1, "retry_failed submitted more than once");
    assert_eq!(
        first_addr, second_addr,
        "a repeat returned a DIFFERENT child - the cached child was not reused"
    );
}

#[test]
fn retry_failed_with_nothing_failed_is_a_no_op() {
    // A clean batch has nothing to retry: no child, no empty batch submitted.
    let s = FakeServer::start();
    let (_bw, mut job) = job_with(&s, Handle::new("completed"));
    let submitted = ids(&["r-1", "r-2"]);
    let results = vec![ok("r-1", "a"), ok("r-2", "b")];
    let res = job.split(Some(&results), Some(&submitted));

    let calls = Arc::new(AtomicU64::new(0));
    let c = Arc::clone(&calls);
    let child = job.retry_failed(
        move |_failed| {
            c.fetch_add(1, Ordering::SeqCst);
            Handle::new("completed")
        },
        Some(&res),
    );
    assert!(child.is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 0, "submitted an empty retry batch");
}

#[test]
fn a_different_failure_set_is_a_different_retry() {
    // The idempotency key is WHAT is retried, not WHEN. A later split with a
    // different failure set is genuinely a different retry and does submit.
    let s = FakeServer::start();
    let (_bw, mut job) = job_with(&s, Handle::new("completed"));

    let res_a = job.split(Some(&[ok("r-1", "a"), err("r-2")]), Some(&ids(&["r-1", "r-2"])));
    let res_b = job.split(Some(&[err("r-3"), err("r-4")]), Some(&ids(&["r-3", "r-4"])));

    let calls = Arc::new(AtomicU64::new(0));
    let c1 = Arc::clone(&calls);
    let c2 = Arc::clone(&calls);

    job.retry_failed(move |_f| { c1.fetch_add(1, Ordering::SeqCst); Handle::new("completed") }, Some(&res_a));
    job.retry_failed(move |_f| { c2.fetch_add(1, Ordering::SeqCst); Handle::new("completed") }, Some(&res_b));
    assert_eq!(calls.load(Ordering::SeqCst), 2, "a different failure set was wrongly deduped");
}

// ------------------------------------------------- handle-status fallback (coarse)

#[test]
fn split_from_handle_status_when_no_lines_are_given() {
    // A provider that reports no per-request lines still gets a split from the
    // whole-batch terminal status: an expired handle is all-expired.
    let s = FakeServer::start();
    let (_bw, job) = job_with(&s, Handle::new("expired"));
    let res = job.split(None, None);
    assert_eq!(res.expired(), 1);
    assert_eq!(res.landed(), 0);
    assert!(!res.complete());
}

#[test]
fn split_from_a_completed_handle_is_landed() {
    let s = FakeServer::start();
    let (_bw, job) = job_with(&s, Handle::new("completed"));
    let res = job.split(None, None);
    assert_eq!(res.landed(), 1);
    assert!(res.complete());
}

// --------------------------------------------------------------- no payload leak

#[test]
fn split_and_retry_never_send_the_payload() {
    // The no-content promise across the #180 paths: split reads only custom_id and
    // the error/status envelope; retry takes a callable. The caller's result
    // BODIES never leave the machine through batchwatch.
    let s = FakeServer::start();
    let (bw, mut job) = job_with(&s, Handle::new("completed"));
    let submitted = ids(&["r-1", "r-2"]);
    let results = vec![ok("r-1", "SECRET-RESULT-BODY"), err("r-2")];
    let res = job.split(Some(&results), Some(&submitted));

    let child = job
        .retry_failed(
            |_failed| {
                let _secret = "SECRET-RETRY-PROMPT";
                Handle::new("completed")
            },
            Some(&res),
        )
        .expect("a failed set should produce a child");
    // Resolve the child so it actually contacts batchwatch (reports the outcome
    // of the retried batch) - the path a leak would ride out on.
    child.result().unwrap();
    bw.flush();

    let received = s.everything_we_received();
    assert!(!received.contains("SECRET-RESULT-BODY"), "a result body leaked");
    assert!(!received.contains("SECRET-RETRY-PROMPT"), "a retry payload leaked");
    // positive control: resolving the child DID report a job outcome for the model.
    assert!(received.contains("gpt-5.6-sol"), "the test is vacuous - nothing went out");
}
