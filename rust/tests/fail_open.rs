//! Det vigtigste krav: en batchwatch-outage maa aldrig stoppe brugerens job.
//!
//! Testene koerer mod en port ingen lytter paa, og mod en socket der lytter
//! men aldrig svarer. Ingen af delene maa vaere maerkbar for kalderen - hverken
//! som en fejl eller som en ventetid der betyder noget.

mod helper;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use batchwatch::{Advice, Batchwatch, DoneOpts, Options, TrackOpts};
use helper::{closed_port, BlackHole, FakeServer};

fn down_client(base: &str) -> Arc<Batchwatch> {
    Batchwatch::new(
        Options::default()
            .base_url(base)
            .timeout(0.5)
            .spool_disabled(),
    )
}

#[test]
fn track_does_not_fail_when_server_is_gone() {
    let bw = down_client(&closed_port());
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
    // Kalderens egen "rigtige" beregning skal koere uforstyrret.
    let result = 2 + 2;
    t.done(DoneOpts::default().output_tokens(5));
    bw.flush();
    assert_eq!(result, 4, "kalderens eget arbejde blev forstyrret");
}

#[test]
fn track_does_not_block_when_server_hangs() {
    let bh = BlackHole::start();
    let bw = down_client(&bh.url);

    let t0 = Instant::now();
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
    t.done(DoneOpts::default().output_tokens(5));
    let elapsed = t0.elapsed();

    // track()+done() er synkrone og maa koste ~intet: al netvaerks-I/O ligger
    // paa baggrundstraade.
    assert!(
        elapsed < Duration::from_millis(300),
        "track()+done() tog {:?} paa en haengende server - den blokerede kalderen",
        elapsed
    );
    bw.flush();
}

#[test]
fn callers_own_error_escapes_measure() {
    let bw = down_client(&closed_port());
    let ran: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
    let ran_c = Arc::clone(&ran);

    let result: Result<(), &str> = bw.measure(
        "gpt-5.6-sol",
        TrackOpts::default().input_tokens(10),
        move |_t| {
            ran_c.store(true, Ordering::SeqCst);
            Err("kalderens egen fejl")
        },
    );

    assert_eq!(
        result,
        Err("kalderens egen fejl"),
        "measure slugte kalderens fejl"
    );
    assert!(ran.load(Ordering::SeqCst), "blokken koerte ikke");
    bw.flush();
}

#[test]
fn should_batch_returns_caller_fallback() {
    let bw = down_client(&closed_port());
    // Default fallback er false naar vi ikke kan svare.
    assert!(
        !bw.should_batch("gpt-5.6-sol", Advice::default().max_wait("15m")),
        "default fallback skal vaere false naar vi ikke kan svare"
    );
    // Kalderens egen fallback=true skal komme tilbage.
    assert!(
        bw.should_batch(
            "gpt-5.6-sol",
            Advice::default().max_wait("15m").fallback(true)
        ),
        "kalderens fallback=true blev ikke returneret"
    );
    bw.flush();
}

#[test]
fn should_batch_holds_timeout_when_server_hangs() {
    let bh = BlackHole::start();
    let bw = down_client(&bh.url);

    let t0 = Instant::now();
    let got = bw.should_batch("gpt-5.6-sol", Advice::default());
    let elapsed = t0.elapsed();

    assert!(!got, "en haengende server skal give fallback (false)");
    // Det er det ene synkrone kald, saa det VENTER - men kun op til timeouten,
    // aldrig hele hanget.
    assert!(
        elapsed < Duration::from_secs(3),
        "should_batch ventede {:?} paa en doed server",
        elapsed
    );
    bw.flush();
}

#[test]
fn advice_and_wait_now_return_none() {
    let bw = down_client(&closed_port());
    assert!(
        bw.advice("gpt-5.6-sol", &Advice::default()).is_none(),
        "advice skal vaere None paa en doed server"
    );
    assert!(
        bw.wait_now("gpt-5.6-sol", "", "").is_none(),
        "wait_now skal vaere None paa en doed server"
    );
    bw.flush();
}

#[test]
fn http_500_from_a_live_server_is_also_swallowed() {
    let s = FakeServer::start();
    s.set_reply("/v1", batchwatch::json::object(vec![]));
    s.set_status("/v1", 500);

    let bw = Batchwatch::new(
        Options::default()
            .base_url(&s.url)
            .timeout(1.0)
            .spool_disabled(),
    );
    assert!(
        !bw.should_batch("gpt-5.6-sol", Advice::default()),
        "en 500 skal give fallback, ikke true"
    );
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
    t.done(DoneOpts::default().output_tokens(5));
    bw.flush(); // maa ikke paniere eller haenge
}

#[test]
fn disabled_sends_nothing() {
    let s = FakeServer::start();
    let bw = Batchwatch::new(
        Options::default()
            .base_url(&s.url)
            .enabled(false)
            .spool_disabled(),
    );
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
    t.done(DoneOpts::default().output_tokens(5));
    bw.flush();
    // Giv en evt. (ikke-eksisterende) baggrundstraad et kort vindue.
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        s.all_calls().len(),
        0,
        "en deaktiveret klient sendte requests, forventede 0"
    );
}

/// Vagten der giver alle testene ovenfor deres taender: en klient der aldrig
/// sendte noget ville ogsaa bestaa dem alle. Dette beviser at fake-serveren
/// FAKTISK ser kaldene under en normal koersel.
#[test]
fn positive_control_server_is_otherwise_called() {
    let s = FakeServer::start();
    let bw = Batchwatch::new(
        Options::default()
            .base_url(&s.url)
            .timeout(2.0)
            .spool_disabled(),
    );
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
    t.done(DoneOpts::default().output_tokens(5));
    bw.flush();

    assert!(
        !s.calls_to("/v1/calls", "POST").is_empty(),
        "ingen POST /v1/calls naaede serveren"
    );
    assert!(
        !s.calls_to("/v1/calls/c_", "PATCH").is_empty(),
        "ingen PATCH /v1/calls/c_... naaede serveren"
    );
}
