//! # batchwatch
//!
//! Rust-klienten for [batchwatch](https://batchwatch.dev). Kun
//! standardbiblioteket - ingen crates, hverken til HTTP eller JSON. HTTP er
//! rullet i haanden over [`std::net::TcpStream`] (se [`http`]) og JSON i
//! [`json`], praecis som Go- og Java-klienterne holder sig til deres
//! standardbiblioteker.
//!
//! To regler former hele klienten:
//!
//! - **Den fejler aldrig opad.** Er batchwatch nede, langsom eller i stykker,
//!   maa kalderens batch-job ikke maerke det. Hver afsendelse sker paa en
//!   baggrundstraad med korte timeouts, og hver fejl bliver slugt. Det eneste
//!   synkrone kald er [`Batchwatch::should_batch`], og det giver kalderens egen
//!   default tilbage naar det ikke kan svare.
//! - **Den sender aldrig indhold.** Kroppen bygges fra en fast tilladelsesliste
//!   paa tolv felter (se [`fields::ALLOWED_FIELDS`] og [`fields::rens`]); der er
//!   intet felt at putte fritekst i.
//!
//! ```no_run
//! use batchwatch::{Batchwatch, Options, TrackOpts, DoneOpts, Advice};
//!
//! let bw = Batchwatch::new(Options::default().token("tk_..."));
//! if bw.should_batch("gpt-5.6-sol", Advice::default().max_wait("15m")) {
//!     // koe det
//! }
//! let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
//! t.done(DoneOpts::default().output_tokens(4519));
//! bw.flush();
//! ```

pub mod fields;
pub mod http;
pub mod json;

mod client;
mod spool;

pub use client::{Advice, Batchwatch, DoneOpts, Logger, Options, TrackOpts, Tracking};
pub use spool::{Record, Spool};

use std::sync::{Arc, Mutex, Once};

/// Klientens version, sendt i user-agent (`batchwatch-rust/<version>`).
pub const VERSION: &str = fields::VERSION;

/// Genvej der bruger en delt standard-klient, til at komme hurtigt i gang.
///
/// Mirror af Python's/Go's fri `track`. Bruger en proces-global klient med
/// alle defaults (`$BATCHWATCH_TOKEN` hvis sat).
///
/// `OnceLock` er foerst stabil i Rust 1.70; klienten skal koere paa 1.63, saa
/// vi bruger `Once` + en statisk `Mutex<Option<...>>`, som er stabilt siden
/// 1.0.
pub fn track(model: &str, opts: TrackOpts) -> Tracking {
    static INIT: Once = Once::new();
    // En raa statisk holder. Kun roert bag `INIT`/`Mutex`, saa den er sikker.
    static mut SHARED: Option<Mutex<Arc<Batchwatch>>> = None;
    INIT.call_once(|| {
        // SAFETY: `call_once` koerer denne blok praecis een gang og haender-off
        // foer nogen laeser `SHARED` nedenfor (samme `INIT`-hegn).
        unsafe {
            SHARED = Some(Mutex::new(Batchwatch::new(Options::default())));
        }
    });
    // SAFETY: `SHARED` er sat af `call_once` ovenfor og aendres aldrig igen;
    // herfra er den kun laest og indre-mutabiliteten ligger i `Mutex`.
    let cell = unsafe {
        SHARED
            .as_ref()
            .expect("SHARED er initialiseret af call_once")
    };
    let bw = cell.lock().unwrap_or_else(|e| e.into_inner()).clone();
    bw.track(model, opts)
}
