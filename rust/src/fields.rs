//! Tilladelseslisten, `rens`, `iso` og default-vaerdier fra miljoevariabler.
//!
//! De ligger samlet her fordi baade [`crate::client`] og [`crate::spool`]
//! deler nogle af dem (`MAX_BATCH`/`MAX_BYTES`) - een modul undgaar en
//! cirkulaer afhaengighed, praecis som `Fields.java` i Java-klienten og
//! `functions.php` i PHP-klienten.

use std::time::{SystemTime, UNIX_EPOCH};

use crate::json::Value;

/// Klientens version, sendt i user-agent.
pub const VERSION: &str = "0.1.0";

/// Hvor ofte vi hoejst proever at toemme spoolen af os selv (sekunder).
pub const SPOOL_INTERVAL_S: f64 = 60.0;

/// Hvor laenge afslutningen venter paa at start-kaldets id lander (sekunder).
/// Kun baggrundstraaden venter - kalderen er for laengst videre.
pub const ID_WAIT_S: f64 = 3.0;

/// Serverens loft paa een `POST /v1/calls/complete`.
pub const MAX_BATCH: usize = 500;

/// Loft paa spoolfilen. Er batchwatch nede i en uge, skal en travl pipeline
/// ikke fylde brugerens disk op. Naar loftet er naaet, tabes maalingen - og
/// det er det rigtige valg: hans maskine er ikke vores lager.
pub const MAX_BYTES: u64 = 5 * 1024 * 1024;

/// Feltnavne der maa forlade maskinen. Alt andet findes ikke i kroppen.
/// Testen `no_content.rs` holder listen fast. Samme felter som Python-,
/// Go-, Java-, TypeScript-, Ruby-, PHP- og .NET-klienterne.
///
/// De fire sidste (acted_verdict, deadline_s, quoted_p50_s, quoted_p90_s) er
/// udfaldsmaalingen (#101): raadet vi selv gav, haeftet paa den senere
/// afslutning saa SERVEREN kan sammenholde sin egen maalte varighed med hvad
/// vi lovede. Alt er tal og en beslutning vi selv traf - ingen ny PII.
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

/// Oversaet et max_wait til sekunder, eller `None` hvis vi ikke kan tyde det.
///
/// Kalderen skriver typisk "15m", "1h", "30s" eller "2d" - samme sprog som
/// `/v1/should-i-batch` selv tager imod. Et blankt tal laeses som sekunder.
/// Kan vi ikke tyde det, sender vi hellere `None` end et gaet (regel #30).
pub fn sekunder(max_wait: &str) -> Option<f64> {
    let s = max_wait.trim().to_ascii_lowercase();
    if s.is_empty() {
        return None;
    }
    let sidste = s.chars().last().unwrap();
    let (tal, mult) = match sidste {
        's' => (&s[..s.len() - 1], 1.0),
        'm' => (&s[..s.len() - 1], 60.0),
        'h' => (&s[..s.len() - 1], 3600.0),
        'd' => (&s[..s.len() - 1], 86400.0),
        _ => (s.as_str(), 1.0),
    };
    tal.trim().parse::<f64>().ok().map(|n| n * mult)
}

/// Er `name` paa tilladelseslisten?
pub fn is_allowed(name: &str) -> bool {
    ALLOWED_FIELDS.contains(&name)
}

/// Fjern alt der ikke staar paa tilladelseslisten.
///
/// Sidste stop foer netvaerket. Selv om ingen offentlig metode tager imod
/// fritekst, skal DENNE funktion vaere det sted man kan pege paa naar nogen
/// spoerger "hvordan ved I at en prompt ikke kan slippe ud". Raekkefoelgen
/// bevares, saa en `null` aldrig forsvinder undervejs.
pub fn rens(krop: Vec<(String, Value)>) -> Vec<(String, Value)> {
    krop.into_iter().filter(|(k, _)| is_allowed(k)).collect()
}

/// ISO-8601 UTC, sekundoploesning med et efterstillet `Z` - som de andre
/// klienter. `ts` er sekunder siden epoch.
pub fn iso(ts: f64) -> String {
    // Vi undgaar en dato-crate ved at regne den gregorianske dato ud i haanden
    // fra sekunder-siden-epoch. Formatet er fast: YYYY-MM-DDTHH:MM:SSZ.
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

/// Nuvaerende tid som sekunder siden epoch (float). Monotont er ikke noedvendigt
/// her - tidsstemplerne skal vaere vaegur-tid, og spool-intervallet taaler et
/// spring fint.
pub fn now_s() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Howard Hinnant's `civil_from_days`: dage-siden-epoch (1970-01-01) til
/// (aar, maaned, dag). Gaelder for hele det proleptiske gregorianske
/// kalenderomraade og haandterer skudaar korrekt uden en dato-crate.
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

/// Standard-URL: `$BATCHWATCH_URL` ellers `https://batchwatch.dev`.
pub fn standard_url() -> String {
    match std::env::var("BATCHWATCH_URL") {
        Ok(v) if !v.is_empty() => v,
        _ => "https://batchwatch.dev".to_string(),
    }
}

/// Standard-timeout i sekunder: `$BATCHWATCH_TIMEOUT` ellers `2.0`.
pub fn standard_timeout() -> f64 {
    match std::env::var("BATCHWATCH_TIMEOUT") {
        Ok(v) if !v.is_empty() => v.parse::<f64>().unwrap_or(2.0),
        _ => 2.0,
    }
}

/// Standard-spool-sti. `$BATCHWATCH_SPOOL` styrer den:
/// - sat og ikke-tom -> den sti
/// - sat og tom -> `None` (spooling fra)
/// - ikke sat -> en fil i temp-mappen
pub fn standard_spool() -> Option<String> {
    match std::env::var("BATCHWATCH_SPOOL") {
        Ok(v) => {
            if v.is_empty() {
                None // tom streng slaar spoolen fra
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
