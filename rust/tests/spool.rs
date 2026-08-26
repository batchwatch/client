//! Spoolen: maalinger gaar ikke tabt fordi netvaerket var nede.
//!
//! Det er praecis naar netvaerket driller at en maaling er interessant, saa det
//! er praecis der en klient uden en spool taber det den ellers ville have vidst.

mod helper;

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use batchwatch::json::Value;
use batchwatch::{Batchwatch, DoneOpts, Options, Record, Spool, TrackOpts};
use helper::{closed_port, field, lines, temp_spool, FakeServer};

fn spooling_client(base: &str, path: &str) -> Arc<Batchwatch> {
    Batchwatch::new(
        Options::default()
            .base_url(base)
            .token("tk_test")
            .timeout(0.5)
            .spool(path),
    )
}

fn rec(pairs: Vec<(&str, Value)>) -> Record {
    pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect()
}

#[test]
fn measurement_lands_on_disk_when_server_is_down() {
    let path = temp_spool("lands-on-disk");
    let bw = spooling_client(&closed_port(), &path);
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    t.done(DoneOpts::default().output_tokens(4519));
    bw.flush();

    let recs = lines(&path);
    assert_eq!(recs.len(), 1, "forventede 1 spoolet post, fik {}", recs.len());
    let p = &recs[0];
    // Hele maalingen skal vaere der - ellers kan /v1/calls/complete ikke tage
    // imod den senere.
    assert_eq!(field(p, "model"), Some(&Value::Str("gpt-5.6-sol".to_string())));
    assert_eq!(field(p, "provider"), Some(&Value::Str("openai".to_string())));
    assert_eq!(field(p, "mode"), Some(&Value::Str("batch".to_string())));
    assert_eq!(field(p, "input_tokens"), Some(&Value::Int(9720)));
    assert_eq!(field(p, "output_tokens"), Some(&Value::Int(4519)));
    assert_eq!(field(p, "status"), Some(&Value::Str("completed".to_string())));
    let started = field(p, "started_at").and_then(|v| v.as_str()).unwrap_or("");
    assert!(
        started.ends_with('Z') && !started.is_empty(),
        "started_at skal vaere en Z-termineret ISO-streng, fik {:?}",
        started
    );
    let ended = field(p, "ended_at").and_then(|v| v.as_str()).unwrap_or("");
    assert!(
        ended.ends_with('Z') && !ended.is_empty(),
        "ended_at skal vaere en Z-termineret ISO-streng, fik {:?}",
        ended
    );
}

#[test]
fn spooled_is_sent_later() {
    let path = temp_spool("sent-later");
    let down = spooling_client(&closed_port(), &path);
    for _ in 0..3 {
        let t = down.track("gpt-5.6-sol", TrackOpts::default().input_tokens(100));
        t.done(DoneOpts::default().output_tokens(40));
    }
    down.flush();
    assert_eq!(lines(&path).len(), 3, "forventede 3 poster spoolet");

    let s = FakeServer::start();
    let up = Batchwatch::new(
        Options::default()
            .base_url(&s.url)
            .token("tk_test")
            .timeout(2.0)
            .spool(&path),
    );
    assert_eq!(
        up.flush_spool(None),
        3,
        "flush_spool skulle rapportere 3 accepteret"
    );

    let complete = s.calls_to("/v1/calls/complete", "POST");
    assert_eq!(complete.len(), 1, "forventede praecis een bulk-POST");
    let arr = complete[0].body.as_ref().and_then(|b| b.as_array());
    assert!(
        arr.map(|a| a.len()) == Some(3),
        "bulk-POST-kroppen skulle vaere et 3-element array, fik {:?}",
        complete[0].body
    );
    assert_eq!(
        complete[0].headers.get("authorization").map(|s| s.as_str()),
        Some("Bearer tk_test"),
        "bulk-POST skulle baere token'en"
    );
    assert!(
        !std::path::Path::new(&path).exists(),
        "spoolfilen skal vaere vaek efter en fuld toemning"
    );
    let pending = format!("{}.pending", path);
    assert!(
        !std::path::Path::new(&pending).exists(),
        "pending-filen skal vaere vaek efter en fuld toemning"
    );
}

#[test]
fn failed_send_loses_nothing() {
    let path = temp_spool("failed-send");
    let sp = Spool::new(&path);
    sp.append(&rec(vec![("model", Value::Str("m".to_string())), ("input_tokens", Value::Int(1))]));
    sp.append(&rec(vec![("model", Value::Str("m".to_string())), ("input_tokens", Value::Int(2))]));

    let bw = spooling_client(&closed_port(), &path);
    assert_eq!(bw.flush_spool(None), 0, "en fejlet toemning skal accepte 0");

    let pending = format!("{}.pending", path);
    assert_eq!(
        lines(&pending).len(),
        2,
        "de to poster skal holdes i .pending"
    );
    // ... og det naeste forsoeg tager dem med igen.
    assert_eq!(Spool::new(&path).size(), 2, "size() skal stadig se 2");
}

#[test]
fn without_token_there_is_no_spool() {
    // /v1/calls/complete kraever en noegle. En fil vi aldrig kan sende er ikke
    // datasikkerhed, det er en disklaek - saa vi lader vaere.
    let path = temp_spool("no-token");
    let bw = Batchwatch::new(
        Options::default()
            .base_url(&closed_port())
            .timeout(0.5)
            .spool(&path),
    );
    assert!(!bw.spool_active(), "ingen token betyder ingen spool");
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
    t.done(DoneOpts::default().output_tokens(5));
    bw.flush();
    assert!(
        !std::path::Path::new(&path).exists(),
        "ingen spoolfil skulle vaere skrevet uden en token"
    );
}

#[test]
fn spool_can_be_turned_off() {
    let bw = Batchwatch::new(
        Options::default()
            .base_url(&closed_port())
            .token("tk_test")
            .timeout(0.5)
            .spool_disabled(),
    );
    assert!(!bw.spool_active(), "spool_disabled skal lade spoolen vaere inaktiv");
    assert_eq!(bw.flush_spool(None), 0, "flush_spool uden spool skal vaere 0");
}

#[test]
fn spool_has_a_cap() {
    // En uges outage maa ikke fylde brugerens disk.
    let path = temp_spool("cap");
    let sp = Spool::with_max_bytes(&path, 100);
    assert!(
        sp.append(&rec(vec![("model", Value::Str("m".repeat(150)))])),
        "foerste (store) append skal stadig lande - loftet tjekkes foer, ikke efter"
    );
    assert!(
        !sp.append(&rec(vec![("model", Value::Str("een mere".to_string()))])),
        "append forbi loftet skal afvises"
    );
    assert_eq!(
        lines(&path).len(),
        1,
        "kun den foerste post skal ligge paa disken"
    );
}

#[test]
fn half_line_after_crash_does_not_cost_the_rest() {
    let path = temp_spool("half-line");
    let sp = Spool::new(&path);
    sp.append(&rec(vec![("model", Value::Str("a".to_string()))]));

    // Simuler et nedbrud midt i en skrivning: haeft en halv linje paa i haanden.
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        f.write_all(br#"{"model": "b", "inp"#).unwrap();
    }

    sp.append(&rec(vec![("model", Value::Str("c".to_string()))]));
    let recs = sp.take();
    let models: Vec<String> = recs
        .iter()
        .filter_map(|r| field(r, "model").and_then(|v| v.as_str()).map(|s| s.to_string()))
        .collect();
    // Den halve linje "b" springes over; "a" og "c" overlever.
    assert_eq!(
        models,
        vec!["a".to_string(), "c".to_string()],
        "forventede [a c] efter et nedbrud midt i en skrivning, fik {:?}",
        models
    );
}

#[test]
fn concurrent_finishes_do_not_lose_measurements() {
    // Samme regression som Python-klienten havde: "find enden af filen, skriv"
    // er ikke atomart. Her er skrivningen guardet af en Mutex og en enkelt
    // write, men testen skal fange det hvis nogen senere braekker det.
    let path = temp_spool("concurrent");
    let sp = Arc::new(Spool::new(&path));
    let mut handles = Vec::new();
    for i in 0..40u64 {
        let sp = Arc::clone(&sp);
        handles.push(thread::spawn(move || {
            sp.append(&rec(vec![
                ("model", Value::Str("gpt-5.6-sol".to_string())),
                ("input_tokens", Value::Int(i as i64)),
            ]));
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let recs = lines(&path);
    assert_eq!(
        recs.len(),
        40,
        "forventede at alle 40 samtidige appends overlevede, fik {}",
        recs.len()
    );
    let mut got: Vec<i64> = recs
        .iter()
        .filter_map(|r| field(r, "input_tokens").and_then(|v| v.as_i64()))
        .collect();
    got.sort_unstable();
    for (i, v) in got.iter().enumerate() {
        assert_eq!(
            *v, i as i64,
            "en maaling gik tabt eller blev dubleret: indeks {} = {}",
            i, v
        );
    }
}

#[test]
fn drains_itself_when_network_returns() {
    // Brugeren der aldrig kalder flush_spool skal ogsaa faa sine data ud. Vi
    // proever lige efter et vellykket kald - for saa VED vi at netvaerket er
    // oppe.
    let path = temp_spool("self-drain");
    let sp = Spool::new(&path);
    sp.append(&rec(vec![
        ("provider", Value::Str("openai".to_string())),
        ("model", Value::Str("gpt-5.6-sol".to_string())),
        ("mode", Value::Str("batch".to_string())),
        ("input_tokens", Value::Int(100)),
        ("output_tokens", Value::Null),
        ("status", Value::Str("completed".to_string())),
        ("started_at", Value::Str("2026-08-25T10:00:00Z".to_string())),
        ("ended_at", Value::Str("2026-08-25T10:04:00Z".to_string())),
    ]));

    let s = FakeServer::start();
    let bw = Batchwatch::new(
        Options::default()
            .base_url(&s.url)
            .token("tk_test")
            .timeout(2.0)
            .spool(&path),
    );
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
    t.done(DoneOpts::default().output_tokens(5));
    bw.flush();

    // Selv-toemningen koerer inde i start-kaldets baggrundstraad, som selv
    // fyrer mere baggrundsarbejde; flush venter paa dem der var registreret
    // paa flush-tidspunktet, saa vi poller efter den observerbare bivirkning.
    assert!(
        s.wait_for(
            || !s.calls_to("/v1/calls/complete", "POST").is_empty(),
            Duration::from_secs(3)
        ),
        "spoolen toemte ikke sig selv efter et vellykket kald"
    );
    assert!(
        s.wait_for(
            || !std::path::Path::new(&path).exists(),
            Duration::from_secs(3)
        ),
        "spoolfilen skulle vaere vaek efter en selv-toemning"
    );
}
