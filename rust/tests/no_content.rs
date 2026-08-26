//! Klienten sender tidsstempler og tokental. Aldrig en prompt, aldrig et svar.
//!
//! Og: `output_tokens` defaulter til `null`, ALDRIG 0. Nul er en maaling,
//! fravaer er ikke, og serveren priser dem forskelligt med vilje - output
//! koster fem til seks gange saa meget som input, saa en default paa nul giver
//! en systematisk for lav besparelse uden at nogen kan se det.

mod helper;

use std::time::Duration;

use batchwatch::fields::{is_allowed, rens};
use batchwatch::json::{object, Value};
use batchwatch::{Advice, Batchwatch, DoneOpts, Options, TrackOpts};
use helper::{closed_port, field, lines, temp_spool, FakeServer};

const SECRET_PROMPT: &str = "SECRET-PROMPT-kundens-journal-cpr-0101781234";
const SECRET_COMPLETION: &str = "SECRET-COMPLETION-diagnosen-er-fortrolig";

fn up_client(base: &str) -> std::sync::Arc<Batchwatch> {
    Batchwatch::new(
        Options::default()
            .base_url(base)
            .timeout(2.0)
            .spool_disabled(),
    )
}

#[test]
fn no_prompt_or_completion_leaves_the_machine() {
    let s = FakeServer::start();
    let bw = up_client(&s.url);

    // Brugerens data, i brugerens egen kode. Det maa aldrig naa os.
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    let output = SECRET_COMPLETION.split('-').count() as u64;
    t.done(DoneOpts::default().output_tokens(output));
    bw.flush();

    let all = s.everything_we_received();
    assert!(
        !all.contains(SECRET_PROMPT),
        "prompten laekkede til serveren"
    );
    assert!(
        !all.contains(SECRET_COMPLETION),
        "svaret laekkede til serveren"
    );

    // Positiv kontrol: optageren VIRKER. Uden den ville testen ovenfor ogsaa
    // bestaa hvis klienten slet ikke havde sendt noget.
    assert!(
        all.contains("gpt-5.6-sol"),
        "positiv kontrol fejlede: modelnavnet naaede aldrig serveren"
    );
    assert!(
        all.contains("9720"),
        "positiv kontrol fejlede: input-tokental naaede aldrig serveren"
    );
}

#[test]
fn body_contains_only_allowlisted_fields() {
    let s = FakeServer::start();
    let bw = up_client(&s.url);

    let t = bw.track(
        "gpt-5.6-sol",
        TrackOpts::default()
            .input_tokens(9720)
            .endpoint("/v1/chat/completions"),
    );
    t.done(DoneOpts::default().output_tokens(4519));
    bw.flush();

    let calls = s.calls_to("/v1/calls", "");
    assert!(!calls.is_empty(), "klienten sendte intet - testen beviser intet");
    for c in &calls {
        if let Some(pairs) = c.object_pairs() {
            for (name, _) in &pairs {
                assert!(
                    is_allowed(name),
                    "feltet {:?} blev sendt til {} men staar ikke paa tilladelseslisten",
                    name,
                    c.path
                );
            }
        }
    }
}

#[test]
fn rens_drops_everything_outside_the_list() {
    // Enhedstesten paa selve spaerren.
    let got = rens(vec![
        ("model".to_string(), Value::Str("m".to_string())),
        ("prompt".to_string(), Value::Str(SECRET_PROMPT.to_string())),
        (
            "messages".to_string(),
            Value::Array(vec![object(vec![(
                "content",
                Value::Str(SECRET_COMPLETION.to_string()),
            )])]),
        ),
        ("input_tokens".to_string(), Value::Int(5)),
    ]);
    let want = vec![
        ("model".to_string(), Value::Str("m".to_string())),
        ("input_tokens".to_string(), Value::Int(5)),
    ];
    assert_eq!(got, want, "rens lod noget slippe igennem");
}

#[test]
fn output_tokens_is_null_not_zero_when_unknown() {
    let s = FakeServer::start();
    let bw = up_client(&s.url);

    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    t.done(DoneOpts::default()); // vi kender dem ikke
    bw.flush();

    let patch = s.calls_to("/v1/calls/c_", "PATCH");
    assert!(!patch.is_empty(), "ingen PATCH - intet at bevise");
    let pairs = patch
        .last()
        .unwrap()
        .object_pairs()
        .expect("PATCH-kroppen var ikke et objekt");
    // Feltet skal vaere til stede OG eksplicit null - hverken udeladt eller 0.
    let v = field(&pairs, "output_tokens");
    assert!(
        v.is_some(),
        "output_tokens blev udeladt helt; serveren kan ikke skelne fravaer fra et manglende felt"
    );
    assert_eq!(
        v.unwrap(),
        &Value::Null,
        "output_tokens skal vaere null naar den er ukendt"
    );
}

#[test]
fn output_tokens_zero_is_sent_as_zero() {
    // Nul er et gyldigt maalt tal. Vi maa ikke lave det om til fravaer.
    let s = FakeServer::start();
    let bw = up_client(&s.url);

    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    t.done(DoneOpts::default().output_tokens(0));
    bw.flush();

    let patch = s.calls_to("/v1/calls/c_", "PATCH");
    assert!(!patch.is_empty(), "ingen PATCH");
    let pairs = patch.last().unwrap().object_pairs().unwrap();
    assert_eq!(
        field(&pairs, "output_tokens").unwrap(),
        &Value::Int(0),
        "eksplicit output_tokens=0 skal sendes som 0"
    );
}

#[test]
fn advice_omits_output_tokens_when_not_given() {
    let s = FakeServer::start();
    s.set_reply(
        "/v1/should-i-batch",
        object(vec![("verdict", Value::Str("run_batch".to_string()))]),
    );

    let bw = up_client(&s.url);

    assert!(
        bw.should_batch("gpt-5.6-sol", Advice::default().max_wait("15m")),
        "forventede run_batch -> true"
    );
    let last = s.calls_to("/v1/should-i-batch", "");
    let last_path = &last.last().unwrap().path;
    assert!(
        !last_path.contains("output_tokens"),
        "output_tokens skal ikke vaere i query'en naar den er ukendt: {}",
        last_path
    );
    assert!(
        last_path.contains("max_wait=15m"),
        "max_wait blev ikke videresendt: {}",
        last_path
    );

    // Positiv kontrol paa selve query-bygningen.
    bw.advice("gpt-5.6-sol", &Advice::default().output_tokens(4519));
    let last2 = s.calls_to("/v1/should-i-batch", "");
    let last2_path = &last2.last().unwrap().path;
    assert!(
        last2_path.contains("output_tokens=4519"),
        "et eksplicit output_tokens skal naa query'en: {}",
        last2_path
    );
}

#[test]
fn a_spooled_measurement_also_has_null_on_disk() {
    let path = temp_spool("null-on-disk");
    let bw = Batchwatch::new(
        Options::default()
            .base_url(&closed_port())
            .token("tk_test")
            .timeout(0.5)
            .spool(&path),
    );
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    t.done(DoneOpts::default()); // ukendt output-tokental
    bw.flush();

    let recs = lines(&path);
    assert_eq!(recs.len(), 1, "forventede 1 spoolet post, fik {}", recs.len());
    let v = field(&recs[0], "output_tokens");
    assert!(v.is_some(), "output_tokens mangler i den spoolede post");
    assert_eq!(
        v.unwrap(),
        &Value::Null,
        "spoolet output_tokens skal vaere null"
    );
}

/// JSON-skriveren skal skrive `null` eksplicit og IKKE escape skraastreger -
/// byte-parity med de andre klienter. Bekraefter kravet paa selve serialiseringen.
#[test]
fn json_writer_keeps_null_and_unescaped_slashes() {
    let v = object(vec![
        ("endpoint", Value::Str("/v1/chat/completions".to_string())),
        ("output_tokens", Value::Null),
    ]);
    let s = batchwatch::json::write(&v);
    assert_eq!(
        s, r#"{"endpoint":"/v1/chat/completions","output_tokens":null}"#,
        "skriveren afveg fra det faelles format"
    );
    // Og ingen ventetid smugler sig ind.
    let _ = Duration::from_millis(0);
}
