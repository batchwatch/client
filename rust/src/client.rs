//! batchwatch-klienten.
//!
//! To regler former denne fil.
//!
//! **Den fejler aldrig opad.** Er batchwatch nede, langsom eller i stykker,
//! maa kalderens batch-job ikke maerke det. Hvert netvaerkskald sker paa en
//! baggrundstraad (`std::thread::spawn`) med en kort read/write-timeout paa
//! socket'en og en bundet connect, og hver fejl bliver slugt og sendt til den
//! valgfri debug-logger. Den eneste fejl der nogensinde forlader dette modul
//! er kalderens egen.
//!
//! **Den sender aldrig indhold.** Prompts, svar, systemprompter, tool-kald,
//! filnavne - intet af det. Kroppen bygges fra en fast tilladelsesliste af
//! felter: provider, model, mode, endpoint, request-antal, tokental og
//! tidsstempler. Der er intet felt at putte tekst i, per konstruktion.
//!
//! ```no_run
//! use batchwatch::{Batchwatch, Options, TrackOpts, DoneOpts, Advice};
//!
//! let bw = Batchwatch::new(Options::default().token("tk_..."));
//!
//! // 1) foer du sender: hoerer det her til i koeen?
//! if bw.should_batch("gpt-5.6-sol", Advice::default().max_wait("15m")) {
//!     // job = client.batches.create(...)
//! } else {
//!     // answer = client.chat.completions.create(...)
//! }
//!
//! // 2) maal det
//! let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
//! // ... vent paa jobbet ...
//! t.done(DoneOpts::default().output_tokens(4519));
//! bw.flush();
//! ```

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::fields::{self, ID_WAIT_S, MAX_BATCH, SPOOL_INTERVAL_S, VERSION};
use crate::http;
use crate::json::{self, Value};
use crate::spool::{Record, Spool};

/// En debug-logger. Kaldes ved hver slugt fejl; intet printes ellers.
pub type Logger = Arc<dyn Fn(&str) + Send + Sync>;

/// Opsaetning af en [`Batchwatch`]-klient. Byg med `Options::default()` og kaed
/// felterne paa - Rust har ingen navngivne argumenter, saa en lille builder
/// giver den samme laesbarhed som Python's keyword-argumenter.
pub struct Options {
    token: Option<String>,
    base_url: Option<String>,
    timeout: Option<f64>,
    enabled: bool,
    logger: Option<Logger>,
    // Sti-tilstand: `Unset` -> default; `Off` -> spooling fra; `Path(p)` -> p.
    spool: SpoolChoice,
}

enum SpoolChoice {
    Unset,
    Off,
    Path(String),
}

impl Default for Options {
    fn default() -> Self {
        Options {
            token: None,
            base_url: None,
            timeout: None,
            enabled: true,
            logger: None,
            spool: SpoolChoice::Unset,
        }
    }
}

impl Options {
    /// API-noeglen. Falder tilbage til `$BATCHWATCH_TOKEN`. Valgfri for at
    /// maale, paakraevet for at genafspille en spool.
    pub fn token(mut self, v: impl Into<String>) -> Self {
        self.token = Some(v.into());
        self
    }

    /// Base-URL. Default `$BATCHWATCH_URL` ellers `https://batchwatch.dev`.
    pub fn base_url(mut self, v: impl Into<String>) -> Self {
        self.base_url = Some(v.into());
        self
    }

    /// Sekunder pr. HTTP-kald. Default `$BATCHWATCH_TIMEOUT` ellers `2.0`.
    pub fn timeout(mut self, secs: f64) -> Self {
        self.timeout = Some(secs);
        self
    }

    /// `false` goer hvert netvaerkskald til en no-op.
    pub fn enabled(mut self, v: bool) -> Self {
        self.enabled = v;
        self
    }

    /// En debug-logger for slugte fejl.
    pub fn logger(mut self, f: Logger) -> Self {
        self.logger = Some(f);
        self
    }

    /// Sti til spoolfilen.
    pub fn spool(mut self, path: impl Into<String>) -> Self {
        self.spool = SpoolChoice::Path(path.into());
        self
    }

    /// Slaa spooling fra uanset alt andet.
    pub fn spool_disabled(mut self) -> Self {
        self.spool = SpoolChoice::Off;
        self
    }
}

/// Klienten. Hver afsendelse er ikke-blokerende og fejler aabent.
pub struct Batchwatch {
    token: Option<String>,
    base: String,
    timeout: Duration,
    enabled: bool,
    logger: Logger,
    spool: Option<Arc<Spool>>,

    // Baggrundstraade, saa `flush()` kan vente paa dem. Ryddes op efterhaanden.
    threads: Mutex<Vec<JoinHandle<()>>>,
    // Sidste selv-toemning af spoolen (monoton). Guarder een-pr-minut.
    spool_last: Mutex<Option<Instant>>,
    // Sidste raad pr. model (#101). Naar should_batch svarer, gemmer vi her
    // hvad vi anbefalede + de citerede percentiler, saa den NAESTE afslutning
    // for samme model kan haefte dem paa. Korrelationen er en dokumenteret
    // tilnaermelse: seneste-raad-pr-model, ikke pr-job.
    raad: Mutex<std::collections::HashMap<String, Raad>>,
}

/// Det raad vi gav for en model, gemt til den senere afslutning (#101).
#[derive(Clone)]
struct Raad {
    acted_verdict: bool,
    /// max_wait kalderen spurgte om, i sekunder. `None` hvis vi ikke kunne tyde det.
    deadline_s: Option<f64>,
    quoted_p50_s: Option<f64>,
    quoted_p90_s: Option<f64>,
}

impl Raad {
    /// De felter der maa haeftes paa en afslutning (#101). Kun ikke-`None`
    /// vaerdier kommer med: mangler en percentil eller en frist, UDELADES
    /// feltet helt - vi opfinder ikke et nul (regel #30).
    fn udfaldsfelter(&self) -> Vec<(String, Value)> {
        let mut ud: Vec<(String, Value)> =
            vec![("acted_verdict".to_string(), Value::Bool(self.acted_verdict))];
        if let Some(v) = self.deadline_s {
            ud.push(("deadline_s".to_string(), Value::Float(v)));
        }
        if let Some(v) = self.quoted_p50_s {
            ud.push(("quoted_p50_s".to_string(), Value::Float(v)));
        }
        if let Some(v) = self.quoted_p90_s {
            ud.push(("quoted_p90_s".to_string(), Value::Float(v)));
        }
        ud
    }
}

impl Batchwatch {
    /// Byg en klient. `enabled` er sand som default.
    pub fn new(o: Options) -> Arc<Self> {
        let token = o
            .token
            .or_else(|| std::env::var("BATCHWATCH_TOKEN").ok())
            .filter(|t| !t.is_empty());

        let base = o
            .base_url
            .unwrap_or_else(fields::standard_url)
            .trim_end_matches('/')
            .to_string();

        let timeout_s = o.timeout.unwrap_or_else(fields::standard_timeout);
        let timeout = Duration::from_secs_f64(if timeout_s > 0.0 { timeout_s } else { 2.0 });

        let logger: Logger = o.logger.unwrap_or_else(|| Arc::new(|_: &str| {}));

        // Sti: `Unset` -> default; `Off` -> fra; `Path` -> den oplyste sti.
        let sti: Option<String> = match o.spool {
            SpoolChoice::Unset => fields::standard_spool(),
            SpoolChoice::Off => None,
            SpoolChoice::Path(p) => Some(p),
        };

        // Uden noegle kan /v1/calls/complete ikke tage imod, saa en spoolfil
        // ville aldrig kunne sendes. Saa lader vi vaere med at skrive den.
        let spool = match (&sti, &token) {
            (Some(path), Some(_)) => {
                let mut s = Spool::new(path);
                let lg = logger.clone();
                s.set_logger(Box::new(move |m| lg(m)));
                Some(Arc::new(s))
            }
            _ => {
                if sti.is_some() && token.is_none() {
                    logger(
                        "batchwatch: ingen token - spool slaaet fra \
                         (/v1/calls/complete kraever en noegle)",
                    );
                }
                None
            }
        };

        Arc::new(Batchwatch {
            token,
            base,
            timeout,
            enabled: o.enabled,
            logger,
            spool,
            threads: Mutex::new(Vec::new()),
            spool_last: Mutex::new(None),
            raad: Mutex::new(std::collections::HashMap::new()),
        })
    }

    /// Om spooling er aktivt (token til stede og en sti valgt).
    pub fn spool_active(&self) -> bool {
        self.spool.is_some()
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn token(&self) -> Option<&str> {
        self.token.as_deref()
    }

    // ------------------------------------------------------------ kerne

    /// Eet HTTP-kald. Returnerer `Err` ved fejl - kun de offentlige metoder
    /// sluger. Svaret parses til et objekt (`None` ved tom krop).
    fn call(
        &self,
        path: &str,
        method: &str,
        body: Option<&Value>,
        timeout: Option<Duration>,
    ) -> Result<Option<Value>, http::HttpError> {
        let to = timeout.unwrap_or(self.timeout);
        let data = body.map(json::write);
        let ua = format!("batchwatch-rust/{}", VERSION);
        let url = format!("{}{}", self.base, path);
        let res = http::request(
            method,
            &url,
            data.as_deref(),
            self.token.as_deref(),
            &ua,
            to,
        )?;
        if !(200..300).contains(&res.status) {
            return Err(http::HttpError(format!("HTTP {}", res.status)));
        }
        if res.body.trim().is_empty() {
            Ok(None)
        } else {
            Ok(json::read_object(&res.body))
        }
    }

    /// Koer `fn` paa en baggrundstraad. Fejl bliver slugt - dette maa aldrig
    /// tage kalderens eget kald ned med sig.
    fn background<F>(self: &Arc<Self>, f: F)
    where
        F: FnOnce(Arc<Batchwatch>) + Send + 'static,
    {
        if !self.enabled {
            return;
        }
        let me = Arc::clone(self);
        let handle = thread::spawn(move || {
            f(me);
        });
        let mut guard = self.threads.lock().unwrap_or_else(|e| e.into_inner());
        // Ryd op i faerdige traade, saa listen ikke vokser uden ende.
        guard.retain(|h| !h.is_finished());
        guard.push(handle);
    }

    /// Vent paa udestaaende afsendelser. Kald det foer processen slutter.
    pub fn flush(&self) {
        // Traek listen ud under laasen og join udenfor, saa en baggrundstraad
        // der selv rydder op ikke deadlocker mod os.
        let handles: Vec<JoinHandle<()>> = {
            let mut guard = self.threads.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *guard)
        };
        for h in handles {
            let _ = h.join();
        }
    }

    // -------------------------------------------------------- beslutning

    /// Hvad koeen laver lige nu, eller `None` hvis vi ikke kan sige det.
    pub fn wait_now(&self, model: &str, provider: &str, mode: &str) -> Option<Value> {
        let provider = if provider.is_empty() { "openai" } else { provider };
        let mode = if mode.is_empty() { "batch" } else { mode };
        let q = format!(
            "/v1/wait?provider={}&model={}&mode={}",
            enc(provider),
            enc(model),
            enc(mode)
        );
        match self.call(&q, "GET", None, None) {
            Ok(Some(r)) => {
                if r.get("verdict").and_then(|v| v.as_str()) == Some("insufficient_data") {
                    None
                } else {
                    Some(r)
                }
            }
            Ok(None) => None,
            Err(e) => {
                (self.logger)(&format!("batchwatch wait fejlede: {}", e));
                None
            }
        }
    }

    /// Hele dommen. Returnerer `None` hvis vi ikke kan svare.
    ///
    /// `output_tokens` er som regel UKENDT paa dette tidspunkt - modellen
    /// bestemmer dem. Defaulten er derfor `None`, ikke nul. At sende nul ville
    /// faa serveren til at regne besparelsen paa nul output, og output koster
    /// fem til seks gange saa meget som input: svaret ville vaere systematisk
    /// for lavt, uden at nogen kan se det. Kender du et loft, saa send
    /// `max_tokens`.
    pub fn advice(&self, model: &str, a: &Advice) -> Option<Value> {
        let provider = a.provider.as_deref().unwrap_or("openai");
        let risk = a.risk.as_deref().unwrap_or("p90");
        let mut q = format!(
            "/v1/should-i-batch?provider={}&model={}&risk={}",
            enc(provider),
            enc(model),
            enc(risk)
        );
        if let Some(v) = a.input_tokens {
            q.push_str(&format!("&input_tokens={}", v));
        }
        if let Some(v) = a.output_tokens {
            q.push_str(&format!("&output_tokens={}", v));
        }
        if let Some(v) = a.max_tokens {
            q.push_str(&format!("&max_tokens={}", v));
        }
        if let Some(w) = &a.max_wait {
            q.push_str(&format!("&max_wait={}", enc(w)));
        }
        match self.call(&q, "GET", None, None) {
            Ok(r) => r,
            Err(e) => {
                (self.logger)(&format!("batchwatch advice fejlede: {}", e));
                None
            }
        }
    }

    /// true/false. Ved enhver tvivl faar du din default (`a.fallback`) tilbage.
    ///
    /// Vi gaetter aldrig paa kalderens vegne: kan vi ikke svare, faar kalderen
    /// sin egen forudbestemte vaerdi. Defaulten er `false` - "koer det
    /// synkront" - som er den sikre maade at tage fejl paa, for et synkront
    /// kald koster bare mere, mens en uventet otte-timers koe kan tage et
    /// produkt ned. Dette er det ENESTE synkrone kald i klienten.
    pub fn should_batch(&self, model: &str, a: Advice) -> bool {
        let fallback = a.fallback;
        match self.advice(model, &a) {
            None => fallback,
            Some(r) => {
                let svar = match r.get("verdict").and_then(|v| v.as_str()) {
                    Some("run_batch") => true,
                    Some("run_sync") | Some("batch_at") => false,
                    _ => fallback,
                };
                self.husk_raad(model, svar, a.max_wait.as_deref(), &r);
                svar
            }
        }
    }

    /// Gem det raad vi lige gav for DENNE model (#101). Kun tal og vores egen
    /// beslutning ender her - intet brugerdata. De citerede percentiler tages
    /// fra serverens svar; mangler et af dem, gemmer vi `None` og haefter det
    /// simpelthen ikke paa (regel #30: intet opfundet 0).
    fn husk_raad(&self, model: &str, acted_verdict: bool, max_wait: Option<&str>, svar: &Value) {
        let raad = Raad {
            acted_verdict,
            deadline_s: max_wait.and_then(fields::sekunder),
            quoted_p50_s: svar.get("p50_s").and_then(|v| v.as_f64()),
            quoted_p90_s: svar.get("p90_s").and_then(|v| v.as_f64()),
        };
        let mut guard = self.raad.lock().unwrap_or_else(|e| e.into_inner());
        guard.insert(model.to_string(), raad);
    }

    /// Det seneste raad for en model, eller `None`. Tilnaermelsen er
    /// seneste-raad-pr-model: det nyeste should_batch haefter paa den naeste
    /// afslutning af samme model.
    fn hent_raad(&self, model: &str) -> Option<Raad> {
        let guard = self.raad.lock().unwrap_or_else(|e| e.into_inner());
        guard.get(model).cloned()
    }

    // ----------------------------------------------------------- maaling

    /// Maal eet kald. Afsendelsen sker i baggrunden; returnerer med det samme.
    /// Luk maalingen med [`Tracking::done`].
    pub fn track(self: &Arc<Self>, model: &str, opts: TrackOpts) -> Tracking {
        Tracking::start(Arc::clone(self), model, opts)
    }

    /// Maal eet kald og luk maalingen for dig, som `failed` hvis `f` returnerer
    /// en fejl - og fejlen returneres uroert. Vi sluger vores egne fejl, aldrig
    /// kalderens.
    pub fn measure<T, E, F>(self: &Arc<Self>, model: &str, opts: TrackOpts, f: F) -> Result<T, E>
    where
        F: FnOnce(&Tracking) -> Result<T, E>,
    {
        let t = self.track(model, opts);
        match f(&t) {
            Ok(v) => {
                t.done(DoneOpts::default());
                Ok(v)
            }
            Err(e) => {
                t.done(DoneOpts::default().status("failed"));
                Err(e)
            }
        }
    }

    // ------------------------------------------------------------- spool

    /// Send alt der venter paa disken. Returnerer antallet accepteret.
    ///
    /// Synkron og sikker at kalde fra en shutdown-hook. Kaster aldrig. Poster
    /// serveren afviser som ugyldige droppes - de bliver aldrig gyldige - og
    /// antallet logges.
    pub fn flush_spool(&self, timeout: Option<Duration>) -> usize {
        let spool = match &self.spool {
            Some(s) if self.enabled => s,
            _ => return 0,
        };
        let poster = spool.take();
        if poster.is_empty() {
            return 0;
        }
        let to = timeout.unwrap_or_else(|| {
            let ten = Duration::from_secs(10);
            if self.timeout > ten {
                self.timeout
            } else {
                ten
            }
        });

        let mut sendt = 0usize;
        let mut rest: Vec<Record> = poster;
        while !rest.is_empty() {
            let n = MAX_BATCH.min(rest.len());
            let gruppe: Vec<Record> = rest.drain(..n).collect();
            let body = Value::Array(
                gruppe
                    .iter()
                    .map(|r| Value::Object(r.clone()))
                    .collect(),
            );
            match self.call("/v1/calls/complete", "POST", Some(&body), Some(to)) {
                Ok(r) => {
                    if let Some(v) = r {
                        if let Some(acc) = v.get("accepted").and_then(|x| x.as_i64()) {
                            sendt += acc.max(0) as usize;
                        }
                        let afvist = v
                            .get("rejected")
                            .and_then(|x| x.as_i64())
                            .unwrap_or(0);
                        if afvist > 0 {
                            (self.logger)(&format!(
                                "batchwatch: {} spoolede maalinger blev afvist og er droppet",
                                afvist
                            ));
                        }
                    }
                }
                Err(e) => {
                    (self.logger)(&format!("batchwatch: spool kunne ikke sendes: {}", e));
                    // Gruppen der fejlede bliver liggende sammen med resten.
                    let mut keep = gruppe;
                    keep.extend(rest);
                    spool.keep(&keep);
                    return sendt;
                }
            }
        }
        spool.keep(&[]);
        (self.logger)(&format!("batchwatch: {} spoolede maalinger sendt", sendt));
        sendt
    }

    /// Kaldes fra baggrundstraaden EFTER et vellykket kald - saa ved vi at
    /// netvaerket er oppe lige nu, og vi undgaar at hamre paa en server der
    /// alligevel ikke svarer. Hoejst een gang i minuttet.
    fn maybe_drain_spool(&self) {
        if self.spool.is_none() {
            return;
        }
        {
            let mut last = self.spool_last.lock().unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            if let Some(prev) = *last {
                if now.duration_since(prev) < Duration::from_secs_f64(SPOOL_INTERVAL_S) {
                    return;
                }
            }
            *last = Some(now);
        }
        self.flush_spool(None);
    }

    /// Gem en FAERDIG maaling der ikke kunne afleveres.
    fn spool_measurement(&self, krop: Record) {
        match &self.spool {
            Some(s) => {
                s.append(&krop);
            }
            None => (self.logger)("batchwatch: maalingen gik tabt (ingen spool)"),
        }
    }
}

/// Query for [`Batchwatch::advice`] / [`Batchwatch::should_batch`]. Byg med
/// `Advice::default()` og kaed felterne paa. `output_tokens` udelades naar
/// `None` - send det aldrig som 0 med mindre du mener 0.
#[derive(Default, Clone)]
pub struct Advice {
    max_wait: Option<String>,
    provider: Option<String>,
    risk: Option<String>,
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    max_tokens: Option<u64>,
    fallback: bool,
}

impl Advice {
    pub fn max_wait(mut self, v: impl Into<String>) -> Self {
        self.max_wait = Some(v.into());
        self
    }
    pub fn provider(mut self, v: impl Into<String>) -> Self {
        self.provider = Some(v.into());
        self
    }
    pub fn risk(mut self, v: impl Into<String>) -> Self {
        self.risk = Some(v.into());
        self
    }
    pub fn input_tokens(mut self, v: u64) -> Self {
        self.input_tokens = Some(v);
        self
    }
    pub fn output_tokens(mut self, v: u64) -> Self {
        self.output_tokens = Some(v);
        self
    }
    pub fn max_tokens(mut self, v: u64) -> Self {
        self.max_tokens = Some(v);
        self
    }
    /// Vaerdien [`Batchwatch::should_batch`] returnerer naar vi ikke kan svare.
    /// Default `false` = "koer det synkront".
    pub fn fallback(mut self, v: bool) -> Self {
        self.fallback = v;
        self
    }
}

/// Opsaetning af en maaling. `input_tokens` er `Option`, saa et ukendt antal
/// bliver til `null` paa traaden.
#[derive(Default, Clone)]
pub struct TrackOpts {
    provider: Option<String>,
    mode: Option<String>,
    requests: Option<u64>,
    input_tokens: Option<u64>,
    endpoint: Option<String>,
}

impl TrackOpts {
    pub fn provider(mut self, v: impl Into<String>) -> Self {
        self.provider = Some(v.into());
        self
    }
    pub fn mode(mut self, v: impl Into<String>) -> Self {
        self.mode = Some(v.into());
        self
    }
    pub fn requests(mut self, v: u64) -> Self {
        self.requests = Some(v);
        self
    }
    pub fn input_tokens(mut self, v: u64) -> Self {
        self.input_tokens = Some(v);
        self
    }
    pub fn endpoint(mut self, v: impl Into<String>) -> Self {
        self.endpoint = Some(v.into());
        self
    }
}

/// Luk-opsaetning. `output_tokens` er `Option`: lad den vaere `None` naar du
/// ikke kender den, saa sendes den som `null`, aldrig 0. Brug
/// `output_tokens(0)` for et eksplicit nul.
#[derive(Default, Clone)]
pub struct DoneOpts {
    output_tokens: Option<u64>,
    status: Option<String>,
    ttfb_ms: Option<u64>,
}

impl DoneOpts {
    pub fn output_tokens(mut self, v: u64) -> Self {
        self.output_tokens = Some(v);
        self
    }
    pub fn status(mut self, v: impl Into<String>) -> Self {
        self.status = Some(v.into());
        self
    }
    pub fn ttfb_ms(mut self, v: u64) -> Self {
        self.ttfb_ms = Some(v);
        self
    }
}

/// Delt tilstand for een maaling i luften. `id`'et fra start-kaldet landes af
/// baggrundstraaden; afslutningen venter kort paa det.
struct Shared {
    id: Mutex<Option<String>>,
    // Signaleres naar start-kaldet er resolveret (id sat eller ej).
    id_ready: (Mutex<bool>, Condvar),
    finished: AtomicBool,
}

/// Haandtag for een maaling i luften. Returneret af [`Batchwatch::track`].
/// Sikker at kalde [`Tracking::done`] fra enhver traad; `done` er idempotent.
pub struct Tracking {
    bw: Arc<Batchwatch>,
    // Basiskroppen (provider/model/mode/requests/endpoint) i fast raekkefoelge.
    krop: Vec<(String, Value)>,
    input_tokens: Mutex<Option<u64>>,
    t0: f64,
    shared: Arc<Shared>,
}

impl Tracking {
    fn start(bw: Arc<Batchwatch>, model: &str, opts: TrackOpts) -> Tracking {
        let provider = opts.provider.unwrap_or_else(|| "openai".to_string());
        let mode = opts.mode.unwrap_or_else(|| "batch".to_string());
        let requests = opts.requests.unwrap_or(1);
        let endpoint = match opts.endpoint {
            Some(e) if !e.is_empty() => Value::Str(e),
            _ => Value::Null,
        };

        let krop: Vec<(String, Value)> = vec![
            ("provider".to_string(), Value::Str(provider)),
            ("model".to_string(), Value::Str(model.to_string())),
            ("mode".to_string(), Value::Str(mode)),
            ("requests".to_string(), Value::Int(requests as i64)),
            ("endpoint".to_string(), endpoint),
        ];

        let shared = Arc::new(Shared {
            id: Mutex::new(None),
            id_ready: (Mutex::new(false), Condvar::new()),
            finished: AtomicBool::new(false),
        });

        let t = Tracking {
            bw: Arc::clone(&bw),
            krop,
            input_tokens: Mutex::new(opts.input_tokens),
            t0: fields::now_s(),
            shared: Arc::clone(&shared),
        };

        if !bw.enabled {
            // Intet at vente paa.
            Self::signal_id_ready(&shared);
            return t;
        }

        // Byg start-kroppen NU, paa kalderens traad, saa tidsstemplet er den
        // rigtige afsendelsestid.
        let mut start_body = t.krop.clone();
        start_body.push((
            "input_tokens".to_string(),
            int_or_null(*t.input_tokens.lock().unwrap()),
        ));
        start_body.push(("started_at".to_string(), Value::Str(fields::iso(t.t0))));
        let start_body = fields::rens(start_body);

        let shared_bg = Arc::clone(&shared);
        bw.background(move |bw| {
            let body = Value::Object(start_body);
            let result = bw.call("/v1/calls", "POST", Some(&body), None);
            match result {
                Ok(Some(r)) => {
                    if let Some(id) = r.get("id").and_then(|v| v.as_str()) {
                        *shared_bg.id.lock().unwrap() = Some(id.to_string());
                    }
                    if let Some(w) = r.get("warning").and_then(|v| v.as_str()) {
                        (bw.logger)(&format!("batchwatch: {}", w));
                    }
                    Self::signal_id_ready(&shared_bg);
                    bw.maybe_drain_spool();
                }
                Ok(None) => {
                    Self::signal_id_ready(&shared_bg);
                }
                Err(e) => {
                    (bw.logger)(&format!("batchwatch utilgaengelig: {}", e));
                    Self::signal_id_ready(&shared_bg);
                }
            }
        });

        t
    }

    fn signal_id_ready(shared: &Shared) {
        let (lock, cvar) = &shared.id_ready;
        let mut ready = lock.lock().unwrap_or_else(|e| e.into_inner());
        *ready = true;
        cvar.notify_all();
    }

    /// Opdater tokental naar det foerst kendes efter afsendelsen.
    pub fn started(&self, input_tokens: u64) {
        *self.input_tokens.lock().unwrap() = Some(input_tokens);
    }

    /// Luk maalingen. Sikker at kalde mere end een gang; kun det foerste kald
    /// goer noget.
    ///
    /// `output_tokens` bliver `null` naar `None`. Den defaultes aldrig til nul:
    /// nul er en maaling, fravaer er ikke, og serveren priser dem forskelligt
    /// med vilje.
    pub fn done(&self, opts: DoneOpts) {
        if self
            .shared
            .finished
            .swap(true, Ordering::SeqCst)
        {
            return; // allerede afsluttet
        }

        let end = fields::now_s();
        let status = opts.status.unwrap_or_else(|| "completed".to_string());
        let output_tokens = opts.output_tokens;
        let ttfb_ms = opts.ttfb_ms;
        let input_tokens = *self.input_tokens.lock().unwrap();
        let t0 = self.t0;
        let krop = self.krop.clone();
        let shared = Arc::clone(&self.shared);

        // Udfaldsmaalingen (#101): det seneste raad for DENNE model, haeftet
        // paa afslutningen. Intet raad -> tomt -> felterne udelades helt.
        let model = krop
            .iter()
            .find(|(k, _)| k == "model")
            .and_then(|(_, v)| v.as_str())
            .unwrap_or("")
            .to_string();
        let raad_felter: Vec<(String, Value)> = self
            .bw
            .hent_raad(&model)
            .map(|r| r.udfaldsfelter())
            .unwrap_or_default();

        self.bw.background(move |bw| {
            // Vent kort paa at id'et lander fra start-kaldet.
            wait_id_ready(&shared, Duration::from_secs_f64(ID_WAIT_S));
            let id = shared.id.lock().unwrap().clone();

            // Den fulde krop til /v1/calls/complete-fald-tilbage og spool.
            let mut full = krop.clone();
            full.push(("input_tokens".to_string(), int_or_null(input_tokens)));
            full.push(("output_tokens".to_string(), int_or_null(output_tokens)));
            full.push(("status".to_string(), Value::Str(status.clone())));
            full.push(("started_at".to_string(), Value::Str(fields::iso(t0))));
            full.push(("ended_at".to_string(), Value::Str(fields::iso(end))));
            full.push(("ttfb_ms".to_string(), int_or_null(ttfb_ms)));
            full.extend(raad_felter.iter().cloned());
            let full = fields::rens(full);

            if let Some(id) = id {
                if !id.is_empty() {
                    let mut patch_par = vec![
                        ("status".to_string(), Value::Str(status.clone())),
                        ("output_tokens".to_string(), int_or_null(output_tokens)),
                        ("ttfb_ms".to_string(), int_or_null(ttfb_ms)),
                        ("ended_at".to_string(), Value::Str(fields::iso(end))),
                    ];
                    patch_par.extend(raad_felter.iter().cloned());
                    let patch = fields::rens(patch_par);
                    let patch_body = Value::Object(patch);
                    match bw.call(
                        &format!("/v1/calls/{}", id),
                        "PATCH",
                        Some(&patch_body),
                        None,
                    ) {
                        Ok(_) => return,
                        Err(e) => {
                            // Serveren har allerede starten. En spoolet
                            // genindsendelse kan derfor give en dublet hvis
                            // PATCH'en naaede frem alligevel - valgt med vilje:
                            // en dublet kan ses i datasaettet, en tabt maaling
                            // kan ikke.
                            (bw.logger)(&format!("batchwatch: PATCH fejlede ({}) - spooler", e));
                            bw.spool_measurement(full);
                            return;
                        }
                    }
                }
            }

            // Start-kaldet naaede aldrig frem. Send hele maalingen paa een gang.
            let complete_body = Value::Object(full.clone());
            match bw.call("/v1/calls/complete", "POST", Some(&complete_body), None) {
                Ok(_) => {}
                Err(e) => {
                    (bw.logger)(&format!("batchwatch: complete fejlede ({}) - spooler", e));
                    bw.spool_measurement(full);
                }
            }
        });
    }

    /// Optag jobbet som ikke gennemfoert. En uafsluttet ventetid er ikke en
    /// ventetid.
    pub fn failed(&self, status: &str) {
        let s = if status.is_empty() { "failed" } else { status };
        self.done(DoneOpts::default().status(s));
    }
}

/// Vent op til `d` paa at start-kaldet resolverer.
fn wait_id_ready(shared: &Shared, d: Duration) {
    let (lock, cvar) = &shared.id_ready;
    let mut ready = lock.lock().unwrap_or_else(|e| e.into_inner());
    let deadline = Instant::now() + d;
    while !*ready {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let (g, _timeout) = cvar
            .wait_timeout(ready, deadline - now)
            .unwrap_or_else(|e| e.into_inner());
        ready = g;
    }
}

/// Et `Option<u64>` til enten tallet eller literal `null`. Hele token-pointer-
/// disciplinen bor her: `None` -> `null`, `Some(0)` -> 0.
fn int_or_null(v: Option<u64>) -> Value {
    match v {
        Some(n) => Value::Int(n as i64),
        None => Value::Null,
    }
}

/// URL-encode en query-vaerdi (percent-encoding af alt der ikke er et
/// uforbeholdent tegn). Hand-rullet, saa vi holder os til std.
fn enc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{:02X}", b)),
        }
    }
    out
}
