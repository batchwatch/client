//! On-disk spool for maalinger der ikke kunne afleveres.
//!
//! En maaling er mest vaerd praecis naar netvaerket driller, saa det er det
//! vaerst taenkelige oejeblik at tabe en. Uafleverbare *faerdige* maalinger
//! bliver derfor lagt i en JSONL-fil og spillet af senere gennem
//! `POST /v1/calls/complete`.
//!
//! Filformatet er eet JSON-objekt pr. linje, i praecis den form
//! `/v1/calls/complete` tager imod - det samme format som Python-, Go-, Java-,
//! TypeScript-, Ruby-, PHP- og .NET-klienterne, saa en spoolfil skrevet af den
//! ene kan toemmes af den anden.
//!
//! Genafspilning kraever en API-noegle: `/v1/calls/complete` tager kalderens
//! egne tidsstempler og er lukket for anonyme kaldere af den grund. En klient
//! uden token spooler derfor slet ikke - en fil ingen kan sende er bare en
//! disklaek (se [`crate::Batchwatch`]-konstruktoeren).
//!
//! Traade er haandteret med en `Mutex`; separate processer der deler een
//! spoolfil er de ikke. Giv hver proces sin egen `BATCHWATCH_SPOOL` hvis det
//! betyder noget.

use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::fields::MAX_BYTES;
use crate::json::{self, Value};

/// En maaling: et JSON-objekt (bevaret noeglerraekkefoelge) i den form
/// `/v1/calls/complete` tager imod.
pub type Record = Vec<(String, Value)>;

/// Append-only JSONL-fil af faerdige maalinger der venter paa levering.
///
/// Hver metode er sikker under samtidige traade og ingen af dem returnerer
/// nogensinde kalderen en fejl der ville betyde noget: at fejle en spool maa
/// ikke vaere vaerre end den netvaerksfejl der udloeste den.
pub struct Spool {
    path: PathBuf,
    pending: PathBuf,
    max_bytes: u64,
    // Maalingerne kommer fra baggrundstraade, een pr. afsluttet kald. Uden
    // laasen taber to samtidige afslutninger den ene af sig selv: "find enden,
    // skriv" er ikke atomart. Set i en test med tre paa een gang: to linjer
    // naaede frem.
    lock: Mutex<()>,
    on_error: Box<dyn Fn(&str) + Send + Sync>,
}

impl Spool {
    /// Ny spool med default-loftet (5 MB) og en tavs fejllogger.
    pub fn new<P: AsRef<Path>>(path: P) -> Self {
        Self::with_max_bytes(path, MAX_BYTES)
    }

    /// Ny spool med et eksplicit loft.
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

    /// Saet en fejllogger (kaldes ved hver slugt fejl, til debug).
    pub fn set_logger(&mut self, f: Box<dyn Fn(&str) + Send + Sync>) {
        self.on_error = f;
    }

    /// Stien til spoolfilen.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Stien til pending-filen.
    pub fn pending_path(&self) -> &Path {
        &self.pending
    }

    fn debug(&self, msg: &str) {
        (self.on_error)(msg);
    }

    // -------------------------------------------------------------- skriv

    /// Gem een faerdig maaling. `true` hvis den blev gemt.
    ///
    /// Returnerer aldrig en fejl: at fejle en spool maa ikke vaere vaerre end
    /// den netvaerksfejl der udloeste den.
    pub fn append(&self, record: &Record) -> bool {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        match self.write_one(record) {
            Ok(ok) => ok,
            Err(e) => {
                self.debug(&format!("batchwatch: kunne ikke spoole: {}", e));
                false
            }
        }
    }

    fn write_one(&self, record: &Record) -> std::io::Result<bool> {
        // Loftet tjekkes FOER, ikke efter: den foerste (store) append lander
        // stadig, saa en enkelt fed maaling ikke tabes paa en tom fil.
        if let Ok(meta) = fs::metadata(&self.path) {
            if meta.len() >= self.max_bytes {
                self.debug(&format!(
                    "batchwatch: spool er fuld ({}) - maalingen tabes",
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

        // O_RDWR (ikke ren append): vi skal kunne LAESE den sidste byte.
        // Slutter filen midt i en linje efter et nedbrud, skal den naeste
        // maaling ikke limes fast paa den - saa taber vi ikke bare den halve
        // linje, men ogsaa den hele. Vi laeser sidste byte og saetter et
        // newline foran hvis det mangler.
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
        // EEN skrivning. Deles den op, kan en anden skriver naa at skyde sin
        // linje ind imellem de to halvdele. (Mutex'en serialiserer skrivere
        // i processen; den ene write beskytter ogsaa formen paa disken.)
        let out = format!("{}{}\n", prefix, line);
        f.write_all(out.as_bytes())?;
        self.debug(&format!(
            "batchwatch: maaling spoolet til {}",
            self.path.display()
        ));
        Ok(true)
    }

    // --------------------------------------------------------------- laes

    /// Flyt alt spoolet ind i pending-filen og returner det.
    ///
    /// En tom liste betyder at der ikke er noget at sende - ogsaa naar spoolen
    /// slet ikke kunne laeses.
    pub fn take(&self) -> Vec<Record> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        match self.take_inner() {
            Ok(recs) => recs,
            Err(e) => {
                self.debug(&format!("batchwatch: kunne ikke laese spool: {}", e));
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
        // Raekkefoelgen er med vilje: skriv pending FOER kilden fjernes. Et
        // nedbrud midt imellem skal give dubletter, ikke tab - en dublet kan
        // ses og filtreres fra, en tabt maaling findes ikke.
        self.write_all_records(&self.pending, &recs)?;
        if self.path.exists() {
            fs::remove_file(&self.path)?;
        }
        Ok(recs)
    }

    /// Laeg poster tilbage efter en delvis eller fejlet toemning.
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
                "batchwatch: kunne ikke skrive spool tilbage: {}",
                e
            ));
        }
    }

    /// Antal poster der venter paa disken. Bedste forsoeg, kaster aldrig.
    pub fn size(&self) -> usize {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        self.read_file(&self.pending).len() + self.read_file(&self.path).len()
    }

    // -------------------------------------------------------------- privat

    fn read_file(&self, path: &Path) -> Vec<Record> {
        let content = match fs::read_to_string(path) {
            Ok(c) => c,
            Err(_) => return Vec::new(), // ikke fundet == ingen poster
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
                    // En halvskreven linje efter et nedbrud. Spring den over i
                    // stedet for at tabe resten af filen.
                    self.debug("batchwatch: ubrugelig linje i spool sprunget over");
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
