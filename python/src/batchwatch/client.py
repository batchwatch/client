# -*- coding: utf-8 -*-
"""batchwatch client.

Two rules shape this file.

**It never fails upwards.** If batchwatch is down, slow or broken, the
caller's batch job must not notice. Every network call happens on a daemon
thread with a short timeout, and every error is swallowed and logged at
DEBUG. The only exception that ever leaves this module is the caller's own.

**It never sends content.** Prompts, responses, system prompts, tool calls,
file names - none of it. The payload is built from a fixed allowlist of
fields: provider, model, mode, endpoint, request count, token counts and
timestamps. There is no field to put text in, by construction.

    from batchwatch import Batchwatch

    bw = Batchwatch(token="tk_...")            # token is optional

    # 1) before you submit: does this belong in the queue?
    if bw.should_batch("gpt-5.6-sol", max_wait="15m"):
        job = client.batches.create(...)
    else:
        answer = client.chat.completions.create(...)

    # 2) measure it
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        ...
        t.done(output_tokens=4519)
"""
from __future__ import annotations

import json
import logging
import os
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager

from .spool import MAX_BATCH, Spool

__all__ = ["Batchwatch", "BatchwatchAuthError", "track"]

log = logging.getLogger("batchwatch")


class BatchwatchAuthError(RuntimeError):
    """Rejst naar en handling KRAEVER en noegle og ingen er sat.

    Maalings-vejen fejler aabent - er der ingen noegle, degraderer den tavst,
    for et manglende telemetrikald maa aldrig staa i vejen for brugerens job.
    Men et abonnement er en EKSPLICIT handling mod en autoriseret rute: her
    ville en tavs no-op vaere en loegn - brugeren tror han abonnerede, og gjorde
    det ikke. Saa siger vi det hoejt i stedet.
    """

VERSION = "0.1.0"
STANDARD_URL = os.getenv("BATCHWATCH_URL", "https://batchwatch.dev")
TIMEOUT_S = float(os.getenv("BATCHWATCH_TIMEOUT", "2.0"))

# Hvor ofte vi hoejst proever at toemme spoolen af os selv.
SPOOL_INTERVAL_S = 60.0

# Hvor laenge afslutningen venter paa at start-kaldets id lander. Kun
# baggrundstraaden venter - kalderen er for laengst videre.
ID_VENT_S = 3.0

# Feltnavne der maa forlade maskinen. Alt andet findes ikke i kroppen.
# Testen test_no_content.py holder listen fast.
#
# De fire sidste (acted_verdict, deadline_s, quoted_p50_s, quoted_p90_s) er
# udfaldsmaalingen (#101): raadet vi selv gav, haeftet paa den senere
# afslutning saa SERVEREN kan sammenholde sin egen maalte varighed med hvad
# vi lovede. Alt er tal og en beslutning vi selv traf - ingen ny PII.
TILLADTE_FELTER = frozenset([
    "provider", "model", "mode", "endpoint", "requests",
    "input_tokens", "output_tokens", "started_at", "ended_at",
    "status", "ttfb_ms", "source",
    "acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s",
])


def _sekunder(max_wait):
    """Oversaet et max_wait til sekunder, eller None hvis vi ikke kan.

    Kalderen skriver typisk "15m", "1h", "30s" eller "2d" - samme sprog som
    ``/v1/should-i-batch`` selv tager imod. Et blankt tal laeses som sekunder.
    Kan vi ikke tyde det, sender vi hellere ingenting end et gaet (regel #30).
    """
    if max_wait is None:
        return None
    if isinstance(max_wait, (int, float)):
        return float(max_wait)
    s = str(max_wait).strip().lower()
    if not s:
        return None
    faktor = {"s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}
    enhed = s[-1]
    if enhed in faktor:
        tal, mult = s[:-1], faktor[enhed]
    else:
        tal, mult = s, 1.0
    try:
        return float(tal) * mult
    except ValueError:
        return None


def _standard_spool():
    v = os.getenv("BATCHWATCH_SPOOL")
    if v is not None:
        return v or None                      # tom streng slaar spoolen fra
    return os.path.join(tempfile.gettempdir(), "batchwatch-spool.jsonl")


class Batchwatch:
    """The client. Every submission is non-blocking and fails open.

    Args:
        token: API key. Falls back to ``$BATCHWATCH_TOKEN``. Optional for
            measuring, required for replaying a spool.
        base_url: Defaults to ``$BATCHWATCH_URL`` or https://batchwatch.dev
        timeout: Seconds per HTTP call. Defaults to ``$BATCHWATCH_TIMEOUT``
            or 2.0.
        enabled: ``False`` turns every network call into a no-op.
        spool: Path to the spool file, ``None`` to disable. Defaults to
            ``$BATCHWATCH_SPOOL`` or a file in the temp directory. Spooling
            is inactive without a token, because the replay route requires
            one.
    """

    def __init__(self, token=None, base_url=None, timeout=None, enabled=True,
                 spool=_standard_spool):
        self.token = token or os.getenv("BATCHWATCH_TOKEN")
        self.base = (base_url or STANDARD_URL).rstrip("/")
        self.timeout = timeout if timeout is not None else TIMEOUT_S
        self.enabled = enabled
        self._traade = []
        sti = spool() if callable(spool) else spool
        # Uden noegle kan /v1/calls/complete ikke tage imod, saa en spoolfil
        # ville aldrig kunne sendes. Saa lader vi vaere med at skrive den.
        self.spool = Spool(sti) if (sti and self.token) else None
        if sti and not self.token:
            log.debug("batchwatch: ingen token - spool slaaet fra "
                      "(/v1/calls/complete kraever en noegle)")
        self._spool_sidst = 0.0
        self._spool_laas = threading.Lock()
        # Sidste raad pr. model (#101). Naar should_batch svarer, gemmer vi
        # her hvad vi anbefalede + de citerede percentiler, saa den NAESTE
        # afslutning for samme model kan haefte dem paa. Korrelationen er en
        # dokumenteret tilnaermelse: seneste-raad-pr-model, ikke pr-job.
        self._raad = {}
        self._raad_laas = threading.Lock()

    # ---------------------------------------------------------------- kerne

    def _kald(self, sti, metode="GET", krop=None, timeout=None):
        """One HTTP call. Raises on failure - only public methods swallow."""
        data = json.dumps(krop).encode("utf-8") if krop is not None else None
        req = urllib.request.Request(self.base + sti, data=data, method=metode)
        req.add_header("user-agent", "batchwatch-python/" + VERSION)
        if data:
            req.add_header("content-type", "application/json")
        if self.token:
            req.add_header("authorization", "Bearer " + self.token)
        with urllib.request.urlopen(req, timeout=timeout or self.timeout) as r:
            raa = r.read().decode("utf-8")
            return json.loads(raa) if raa.strip() else None

    def _i_baggrunden(self, fn):
        """Run on a daemon thread. Errors are swallowed - this must never
        take the caller's own call down with it."""
        if not self.enabled:
            return

        def wrap():
            try:
                fn()
            except urllib.error.HTTPError as e:
                log.debug("batchwatch %s: %s", e.code, e.reason)
            except Exception as e:                                # noqa: BLE001
                log.debug("batchwatch utilgaengelig: %s", e)

        t = threading.Thread(target=wrap, daemon=True)
        t.start()
        # Ryd op i traade der er faerdige, saa listen ikke vokser uden
        # ende i en langtidskoerende proces.
        self._traade = [x for x in self._traade if x.is_alive()]
        self._traade.append(t)
        return t

    def flush(self, timeout=5.0):
        """Wait for outstanding submissions. Call before the process exits."""
        frist = time.time() + timeout
        for t in list(self._traade):
            t.join(max(0.0, frist - time.time()))
        self._traade = [t for t in self._traade if t.is_alive()]
        return not self._traade

    # ---------------------------------------------------------- beslutning

    def wait_now(self, model, provider="openai", mode="batch"):
        """What the queue is doing right now, or None if we cannot say."""
        try:
            r = self._kald("/v1/wait?" + urllib.parse.urlencode(
                {"provider": provider, "model": model, "mode": mode}))
            if not r:
                return None
            return None if r.get("verdict") == "insufficient_data" else r
        except Exception as e:                                    # noqa: BLE001
            log.debug("batchwatch wait fejlede: %s", e)
            return None

    def advice(self, model, max_wait=None, provider="openai",
               input_tokens=None, output_tokens=None, max_tokens=None,
               risk="p90"):
        """The whole verdict. Returns None if we cannot answer.

        ``output_tokens`` is usually UNKNOWN at this point - the model
        decides them. The default is therefore None, not zero. Sending zero
        would make the server compute the saving on zero output, and output
        costs five to six times as much as input: the answer would be
        systematically too low, with nobody able to see it.

        If you know a ceiling, send ``max_tokens``. Otherwise leave both out
        and let the server either estimate from measured jobs or say it
        cannot.
        """
        q = {"provider": provider, "model": model, "risk": risk}
        for navn, vaerdi in (("input_tokens", input_tokens),
                             ("output_tokens", output_tokens),
                             ("max_tokens", max_tokens)):
            if vaerdi is not None:
                q[navn] = int(vaerdi)
        if max_wait is not None:
            q["max_wait"] = max_wait
        try:
            return self._kald("/v1/should-i-batch?" + urllib.parse.urlencode(q))
        except Exception as e:                                    # noqa: BLE001
            log.debug("batchwatch advice fejlede: %s", e)
            return None

    def should_batch(self, model, max_wait=None, default=False, **kw):
        """True/False. On any doubt you get ``default`` back.

        We never guess on the caller's behalf: if we cannot answer, the
        caller gets his own predetermined value. The default is False - "run
        it synchronously" - which is the safe way to be wrong, because a
        synchronous call merely costs more, while an unexpected eight-hour
        queue can take down a product.
        """
        r = self.advice(model, max_wait=max_wait, **kw)
        if not r:
            return default
        v = r.get("verdict")
        if v == "run_batch":
            svar = True
        elif v in ("run_sync", "batch_at"):
            svar = False
        else:
            svar = default
        self._husk_raad(model, svar, max_wait, r)
        return svar

    def _husk_raad(self, model, acted_verdict, max_wait, svar):
        """Gem det raad vi lige gav for DENNE model (#101).

        Kun tal og vores egen beslutning ender her - intet brugerdata. De
        citerede percentiler tages fra serverens svar; mangler et af dem,
        gemmer vi None og haefter det simpelthen ikke paa (regel #30: vi
        opfinder ikke et nul).
        """
        raad = {
            "acted_verdict": acted_verdict,
            "deadline_s": _sekunder(max_wait),
            "quoted_p50_s": svar.get("p50_s"),
            "quoted_p90_s": svar.get("p90_s"),
        }
        with self._raad_laas:
            self._raad[model] = raad

    def _hent_raad(self, model):
        """Det seneste raad for en model, eller None. Tilnaermelsen er
        seneste-raad-pr-model: det nyeste should_batch haefter paa den
        naeste afslutning af samme model."""
        with self._raad_laas:
            return self._raad.get(model)

    # -------------------------------------------------------- abonnement

    def subscribe(self, channel, target, secret=None, providers=None,
                  models=None, min_severity=None):
        """Abonnér paa udfaldsvarsling for DENNE noegle. Returnerer raekken.

        ``channel`` er "webhook" eller "slack", ``target`` en https-URL.
        ``secret`` gaelder kun webhook: udelader du den, laver serveren selv
        een og returnerer klarteksten EEN gang i ``secret`` - laes den her og
        konfigurer din modtager, den kommer aldrig igen. ``providers`` og
        ``models`` er komma-strenge (eller udelad = alle), ``min_severity``
        er "degraded" eller "severe".

        I modsaetning til maalings-vejen fejler denne IKKE aabent: at abonnere
        er en eksplicit handling mod en autoriseret rute, saa uden noegle
        rejser vi ``BatchwatchAuthError`` frem for tavst at lade som om.
        """
        self._kraev_noegle("subscribe")
        krop = {"channel": channel, "target": target}
        for navn, vaerdi in (("secret", secret), ("providers", providers),
                             ("models", models), ("min_severity", min_severity)):
            if vaerdi is not None:
                krop[navn] = vaerdi
        return self._kald("/v1/subscriptions", "POST", krop)

    def subscriptions(self):
        """DENNE noegles aktive abonnementer, som en liste. Aldrig hemmeligheden."""
        self._kraev_noegle("subscriptions")
        r = self._kald("/v1/subscriptions")
        return (r or {}).get("subscriptions", [])

    def unsubscribe(self, sub_id):
        """Tilbagekald et EGET abonnement paa numerisk id. Returnerer svaret."""
        self._kraev_noegle("unsubscribe")
        return self._kald("/v1/subscriptions/%s" % sub_id, "DELETE")

    def _kraev_noegle(self, handling):
        """Rejs klart hvis der ingen noegle er. Abonnementsruterne er pr.
        noegle - uden en er der ingen at binde abonnementet til."""
        if not self.token:
            raise BatchwatchAuthError(
                "batchwatch: %s kraever en noegle - saet token=... eller "
                "$BATCHWATCH_TOKEN" % handling)

    # ------------------------------------------------------------- maaling

    @contextmanager
    def track(self, model, provider="openai", mode="batch", requests=1,
              input_tokens=None, endpoint=None):
        """Measure one call. Submission happens in the background.

        No exception from batchwatch ever reaches the caller. An exception
        from the caller's own block is recorded as ``failed`` and re-raised
        untouched.
        """
        t = _Sporing(self, provider, model, mode, requests, input_tokens,
                     endpoint)
        t._start()
        try:
            yield t
        except BaseException:
            t.done(status="failed")
            raise
        else:
            if not t._afsluttet:
                t.done()

    # --------------------------------------------------------------- spool

    def flush_spool(self, timeout=None):
        """Send everything waiting on disk. Returns the number accepted.

        Synchronous and safe to call from a shutdown hook. Never raises.
        Records the server rejects as invalid are dropped - they will never
        become valid - and the count is logged.
        """
        if not self.spool or not self.enabled:
            return 0
        poster = self.spool.take()
        if not poster:
            return 0
        sendt = 0
        rest = list(poster)
        while rest:
            gruppe, rest = rest[:MAX_BATCH], rest[MAX_BATCH:]
            try:
                r = self._kald("/v1/calls/complete", "POST", gruppe,
                               timeout=timeout or max(self.timeout, 10.0))
            except Exception as e:                                # noqa: BLE001
                log.debug("batchwatch: spool kunne ikke sendes: %s", e)
                # Gruppen der fejlede bliver liggende sammen med resten.
                self.spool.keep(gruppe + rest)
                return sendt
            sendt += (r or {}).get("accepted", 0)
            afvist = (r or {}).get("rejected", 0)
            if afvist:
                log.debug("batchwatch: %d spoolede maalinger blev afvist "
                          "og er droppet", afvist)
        self.spool.keep([])
        log.debug("batchwatch: %d spoolede maalinger sendt", sendt)
        return sendt

    def _maaske_toem_spool(self):
        """Kaldes fra baggrundstraaden EFTER et vellykket kald - saa ved vi
        at netvaerket er oppe lige nu, og vi undgaar at hamre paa en server
        der alligevel ikke svarer."""
        if not self.spool:
            return
        nu = time.time()
        with self._spool_laas:
            if nu - self._spool_sidst < SPOOL_INTERVAL_S:
                return
            self._spool_sidst = nu
        try:
            self.flush_spool()
        except Exception as e:                                    # noqa: BLE001
            log.debug("batchwatch: spooltoemning fejlede: %s", e)

    def _spool_maaling(self, krop):
        """Gem en FAERDIG maaling der ikke kunne afleveres."""
        if self.spool:
            self.spool.append(krop)
        else:
            log.debug("batchwatch: maalingen gik tabt (ingen spool)")


class _Sporing:
    """Handle for one measurement in flight. Yielded by ``track()``."""

    def __init__(self, bw, provider, model, mode, requests, input_tokens,
                 endpoint):
        self.bw = bw
        self.krop = {"provider": provider, "model": model, "mode": mode,
                     "requests": requests, "endpoint": endpoint}
        self.input_tokens = input_tokens
        self.id = None
        self._t0 = time.time()
        self._afsluttet = False
        self._laas = threading.Lock()

    def _start(self):
        krop = dict(self.krop)
        krop["input_tokens"] = self.input_tokens
        krop["started_at"] = _iso(self._t0)

        def send():
            r = self.bw._kald("/v1/calls", "POST", _rens(krop))
            with self._laas:
                self.id = r.get("id") if r else None
            if r and r.get("warning"):
                log.warning("batchwatch: %s", r["warning"])
            self.bw._maaske_toem_spool()
        self.bw._i_baggrunden(send)

    def started(self, input_tokens=None):
        """Update the token count when it is only known after submission."""
        if input_tokens is not None:
            self.input_tokens = input_tokens

    def done(self, output_tokens=None, status="completed", ttfb_ms=None):
        """Close the measurement.

        ``output_tokens`` stays None when you do not know it. It is never
        defaulted to zero: zero is a measurement, absence is not, and the
        server prices them differently on purpose.
        """
        if self._afsluttet:
            return
        self._afsluttet = True
        slut = time.time()

        # Udfaldsmaalingen (#101): det seneste raad for DENNE model, haeftet
        # paa afslutningen. Ingen raad -> tomt -> felterne udelades helt.
        raad = _udfaldsfelter(self.bw._hent_raad(self.krop.get("model")))

        def send():
            # Vent kort paa at id'et lander fra start-kaldet.
            frist = time.time() + ID_VENT_S
            while self.id is None and time.time() < frist:
                time.sleep(0.05)
            fuld = dict(self.krop)
            fuld.update({"input_tokens": self.input_tokens,
                         "output_tokens": output_tokens, "status": status,
                         "started_at": _iso(self._t0), "ended_at": _iso(slut)})
            if ttfb_ms is not None:
                fuld["ttfb_ms"] = ttfb_ms
            fuld.update(raad)
            if self.id:
                try:
                    self.bw._kald("/v1/calls/%s" % self.id, "PATCH", _rens(dict({
                        "status": status, "output_tokens": output_tokens,
                        "ttfb_ms": ttfb_ms, "ended_at": _iso(slut)}, **raad)))
                    return
                except Exception as e:                            # noqa: BLE001
                    # Serveren har allerede starten. En spoolet genindsendelse
                    # kan derfor give en dublet hvis PATCH'en naaede frem
                    # alligevel - valgt med vilje: en dublet kan ses i
                    # datasaettet, en tabt maaling kan ikke.
                    log.debug("batchwatch: PATCH fejlede (%s) - spooler", e)
                    self.bw._spool_maaling(_rens(fuld))
                    return
            # Start-kaldet naaede aldrig frem. Send hele maalingen paa een
            # gang i stedet for at tabe den.
            try:
                self.bw._kald("/v1/calls/complete", "POST", _rens(fuld))
            except Exception as e:                                # noqa: BLE001
                log.debug("batchwatch: complete fejlede (%s) - spooler", e)
                self.bw._spool_maaling(_rens(fuld))
        self.bw._i_baggrunden(send)

    def failed(self, status="failed"):
        """Record the job as not completed. An unfinished wait is not a wait."""
        self.done(status=status)


def _udfaldsfelter(raad):
    """De felter fra et gemt raad der maa haeftes paa en afslutning (#101).

    Kun ikke-None vaerdier kommer med: mangler en percentil eller en frist,
    UDELADES feltet helt - vi opfinder ikke et nul (regel #30). Uden raad
    overhovedet er resultatet en tom dict, saa ingenting haeftes paa.
    """
    if not raad:
        return {}
    felter = ("acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s")
    return {k: raad[k] for k in felter
            if raad.get(k) is not None}


def _rens(krop):
    """Drop everything that is not on the allowlist.

    Sidste stop foer netvaerket. Selv om ingen offentlig metode tager imod
    fritekst, skal DENNE funktion vaere det sted man kan pege paa naar nogen
    spoerger "hvordan ved I at en prompt ikke kan slippe ud".
    """
    return {k: v for k, v in krop.items() if k in TILLADTE_FELTER}


def _iso(ts):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts))


_standard = None


def track(model, **kw):
    """Shortcut using a shared default client, for getting started fast."""
    global _standard
    if _standard is None:
        _standard = Batchwatch()
    return _standard.track(model, **kw)
