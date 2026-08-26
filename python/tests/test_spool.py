# -*- coding: utf-8 -*-
"""Spoolen: maalinger gaar ikke tabt fordi netvaerket var nede.

Det er praecis naar det halter at maalingen er interessant, saa det er
ogsaa praecis der en klient uden spool taber det man ville have vidst.
"""
from __future__ import annotations

import json
import os

from conftest import lukket_port

from batchwatch import Batchwatch
from batchwatch.spool import Spool


def _linjer(sti):
    if not os.path.exists(sti):
        return []
    with open(sti, encoding="utf-8") as f:
        return [json.loads(l) for l in f if l.strip()]


def test_maalingen_lander_paa_disken_naar_serveren_er_nede(tmp_path):
    sti = str(tmp_path / "spool.jsonl")
    bw = Batchwatch(base_url=lukket_port(), token="tk_test", timeout=0.5,
                    spool=sti)
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        t.done(output_tokens=4519)
    assert bw.flush(timeout=5.0)

    poster = _linjer(sti)
    assert len(poster) == 1
    p = poster[0]
    # Hele maalingen skal vaere der - ellers kan /v1/calls/complete ikke
    # tage imod den senere.
    assert p["model"] == "gpt-5.6-sol"
    assert p["provider"] == "openai"
    assert p["mode"] == "batch"
    assert p["input_tokens"] == 9720
    assert p["output_tokens"] == 4519
    assert p["status"] == "completed"
    assert p["started_at"].endswith("Z")
    assert p["ended_at"].endswith("Z")


def test_det_spoolede_bliver_sendt_senere(tmp_path, server):
    sti = str(tmp_path / "spool.jsonl")

    nede = Batchwatch(base_url=lukket_port(), token="tk_test", timeout=0.5,
                      spool=sti)
    for _ in range(3):
        with nede.track("gpt-5.6-sol", input_tokens=100) as t:
            t.done(output_tokens=40)
    assert nede.flush(timeout=5.0)
    assert len(_linjer(sti)) == 3

    oppe = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0,
                      spool=sti)
    assert oppe.flush_spool() == 3

    kald = server.kald_til("/v1/calls/complete", "POST")
    assert len(kald) == 1
    assert isinstance(kald[0]["body"], list) and len(kald[0]["body"]) == 3
    assert kald[0]["headers"].get("authorization") == "Bearer tk_test"
    # Filen - og pending-filen - skal vaere vaek bagefter.
    assert not os.path.exists(sti)
    assert not os.path.exists(sti + ".pending")


def test_fejlet_afsendelse_taber_ikke_noget(tmp_path):
    """Kan vi stadig ikke naa frem, skal posterne blive liggende."""
    sti = str(tmp_path / "spool.jsonl")
    s = Spool(sti)
    s.append({"model": "m", "input_tokens": 1})
    s.append({"model": "m", "input_tokens": 2})

    bw = Batchwatch(base_url=lukket_port(), token="tk_test", timeout=0.5,
                    spool=sti)
    assert bw.flush_spool() == 0
    assert len(_linjer(sti + ".pending")) == 2

    # ... og naeste forsoeg tager dem med igen.
    assert Spool(sti).size() == 2


def test_uden_token_spooles_der_ikke(tmp_path):
    """/v1/calls/complete kraever en noegle. En fil vi aldrig kan sende er
    ikke datasikring, det er en disklaek - saa lader vi den vaere."""
    sti = str(tmp_path / "spool.jsonl")
    bw = Batchwatch(base_url=lukket_port(), timeout=0.5, spool=sti)
    assert bw.spool is None
    with bw.track("gpt-5.6-sol", input_tokens=10) as t:
        t.done(output_tokens=5)
    assert bw.flush(timeout=5.0)
    assert not os.path.exists(sti)


def test_spool_kan_slaas_fra(tmp_path):
    bw = Batchwatch(base_url=lukket_port(), token="tk_test", timeout=0.5,
                    spool=None)
    assert bw.spool is None
    assert bw.flush_spool() == 0


def test_spool_har_et_loft(tmp_path):
    """En uges nedbrud maa ikke fylde brugerens disk."""
    sti = str(tmp_path / "spool.jsonl")
    s = Spool(sti, max_bytes=100)
    assert s.append({"model": "m" * 150}) is True
    assert s.append({"model": "endnu en"}) is False
    assert len(_linjer(sti)) == 1


def test_halv_linje_efter_nedbrud_koster_ikke_resten(tmp_path):
    sti = str(tmp_path / "spool.jsonl")
    s = Spool(sti)
    s.append({"model": "a"})
    with open(sti, "a", encoding="utf-8") as f:
        f.write('{"model": "b", "inp')          # nedbrud midt i en skrivning
    s.append({"model": "c"})
    poster = s.take()
    assert [p["model"] for p in poster] == ["a", "c"]


def test_toemmes_af_sig_selv_naar_netvaerket_kommer_tilbage(tmp_path, server):
    """Den bruger der aldrig kalder flush_spool skal ogsaa faa sine data
    afsted. Vi proever naar vi lige har haft et vellykket kald - saa VED vi
    at netvaerket er oppe."""
    sti = str(tmp_path / "spool.jsonl")
    s = Spool(sti)
    s.append({"provider": "openai", "model": "gpt-5.6-sol", "mode": "batch",
              "input_tokens": 100, "output_tokens": None, "status": "completed",
              "started_at": "2026-08-25T10:00:00Z",
              "ended_at": "2026-08-25T10:04:00Z"})

    bw = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0,
                    spool=sti)
    with bw.track("gpt-5.6-sol", input_tokens=10) as t:
        t.done(output_tokens=5)
    assert bw.flush(timeout=5.0)

    assert server.kald_til("/v1/calls/complete", "POST"), \
        "spoolen blev ikke toemt af sig selv"
    assert not os.path.exists(sti)


def test_samtidige_afslutninger_taber_ikke_maalinger(tmp_path):
    """Regressionstest paa en fejl der var der.

    Tre track()-afslutninger paa een gang gav to linjer i spoolen: hver
    baggrundstraad fandt enden af filen og skrev, og paa Windows er det
    ikke atomart. Her koeres 40 samtidige - uden laasen i Spool falder
    testen.
    """
    import threading

    sti = str(tmp_path / "spool.jsonl")
    s = Spool(sti)
    n = 40
    klar = threading.Barrier(n)

    def skriv(i):
        klar.wait()                      # alle skriver paa samme tid
        s.append({"model": "gpt-5.6-sol", "input_tokens": i})

    traade = [threading.Thread(target=skriv, args=(i,)) for i in range(n)]
    for t in traade:
        t.start()
    for t in traade:
        t.join()

    poster = _linjer(sti)
    assert len(poster) == n
    assert sorted(p["input_tokens"] for p in poster) == list(range(n))
