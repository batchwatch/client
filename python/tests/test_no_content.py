# -*- coding: utf-8 -*-
"""Klienten sender tider og tokental. Aldrig prompt, aldrig svar.

Og: output_tokens defaulter til null, ALDRIG 0. Nul er en maaling, fravaer
er ikke, og serveren prissaetter dem forskelligt med vilje - output koster
fem-seks gange saa meget som input, saa et default paa nul giver en
systematisk for lav besparelse uden at nogen kan se det.
"""
from __future__ import annotations

from batchwatch import Batchwatch
from batchwatch.client import TILLADTE_FELTER, _rens

HEMMELIG_PROMPT = "SECRET-PROMPT-kundens-journal-cpr-0101781234"
HEMMELIGT_SVAR = "SECRET-COMPLETION-diagnosen-er-fortrolig"


def test_ingen_prompt_eller_svar_forlader_maskinen(server):
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        prompt = HEMMELIG_PROMPT              # brugerens data, i hans egen kode
        svar = HEMMELIGT_SVAR
        t.done(output_tokens=len(svar.split()))
    assert bw.flush(timeout=5.0)

    alt = server.alt_vi_modtog()
    assert HEMMELIG_PROMPT not in alt
    assert HEMMELIGT_SVAR not in alt
    assert prompt not in alt

    # Positiv kontrol: optageren VIRKER. Uden den her ville testen ovenfor
    # ogsaa bestaa hvis klienten slet ikke havde sendt noget.
    assert "gpt-5.6-sol" in alt
    assert "9720" in alt


def test_kroppen_indeholder_kun_tilladte_felter(server):
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    with bw.track("gpt-5.6-sol", input_tokens=9720,
                  endpoint="/v1/chat/completions") as t:
        t.done(output_tokens=4519)
    assert bw.flush(timeout=5.0)

    kald = server.kald_til("/v1/calls")
    assert kald, "klienten sendte ingenting - testen beviser intet"
    for k in kald:
        for navn in (k["body"] or {}):
            assert navn in TILLADTE_FELTER, "ukendt felt sendt: " + navn


def test_rens_smider_alt_udenfor_listen_vaek():
    """Enhedstesten paa selve spaerren. _rens er det sted man peger paa naar
    nogen spoerger hvordan vi ved at en prompt ikke kan slippe ud."""
    ud = _rens({"model": "m", "prompt": HEMMELIG_PROMPT,
                "messages": [{"content": HEMMELIGT_SVAR}], "input_tokens": 5})
    assert ud == {"model": "m", "input_tokens": 5}


def test_output_tokens_er_null_og_ikke_nul_naar_de_er_ukendte(server):
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        t.done()                                    # vi kender dem ikke
    assert bw.flush(timeout=5.0)

    patch = server.kald_til("/v1/calls/c_", "PATCH")
    assert patch, "ingen PATCH - saa er der ikke noget at bevise"
    krop = patch[-1]["body"]
    assert "output_tokens" in krop
    assert krop["output_tokens"] is None, "output_tokens blev til %r" % (
        krop["output_tokens"],)


def test_output_tokens_nul_bliver_sendt_som_nul(server):
    """Nul er et gyldigt maalt tal. Vi maa ikke lave det om til fravaer."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        t.done(output_tokens=0)
    assert bw.flush(timeout=5.0)
    krop = server.kald_til("/v1/calls/c_", "PATCH")[-1]["body"]
    assert krop["output_tokens"] == 0


def test_advice_udelader_output_tokens_naar_de_ikke_er_oplyst(server):
    server.svar["/v1/should-i-batch"] = {"verdict": "run_batch"}
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    assert bw.should_batch("gpt-5.6-sol", max_wait="15m") is True
    sti = server.kald_til("/v1/should-i-batch")[-1]["path"]
    assert "output_tokens" not in sti
    assert "max_wait=15m" in sti
    # Positiv kontrol paa selve query-bygningen.
    bw.advice("gpt-5.6-sol", output_tokens=4519)
    assert "output_tokens=4519" in server.kald_til("/v1/should-i-batch")[-1]["path"]


def test_spoolet_maaling_har_ogsaa_null(server, tmp_path):
    """Spoolen skriver den fulde maaling. Nullet skal ogsaa overleve disken."""
    import json

    from conftest import lukket_port

    sti = tmp_path / "spool.jsonl"
    bw = Batchwatch(base_url=lukket_port(), token="tk_test", timeout=0.5,
                    spool=str(sti))
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        t.done()
    assert bw.flush(timeout=5.0)
    poster = [json.loads(l) for l in sti.read_text(encoding="utf-8").splitlines() if l.strip()]
    assert len(poster) == 1
    assert poster[0]["output_tokens"] is None
    assert HEMMELIG_PROMPT not in sti.read_text(encoding="utf-8")
