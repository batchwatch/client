# -*- coding: utf-8 -*-
"""Udfaldsmaaling (#101): raadet vi gav haeftes paa den senere afslutning.

Saa serveren senere kan vise "vores p90 holdt X %% af tiden", skal klienten
huske hvad den anbefalede - og haefte det paa afslutningen af det SAMME job.
Korrelationen er en dokumenteret tilnaermelse: seneste-raad-pr-model.

Ingen ny PII: kun modellen, tiderne vi allerede sender, og de tal vi selv
fik tilbage fra serveren. Har vi intet raad, haefter vi ingenting - og slet
ikke et opfundet nul.
"""
from __future__ import annotations

from batchwatch import Batchwatch


# Serverens should-i-batch-svar med rigtige percentiler, saa der er noget at
# citere. verdict=run_batch -> should_batch giver True.
SVAR = {"verdict": "run_batch", "p50_s": 1234.0, "p90_s": 5678.0,
        "p95_s": 9000.0}


def _afslut(server, felt="/v1/calls/c_", metode="PATCH"):
    kald = server.kald_til(felt, metode)
    assert kald, "ingen afslutning fanget - saa beviser testen intet"
    return kald[-1]["body"]


def test_afslutning_baerer_raadet_efter_should_batch(server):
    server.svar["/v1/should-i-batch"] = SVAR
    bw = Batchwatch(base_url=server.url, timeout=2.0)

    assert bw.should_batch("gpt-5.6-sol", max_wait="15m") is True

    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        t.done(output_tokens=4519)
    assert bw.flush(timeout=5.0)

    krop = _afslut(server)
    assert krop["acted_verdict"] is True
    assert krop["deadline_s"] == 900.0            # 15m -> 900 sekunder
    assert krop["quoted_p90_s"] == 5678.0
    # p50 er valgfri men vi sender den ogsaa
    assert krop["quoted_p50_s"] == 1234.0


def test_afslutning_uden_forudgaaende_raad_baerer_ingenting(server):
    bw = Batchwatch(base_url=server.url, timeout=2.0)

    # Intet should_batch-kald for denne model foerst.
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        t.done(output_tokens=4519)
    assert bw.flush(timeout=5.0)

    krop = _afslut(server)
    for felt in ("acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"):
        assert felt not in krop, "haeftede %s uden noget raad" % felt


def test_raadet_er_pr_model(server):
    """Raad for een model maa ikke lande paa en anden models afslutning."""
    server.svar["/v1/should-i-batch"] = SVAR
    bw = Batchwatch(base_url=server.url, timeout=2.0)

    bw.should_batch("gpt-5.6-sol", max_wait="15m")

    # Afslut en HELT anden model - den har intet raad.
    with bw.track("claude-4-haiku", input_tokens=100) as t:
        t.done(output_tokens=50)
    assert bw.flush(timeout=5.0)

    krop = _afslut(server)
    assert "acted_verdict" not in krop, "raadet laekkede paa tvaers af modeller"


def test_run_sync_giver_acted_verdict_false(server):
    """En sync-anbefaling gemmes ogsaa - acted_verdict er da False, ikke fravaer."""
    server.svar["/v1/should-i-batch"] = {"verdict": "run_sync",
                                         "p50_s": 12.0, "p90_s": 34.0}
    bw = Batchwatch(base_url=server.url, timeout=2.0)

    assert bw.should_batch("gpt-5.6-sol", max_wait="5m") is False

    with bw.track("gpt-5.6-sol", input_tokens=10) as t:
        t.done(output_tokens=5)
    assert bw.flush(timeout=5.0)

    krop = _afslut(server)
    assert krop["acted_verdict"] is False
    assert krop["deadline_s"] == 300.0
    assert krop["quoted_p90_s"] == 34.0


def test_manglende_percentil_udelades_ikke_opfundet(server):
    """Svar uden p90 -> quoted_p90_s haeftes IKKE (regel #30, intet opfundet 0)."""
    server.svar["/v1/should-i-batch"] = {"verdict": "run_batch", "p50_s": 7.0}
    bw = Batchwatch(base_url=server.url, timeout=2.0)

    bw.should_batch("gpt-5.6-sol", max_wait="15m")
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        t.done(output_tokens=4519)
    assert bw.flush(timeout=5.0)

    krop = _afslut(server)
    assert krop["acted_verdict"] is True
    assert krop["quoted_p50_s"] == 7.0
    assert "quoted_p90_s" not in krop, "opfandt en manglende p90"


def test_raadfelterne_er_paa_tilladelseslisten(server):
    """Raadfelterne slipper gennem _rens - ellers ville de blive filtreret vaek."""
    from batchwatch.client import TILLADTE_FELTER
    for felt in ("acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"):
        assert felt in TILLADTE_FELTER
