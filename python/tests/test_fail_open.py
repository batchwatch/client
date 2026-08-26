# -*- coding: utf-8 -*-
"""Det vigtigste krav: et batchwatch-udfald maa aldrig stoppe brugerens job.

Testene her koerer mod en port ingen lytter paa, og mod en socket der
lytter men aldrig svarer. Ingen af delene maa kunne maerkes af kalderen -
hverken som en undtagelse eller som en ventetid der betyder noget.
"""
from __future__ import annotations

import time

import pytest
from conftest import lukket_port

from batchwatch import Batchwatch


def test_track_kaster_ikke_naar_serveren_er_vaek():
    bw = Batchwatch(base_url=lukket_port(), timeout=0.5)
    with bw.track("gpt-5.6-sol", input_tokens=10) as t:
        resultat = 2 + 2
        t.done(output_tokens=5)
    assert resultat == 4
    assert bw.flush(timeout=5.0)


def test_track_er_hurtig_naar_serveren_haenger(sorthul):
    """Blokerer klienten paa netvaerket, betaler brugeren for vores nedbrud."""
    bw = Batchwatch(base_url=sorthul.url, timeout=0.5)
    t0 = time.time()
    with bw.track("gpt-5.6-sol", input_tokens=10) as t:
        t.done(output_tokens=5)
    brugt = time.time() - t0
    # Selve blokken maa stort set ikke koste noget: alt netvaerk ligger i
    # baggrundstraade. Loftet er rundhaandet for at taale en travl maskine.
    assert brugt < 1.0, "track() blokerede %.2f s" % brugt


def test_brugerens_egen_undtagelse_slipper_igennem():
    """Vi sluger vores egne fejl - aldrig kalderens."""
    bw = Batchwatch(base_url=lukket_port(), timeout=0.5)
    with pytest.raises(ZeroDivisionError):
        with bw.track("gpt-5.6-sol", input_tokens=10):
            1 / 0
    bw.flush(timeout=5.0)


def test_should_batch_giver_kalderens_default_tilbage():
    bw = Batchwatch(base_url=lukket_port(), timeout=0.5)
    assert bw.should_batch("gpt-5.6-sol", max_wait="15m") is False
    assert bw.should_batch("gpt-5.6-sol", max_wait="15m", default=True) is True


def test_should_batch_holder_timeouten_naar_serveren_haenger(sorthul):
    """Denne ER synkron - kalderen venter paa svaret - saa timeouten er
    det eneste der beskytter ham."""
    bw = Batchwatch(base_url=sorthul.url, timeout=0.5)
    t0 = time.time()
    assert bw.should_batch("gpt-5.6-sol", max_wait="15m") is False
    brugt = time.time() - t0
    assert brugt < 3.0, "should_batch ventede %.2f s paa en doed server" % brugt


def test_advice_og_wait_now_returnerer_none():
    bw = Batchwatch(base_url=lukket_port(), timeout=0.5)
    assert bw.advice("gpt-5.6-sol") is None
    assert bw.wait_now("gpt-5.6-sol") is None


def test_serverfejl_er_ogsaa_fejl_der_sluges(server):
    """500 fra en server der ER der. En anden gren end 'ingen forbindelse'."""
    server.svar["/v1"] = {"error": "boom"}
    server.status["/v1"] = 500
    bw = Batchwatch(base_url=server.url, timeout=1.0)
    assert bw.should_batch("gpt-5.6-sol") is False
    with bw.track("gpt-5.6-sol", input_tokens=10) as t:
        t.done(output_tokens=5)
    assert bw.flush(timeout=5.0)


def test_enabled_false_sender_intet(server):
    bw = Batchwatch(base_url=server.url, enabled=False)
    with bw.track("gpt-5.6-sol", input_tokens=10) as t:
        t.done(output_tokens=5)
    bw.flush(timeout=2.0)
    assert server.kald == []


def test_positiv_kontrol_serveren_bliver_ellers_kaldt(server):
    """Uden den her beviser testene ovenfor ingenting: en klient der aldrig
    sender noget ville ogsaa bestaa dem alle sammen."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    with bw.track("gpt-5.6-sol", input_tokens=10) as t:
        t.done(output_tokens=5)
    assert bw.flush(timeout=5.0)
    assert server.kald_til("/v1/calls", "POST"), "ingen POST /v1/calls"
