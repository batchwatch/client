# -*- coding: utf-8 -*-
"""Abonnement paa udfaldsvarsling fra klienten.

Serverruten er pr. noegle: alle tre kald baerer kalderens Bearer-token, og
uden en noegle er der ingen at binde abonnementet til. Derfor fejler DE HER
metoder IKKE aabent som maalings-vejen - de rejser en klar fejl, saa en
bruger der tror han abonnerede ikke tavst stod uden.
"""
from __future__ import annotations

import pytest

from batchwatch import Batchwatch, BatchwatchAuthError

# Serverens svar-former, taget ordret fra den dokumenterede kontrakt
# paa /v1/subscriptions (se /docs/alerts): POST returnerer den oprettede
# raekke (med klartekst-secret KUN naar serveren selv fandt paa den),
# GET pakker listen i {"subscriptions": [...]}, DELETE svarer
# {id, revoked}.
GENERERET_SECRET = "whsec_serveren_fandt_paa_den_her_een_gang"


def test_subscribe_poster_stien_og_kroppen_og_returnerer_raekken(server):
    server.svar["/v1/subscriptions"] = {
        "id": 5, "channel": "webhook", "target": "https://eksempel.dk/hook",
        "providers": ["openai"], "models": None, "min_severity": "severe",
        "created_at": 111, "has_secret": True,
        "secret": GENERERET_SECRET,
        "secret_note": "gemmes krypteret; vises kun her og aldrig igen",
    }
    bw = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0)
    r = bw.subscribe("webhook", "https://eksempel.dk/hook",
                     providers="openai", min_severity="severe")

    # Vi fik raekken tilbage - inkl. engangs-hemmeligheden serveren genererede.
    assert r["id"] == 5
    assert r["secret"] == GENERERET_SECRET

    kald = server.kald_til("/v1/subscriptions", "POST")
    assert len(kald) == 1, "der blev ikke POSTet praecis eet abonnement"
    k = kald[0]
    assert k["path"] == "/v1/subscriptions"
    assert k["headers"]["authorization"] == "Bearer tk_test"
    # Kroppen bygges KUN af de felter der ikke er None.
    assert k["body"] == {"channel": "webhook", "target": "https://eksempel.dk/hook",
                         "providers": "openai", "min_severity": "severe"}
    assert "secret" not in k["body"]
    assert "models" not in k["body"]


def test_subscribe_slack_uden_secret(server):
    server.svar["/v1/subscriptions"] = {
        "id": 6, "channel": "slack", "target": "https://hooks.slack.com/x",
        "providers": None, "models": None, "min_severity": None,
        "created_at": 222, "has_secret": False,
    }
    bw = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0)
    r = bw.subscribe("slack", "https://hooks.slack.com/x")

    assert r["channel"] == "slack"
    assert r["has_secret"] is False
    # Slack faar aldrig en secret - og vi sender heller ikke feltet med.
    k = server.kald_til("/v1/subscriptions", "POST")[-1]
    assert k["body"] == {"channel": "slack", "target": "https://hooks.slack.com/x"}
    assert "secret" not in r


def test_subscriptions_getter_listen(server):
    server.svar["/v1/subscriptions"] = {"subscriptions": [
        {"id": 1, "channel": "webhook", "target": "https://a.dk/h",
         "providers": None, "models": None, "min_severity": None,
         "created_at": 1, "last_ok_at": None, "fail_streak": 0, "has_secret": True},
        {"id": 2, "channel": "slack", "target": "https://hooks.slack.com/y",
         "providers": ["openai"], "models": None, "min_severity": "degraded",
         "created_at": 2, "last_ok_at": 9, "fail_streak": 0, "has_secret": False},
    ]}
    bw = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0)
    liste = bw.subscriptions()

    # Metoden pakker {"subscriptions": [...]} ud og giver selve listen tilbage.
    assert isinstance(liste, list)
    assert [s["id"] for s in liste] == [1, 2]

    kald = server.kald_til("/v1/subscriptions", "GET")
    assert len(kald) == 1
    assert kald[0]["headers"]["authorization"] == "Bearer tk_test"


def test_subscriptions_tom_liste_naar_intet_findes(server):
    server.svar["/v1/subscriptions"] = {"subscriptions": []}
    bw = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0)
    assert bw.subscriptions() == []


def test_unsubscribe_deleter_paa_id(server):
    server.svar["/v1/subscriptions/7"] = {"id": 7, "revoked": True}
    bw = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0)
    r = bw.unsubscribe(7)

    assert r == {"id": 7, "revoked": True}
    kald = server.kald_til("/v1/subscriptions/7", "DELETE")
    assert len(kald) == 1, "der blev ikke sendt praecis eet DELETE"
    assert kald[0]["path"] == "/v1/subscriptions/7"
    assert kald[0]["headers"]["authorization"] == "Bearer tk_test"


def test_uden_token_rejser_klar_fejl_og_kalder_ikke(server):
    """Ingen tavs no-op: uden noegle er abonnementet en loegn, saa vi siger det."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)          # ingen token
    assert bw.token is None

    with pytest.raises(BatchwatchAuthError):
        bw.subscribe("webhook", "https://eksempel.dk/hook")
    with pytest.raises(BatchwatchAuthError):
        bw.subscriptions()
    with pytest.raises(BatchwatchAuthError):
        bw.unsubscribe(7)

    # Og vi naaede aldrig netvaerket - fejlen faldt foer kaldet.
    assert server.kald == []
