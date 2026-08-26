# -*- coding: utf-8 -*-
"""Faelles testudstyr.

Testene koerer mod en RIGTIG HTTP-server paa loopback, ikke mod en
monkeypatchet urllib. Vi tester at klienten opfoerer sig ordentligt paa
netvaerket - saa skal netvaerket ogsaa vaere med.

Alle servere binder til port 0. Portnumre er delt med alt andet paa
maskinen, og en fast port ville goere testen flaky af grunde der intet har
med batchwatch at goere.
"""
from __future__ import annotations

import json
import os
import socket
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))


class FalskServer:
    """En batchwatch-server der optager alt hvad den faar."""

    def __init__(self, svar=None, status=None):
        self.kald = []                 # [{method, path, headers, body}]
        self.raa = []                  # de raa bytes vi modtog
        self.svar = svar or {}         # sti-praefiks -> krop
        self.status = status or {}     # sti-praefiks -> statuskode
        self._laas = threading.Lock()

        optager = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def _haandter(self, metode):
                n = int(self.headers.get("content-length") or 0)
                raa = self.rfile.read(n) if n else b""
                try:
                    krop = json.loads(raa.decode("utf-8")) if raa else None
                except ValueError:
                    krop = None
                with optager._laas:
                    optager.kald.append({
                        "method": metode, "path": self.path,
                        "headers": {k.lower(): v for k, v in self.headers.items()}, "body": krop,
                    })
                    optager.raa.append(raa)
                sti = self.path.split("?")[0]
                krop_ud, kode = optager._svar_for(sti, metode)
                data = json.dumps(krop_ud).encode("utf-8")
                self.send_response(kode)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                self._haandter("GET")

            def do_POST(self):
                self._haandter("POST")

            def do_PATCH(self):
                self._haandter("PATCH")

            def do_DELETE(self):
                self._haandter("DELETE")

            def log_message(self, *a):
                pass

        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.port = self.srv.server_address[1]
        self.url = "http://127.0.0.1:%d" % self.port
        self.traad = threading.Thread(target=self.srv.serve_forever, daemon=True)
        self.traad.start()

    def _svar_for(self, sti, metode):
        for praefiks, krop in self.svar.items():
            if sti.startswith(praefiks):
                return krop, self.status.get(praefiks, 200)
        if sti.startswith("/v1/calls/complete"):
            n = len(self.kald[-1]["body"] or []) if self.kald else 0
            return {"accepted": n, "rejected": 0, "ids": [], "errors": []}, 201
        if sti == "/v1/calls" and metode == "POST":
            return {"id": "c_test0000000000000001", "recorded_at": 0}, 201
        if sti.startswith("/v1/calls/"):
            return {"id": sti.rsplit("/", 1)[-1], "duration_s": 1,
                    "status": "completed"}, 200
        return {"verdict": "run_batch"}, 200

    def kald_til(self, praefiks, metode=None):
        with self._laas:
            return [k for k in self.kald
                    if k["path"].startswith(praefiks)
                    and (metode is None or k["method"] == metode)]

    def alt_vi_modtog(self):
        """Alt: stier, headere og kroppe, som een streng."""
        with self._laas:
            dele = []
            for k, r in zip(self.kald, self.raa):
                dele.append(k["path"])
                dele.append(json.dumps(k["headers"]))
                dele.append(r.decode("utf-8", "replace"))
            return "\n".join(dele)

    def luk(self):
        self.srv.shutdown()
        self.srv.server_close()


class SortHul:
    """Lytter, men svarer aldrig. Til at bevise at timeouten holder.

    En lukket port giver 'connection refused' med det samme og tester
    dermed ikke timeouten - kun fejlhaandteringen. Her accepterer vi
    aldrig forbindelsen, saa klienten sidder og venter indtil den selv
    giver op.
    """

    def __init__(self):
        self.s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.s.bind(("127.0.0.1", 0))
        self.s.listen(8)
        self.port = self.s.getsockname()[1]
        self.url = "http://127.0.0.1:%d" % self.port

    def luk(self):
        self.s.close()


def lukket_port():
    """En port ingen lytter paa. Giver oejeblikkelig connection refused."""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return "http://127.0.0.1:%d" % port


@pytest.fixture
def server():
    s = FalskServer()
    try:
        yield s
    finally:
        s.luk()


@pytest.fixture
def sorthul():
    h = SortHul()
    try:
        yield h
    finally:
        h.luk()


@pytest.fixture(autouse=True)
def rene_omgivelser(monkeypatch, tmp_path):
    """Ingen test maa afhaenge af udviklerens egne miljoevariabler.

    BATCHWATCH_SPOOL peges paa testens egen mappe: standardstien ligger i
    systemets temp-mappe, og en test maa aldrig skrive i den fil en rigtig
    pipeline paa maskinen ogsaa bruger.
    """
    for navn in ("BATCHWATCH_TOKEN", "BATCHWATCH_URL", "BATCHWATCH_TIMEOUT"):
        monkeypatch.delenv(navn, raising=False)
    monkeypatch.setenv("BATCHWATCH_SPOOL", str(tmp_path / "spool.jsonl"))

    # Afslutningen venter paa start-kaldets id. Tre sekunder er rigtigt i
    # drift og spild i en testkoersel - serverne her svarer paa mikrosekunder,
    # og dem der aldrig svarer skal vi netop ikke vente paa.
    import batchwatch.client as C
    monkeypatch.setattr(C, "ID_VENT_S", 0.5)
