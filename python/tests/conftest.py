# -*- coding: utf-8 -*-
"""Shared test fixtures.

The tests run against a REAL HTTP server on loopback, not against a
monkeypatched urllib. We test that the client behaves properly on the
network - so the network should be part of it too.

All servers bind to port 0. Port numbers are shared with everything else on
the machine, and a fixed port would make the test flaky for reasons that
have nothing to do with batchwatch.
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


class FakeServer:
    """A batchwatch server that records everything it receives."""

    def __init__(self, responses=None, statuses=None):
        self.calls = []                # [{method, path, headers, body}]
        self.raw = []                  # the raw bytes we received
        self.responses = responses or {}   # path-prefix -> body
        self.statuses = statuses or {}      # path-prefix -> status code
        self._lock = threading.Lock()

        recorder = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def _handle(self, method):
                n = int(self.headers.get("content-length") or 0)
                raw = self.rfile.read(n) if n else b""
                try:
                    body = json.loads(raw.decode("utf-8")) if raw else None
                except ValueError:
                    body = None
                with recorder._lock:
                    recorder.calls.append({
                        "method": method, "path": self.path,
                        "headers": {k.lower(): v for k, v in self.headers.items()}, "body": body,
                    })
                    recorder.raw.append(raw)
                path = self.path.split("?")[0]
                out_body, code = recorder._response_for(path, method)
                data = json.dumps(out_body).encode("utf-8")
                self.send_response(code)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                self._handle("GET")

            def do_POST(self):
                self._handle("POST")

            def do_PATCH(self):
                self._handle("PATCH")

            def do_DELETE(self):
                self._handle("DELETE")

            def log_message(self, *a):
                pass

        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.port = self.srv.server_address[1]
        self.url = "http://127.0.0.1:%d" % self.port
        self.thread = threading.Thread(target=self.srv.serve_forever, daemon=True)
        self.thread.start()

    def _response_for(self, path, method):
        for prefix, body in self.responses.items():
            if path.startswith(prefix):
                return body, self.statuses.get(prefix, 200)
        if path.startswith("/v1/calls/complete"):
            n = len(self.calls[-1]["body"] or []) if self.calls else 0
            return {"accepted": n, "rejected": 0, "ids": [], "errors": []}, 201
        if path == "/v1/calls" and method == "POST":
            return {"id": "c_test0000000000000001", "recorded_at": 0}, 201
        if path.startswith("/v1/calls/"):
            return {"id": path.rsplit("/", 1)[-1], "duration_s": 1,
                    "status": "completed"}, 200
        return {"verdict": "run_batch"}, 200

    def calls_to(self, prefix, method=None):
        with self._lock:
            return [k for k in self.calls
                    if k["path"].startswith(prefix)
                    and (method is None or k["method"] == method)]

    def everything_received(self):
        """Everything: paths, headers and bodies, as one string."""
        with self._lock:
            parts = []
            for k, r in zip(self.calls, self.raw):
                parts.append(k["path"])
                parts.append(json.dumps(k["headers"]))
                parts.append(r.decode("utf-8", "replace"))
            return "\n".join(parts)

    def close(self):
        self.srv.shutdown()
        self.srv.server_close()


class BlackHole:
    """Listens, but never answers. To prove that the timeout holds.

    A closed port gives 'connection refused' immediately and therefore does
    not test the timeout - only the error handling. Here we never accept the
    connection, so the client sits and waits until it gives up on its own.
    """

    def __init__(self):
        self.s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.s.bind(("127.0.0.1", 0))
        self.s.listen(8)
        self.port = self.s.getsockname()[1]
        self.url = "http://127.0.0.1:%d" % self.port

    def close(self):
        self.s.close()


def closed_port():
    """A port nobody listens on. Gives immediate connection refused."""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return "http://127.0.0.1:%d" % port


@pytest.fixture
def server():
    s = FakeServer()
    try:
        yield s
    finally:
        s.close()


@pytest.fixture
def black_hole():
    h = BlackHole()
    try:
        yield h
    finally:
        h.close()


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch, tmp_path):
    """No test may depend on the developer's own environment variables.

    BATCHWATCH_SPOOL is pointed at the test's own directory: the default
    path lives in the system temp directory, and a test must never write to
    the file a real pipeline on the machine also uses.
    """
    for name in ("BATCHWATCH_TOKEN", "BATCHWATCH_URL", "BATCHWATCH_TIMEOUT"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("BATCHWATCH_SPOOL", str(tmp_path / "spool.jsonl"))

    # The completion waits for the start call's id. Three seconds is right in
    # production and wasteful in a test run - the servers here answer in
    # microseconds, and the ones that never answer are exactly what we must
    # not wait for.
    import batchwatch.client as C
    monkeypatch.setattr(C, "ID_WAIT_S", 0.5)
