# -*- coding: utf-8 -*-
"""The spool: measurements are not lost because the network was down.

It is exactly when things are struggling that the measurement is
interesting, so that is also exactly where a client without a spool loses
what you would have wanted to know.
"""
from __future__ import annotations

import json
import os

from conftest import closed_port

from batchwatch import Batchwatch
from batchwatch.spool import Spool


def _lines(path):
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        return [json.loads(l) for l in f if l.strip()]


def test_the_measurement_lands_on_disk_when_the_server_is_down(tmp_path):
    path = str(tmp_path / "spool.jsonl")
    bw = Batchwatch(base_url=closed_port(), token="tk_test", timeout=0.5,
                    spool=path)
    with bw.track("gpt-5.6-sol", input_tokens=9720) as t:
        t.done(output_tokens=4519)
    assert bw.flush(timeout=5.0)

    records = _lines(path)
    assert len(records) == 1
    p = records[0]
    # The whole measurement must be there - otherwise /v1/calls/complete
    # cannot accept it later.
    assert p["model"] == "gpt-5.6-sol"
    assert p["provider"] == "openai"
    assert p["mode"] == "batch"
    assert p["input_tokens"] == 9720
    assert p["output_tokens"] == 4519
    assert p["status"] == "completed"
    assert p["started_at"].endswith("Z")
    assert p["ended_at"].endswith("Z")


def test_the_spooled_records_are_sent_later(tmp_path, server):
    path = str(tmp_path / "spool.jsonl")

    down = Batchwatch(base_url=closed_port(), token="tk_test", timeout=0.5,
                      spool=path)
    for _ in range(3):
        with down.track("gpt-5.6-sol", input_tokens=100) as t:
            t.done(output_tokens=40)
    assert down.flush(timeout=5.0)
    assert len(_lines(path)) == 3

    up = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0,
                    spool=path)
    assert up.flush_spool() == 3

    calls = server.calls_to("/v1/calls/complete", "POST")
    assert len(calls) == 1
    assert isinstance(calls[0]["body"], list) and len(calls[0]["body"]) == 3
    assert calls[0]["headers"].get("authorization") == "Bearer tk_test"
    # The file - and the pending file - must be gone afterwards.
    assert not os.path.exists(path)
    assert not os.path.exists(path + ".pending")


def test_a_failed_send_loses_nothing(tmp_path):
    """If we still cannot reach the server, the records must stay put."""
    path = str(tmp_path / "spool.jsonl")
    s = Spool(path)
    s.append({"model": "m", "input_tokens": 1})
    s.append({"model": "m", "input_tokens": 2})

    bw = Batchwatch(base_url=closed_port(), token="tk_test", timeout=0.5,
                    spool=path)
    assert bw.flush_spool() == 0
    assert len(_lines(path + ".pending")) == 2

    # ... and the next attempt takes them along again.
    assert Spool(path).size() == 2


def test_without_a_token_nothing_is_spooled(tmp_path):
    """/v1/calls/complete requires a key. A file we can never send is not
    data protection, it is a disk leak - so we leave it be."""
    path = str(tmp_path / "spool.jsonl")
    bw = Batchwatch(base_url=closed_port(), timeout=0.5, spool=path)
    assert bw.spool is None
    with bw.track("gpt-5.6-sol", input_tokens=10) as t:
        t.done(output_tokens=5)
    assert bw.flush(timeout=5.0)
    assert not os.path.exists(path)


def test_spool_can_be_turned_off(tmp_path):
    bw = Batchwatch(base_url=closed_port(), token="tk_test", timeout=0.5,
                    spool=None)
    assert bw.spool is None
    assert bw.flush_spool() == 0


def test_spool_has_a_cap(tmp_path):
    """A week of downtime must not fill up the user's disk."""
    path = str(tmp_path / "spool.jsonl")
    s = Spool(path, max_bytes=100)
    assert s.append({"model": "m" * 150}) is True
    assert s.append({"model": "another one"}) is False
    assert len(_lines(path)) == 1


def test_a_half_line_after_a_crash_does_not_cost_the_rest(tmp_path):
    path = str(tmp_path / "spool.jsonl")
    s = Spool(path)
    s.append({"model": "a"})
    with open(path, "a", encoding="utf-8") as f:
        f.write('{"model": "b", "inp')          # crash mid-write
    s.append({"model": "c"})
    records = s.take()
    assert [p["model"] for p in records] == ["a", "c"]


def test_it_drains_itself_when_the_network_comes_back(tmp_path, server):
    """The user who never calls flush_spool must also get his data sent. We
    try right after a successful call - because then we KNOW the network is
    up."""
    path = str(tmp_path / "spool.jsonl")
    s = Spool(path)
    s.append({"provider": "openai", "model": "gpt-5.6-sol", "mode": "batch",
              "input_tokens": 100, "output_tokens": None, "status": "completed",
              "started_at": "2026-08-25T10:00:00Z",
              "ended_at": "2026-08-25T10:04:00Z"})

    bw = Batchwatch(base_url=server.url, token="tk_test", timeout=2.0,
                    spool=path)
    with bw.track("gpt-5.6-sol", input_tokens=10) as t:
        t.done(output_tokens=5)
    assert bw.flush(timeout=5.0)

    assert server.calls_to("/v1/calls/complete", "POST"), \
        "the spool was not drained on its own"
    assert not os.path.exists(path)


def test_concurrent_completions_do_not_lose_measurements(tmp_path):
    """Regression test on a bug that was there.

    Three track() completions at once produced two lines in the spool: each
    background thread found the end of the file and wrote, and on Windows
    that is not atomic. Here 40 run concurrently - without the lock in Spool
    the test fails.
    """
    import threading

    path = str(tmp_path / "spool.jsonl")
    s = Spool(path)
    n = 40
    ready = threading.Barrier(n)

    def write(i):
        ready.wait()                     # everyone writes at the same time
        s.append({"model": "gpt-5.6-sol", "input_tokens": i})

    threads = [threading.Thread(target=write, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    records = _lines(path)
    assert len(records) == n
    assert sorted(p["input_tokens"] for p in records) == list(range(n))
