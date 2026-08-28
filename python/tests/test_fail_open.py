# -*- coding: utf-8 -*-
"""The most important requirement: a batchwatch failure must never stop the
user's job.

The tests here run against a port nobody listens on, and against a socket
that listens but never answers. Neither may be noticeable to the caller -
neither as an exception nor as a wait that matters.
"""
from __future__ import annotations

import time

import pytest
from conftest import closed_port

from batchwatch import Batchwatch


def test_track_does_not_raise_when_the_server_is_gone():
    bw = Batchwatch(base_url=closed_port(), timeout=0.5)
    with bw.track("gpt-5.6-sol", input_tokens=10) as t:
        result = 2 + 2
        t.done(output_tokens=5)
    assert result == 4
    assert bw.flush(timeout=5.0)


def test_track_is_fast_when_the_server_hangs(black_hole):
    """If the client blocks on the network, the user pays for our failure."""
    bw = Batchwatch(base_url=black_hole.url, timeout=0.5)
    t0 = time.time()
    with bw.track("gpt-5.6-sol", input_tokens=10) as t:
        t.done(output_tokens=5)
    elapsed = time.time() - t0
    # The block itself must cost almost nothing: all network happens on
    # background threads. The ceiling is generous to tolerate a busy machine.
    assert elapsed < 1.0, "track() blocked %.2f s" % elapsed


def test_the_users_own_exception_passes_through():
    """We swallow our own errors - never the caller's."""
    bw = Batchwatch(base_url=closed_port(), timeout=0.5)
    with pytest.raises(ZeroDivisionError):
        with bw.track("gpt-5.6-sol", input_tokens=10):
            1 / 0
    bw.flush(timeout=5.0)


def test_should_batch_returns_the_callers_default():
    bw = Batchwatch(base_url=closed_port(), timeout=0.5)
    assert bw.should_batch("gpt-5.6-sol", max_wait="15m") is False
    assert bw.should_batch("gpt-5.6-sol", max_wait="15m", default=True) is True


def test_should_batch_holds_the_timeout_when_the_server_hangs(black_hole):
    """This one IS synchronous - the caller waits for the answer - so the
    timeout is the only thing that protects him."""
    bw = Batchwatch(base_url=black_hole.url, timeout=0.5)
    t0 = time.time()
    assert bw.should_batch("gpt-5.6-sol", max_wait="15m") is False
    elapsed = time.time() - t0
    assert elapsed < 3.0, "should_batch waited %.2f s on a dead server" % elapsed


def test_advice_and_wait_now_return_none():
    bw = Batchwatch(base_url=closed_port(), timeout=0.5)
    assert bw.advice("gpt-5.6-sol") is None
    assert bw.wait_now("gpt-5.6-sol") is None


def test_server_errors_are_also_errors_that_get_swallowed(server):
    """500 from a server that IS there. A different branch than 'no connection'."""
    server.responses["/v1"] = {"error": "boom"}
    server.statuses["/v1"] = 500
    bw = Batchwatch(base_url=server.url, timeout=1.0)
    assert bw.should_batch("gpt-5.6-sol") is False
    with bw.track("gpt-5.6-sol", input_tokens=10) as t:
        t.done(output_tokens=5)
    assert bw.flush(timeout=5.0)


def test_enabled_false_sends_nothing(server):
    bw = Batchwatch(base_url=server.url, enabled=False)
    with bw.track("gpt-5.6-sol", input_tokens=10) as t:
        t.done(output_tokens=5)
    bw.flush(timeout=2.0)
    assert server.calls == []


def test_positive_control_the_server_does_otherwise_get_called(server):
    """Without this one the tests above prove nothing: a client that never
    sends anything would also pass them all."""
    bw = Batchwatch(base_url=server.url, timeout=2.0)
    with bw.track("gpt-5.6-sol", input_tokens=10) as t:
        t.done(output_tokens=5)
    assert bw.flush(timeout=5.0)
    assert server.calls_to("/v1/calls", "POST"), "no POST /v1/calls"
