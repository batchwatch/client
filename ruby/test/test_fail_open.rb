# frozen_string_literal: true

# The most important requirement: a batchwatch outage must never stop the
# user's job.
#
# The tests here run against a port nobody listens on, and against a socket
# that listens but never answers. Neither may be noticeable to the caller -
# not as an exception and not as a wait that matters.
require_relative "test_helper"

class TestFailOpen < Minitest::Test
  include CleanEnv

  def test_track_does_not_raise_when_the_server_is_gone
    bw = Batchwatch::Client.new(base_url: closed_port, timeout: 0.5)
    result = nil
    bw.track("gpt-5.6-sol", input_tokens: 10) do |t|
      result = 2 + 2
      t.done(output_tokens: 5)
    end
    assert_equal 4, result
    assert bw.flush(timeout: 5.0)
  end

  def test_track_is_fast_when_the_server_hangs
    # If the client blocks on the network, the user pays for our outage.
    blackhole = BlackHole.new
    bw = Batchwatch::Client.new(base_url: blackhole.url, timeout: 0.5)
    t0 = Time.now
    bw.track("gpt-5.6-sol", input_tokens: 10) { |t| t.done(output_tokens: 5) }
    elapsed = Time.now - t0
    # The block itself must cost essentially nothing: all network happens on
    # background threads. The ceiling is generous to tolerate a busy machine.
    assert elapsed < 1.0, "track() blocked #{format('%.2f', elapsed)} s"
  ensure
    blackhole&.close
  end

  def test_the_callers_own_exception_gets_through
    # We swallow our own errors - never the caller's.
    bw = Batchwatch::Client.new(base_url: closed_port, timeout: 0.5)
    assert_raises(ZeroDivisionError) do
      bw.track("gpt-5.6-sol", input_tokens: 10) do |_t|
        1 / 0
      end
    end
    bw.flush(timeout: 5.0)
  end

  def test_should_batch_returns_the_callers_default
    bw = Batchwatch::Client.new(base_url: closed_port, timeout: 0.5)
    assert_equal false, bw.should_batch("gpt-5.6-sol", max_wait: "15m")
    assert_equal true, bw.should_batch("gpt-5.6-sol", max_wait: "15m", default: true)
  end

  def test_should_batch_holds_the_timeout_when_the_server_hangs
    # This one IS synchronous - the caller waits for the answer - so the
    # timeout is the only thing protecting him.
    blackhole = BlackHole.new
    bw = Batchwatch::Client.new(base_url: blackhole.url, timeout: 0.5)
    t0 = Time.now
    assert_equal false, bw.should_batch("gpt-5.6-sol", max_wait: "15m")
    elapsed = Time.now - t0
    assert elapsed < 3.0, "should_batch waited #{format('%.2f', elapsed)} s on a dead server"
  ensure
    blackhole&.close
  end

  def test_advice_and_wait_now_return_nil
    bw = Batchwatch::Client.new(base_url: closed_port, timeout: 0.5)
    assert_nil bw.advice("gpt-5.6-sol")
    assert_nil bw.wait_now("gpt-5.6-sol")
  end

  def test_server_errors_are_also_swallowed
    # 500 from a server that IS there. A different branch than "no connection".
    server = FakeServer.new
    server.responses["/v1"] = { "error" => "boom" }
    server.statuses["/v1"] = 500
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 1.0)
    assert_equal false, bw.should_batch("gpt-5.6-sol")
    bw.track("gpt-5.6-sol", input_tokens: 10) { |t| t.done(output_tokens: 5) }
    assert bw.flush(timeout: 5.0)
  ensure
    server&.close
  end

  def test_enabled_false_sends_nothing
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, enabled: false)
    bw.track("gpt-5.6-sol", input_tokens: 10) { |t| t.done(output_tokens: 5) }
    bw.flush(timeout: 2.0)
    assert_empty server.calls
  ensure
    server&.close
  end

  def test_positive_control_the_server_is_otherwise_called
    # Without this one the tests above prove nothing: a client that never sends
    # anything would also pass every one of them.
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    bw.track("gpt-5.6-sol", input_tokens: 10) { |t| t.done(output_tokens: 5) }
    assert bw.flush(timeout: 5.0)
    refute_empty server.calls_to("/v1/calls", "POST"), "no POST /v1/calls"
  ensure
    server&.close
  end
end
