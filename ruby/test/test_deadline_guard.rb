# frozen_string_literal: true

# The deadline guard (#178): shift a job to sync when it hits the deadline.
#
# The high-level bw.batch(...) job takes two callables - the batch-create and
# the synchronous fallback - and runs them itself. If the batch does not finish
# by the deadline, the guard cancels it, runs the fallback, returns that result,
# and reports the outcome down the existing #101 accuracy path.
#
# The tests use a FAKE batch handle we control, so we can make a batch that
# never completes (the deadline must fire) or completes on the Nth poll (it must
# not). The outcome report lands on the real loopback server, so we assert it on
# the bytes the server actually received.
require_relative "test_helper"

class TestDeadlineGuard < Minitest::Test
  include CleanEnv

  # A provider batch handle we can drive.
  #
  # +completes_after+ poll calls with a status the client reads as done; until
  # then it reports "in_progress". cancel records that it was called, matching
  # the handle.cancel shape the default cancel hook duck-types against.
  class FakeBatch
    attr_reader :cancelled

    def initialize(completes_after: nil, final_status: "completed")
      @id = "batch_test_0001"
      @polls = 0
      @completes_after = completes_after # nil -> never completes
      @final_status = final_status
      @cancelled = false
    end

    def status
      return "cancelled" if @cancelled
      if !@completes_after.nil? && @polls >= @completes_after
        return @final_status
      end

      "in_progress"
    end

    # The default poll hook reads .status; count the reads so a test can say
    # "finish on the 2nd look".
    def poll_hook
      @polls += 1
      Batchwatch.default_poll(self)
    end

    def cancel
      @cancelled = true
    end
  end

  # The last completion measurement the server received, or nil. /v1/calls
  # (start) is a POST too; the completion is a PATCH to /v1/calls/<id>.
  def outcome(server)
    patches = server.calls_to("/v1/calls/c_", "PATCH")
    patches.empty? ? nil : patches.last[:body]
  end

  # --------------------------------------------------------------- duration parse

  def test_deadline_parses_duration_strings
    assert_equal 900.0, Batchwatch.seconds("15m")
    assert_equal 21_600.0, Batchwatch.seconds("6h")
    assert_equal 30.0, Batchwatch.seconds("30s")
    assert_equal 172_800.0, Batchwatch.seconds("2d")
    assert_equal 45.0, Batchwatch.seconds(45)   # a bare number is seconds
    assert_nil Batchwatch.seconds(nil)          # no deadline -> no guard
  end

  def test_an_unparseable_deadline_is_no_guard_not_a_guess
    # Rule #30: we will not blow a deadline the caller never actually set.
    assert_nil Batchwatch.seconds("fifteen minutes")
    assert_nil Batchwatch.seconds("")
  end

  # ------------------------------------------------------------ completes in time

  def test_completes_in_time_returns_the_batch_result_no_fallback
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    batch = FakeBatch.new(completes_after: 1)   # done on the first poll

    fallback_ran = { n: 0 }
    on_deadline = lambda do
      fallback_ran[:n] += 1
      "SYNC RESULT"
    end

    job = bw.batch("gpt-5.6-sol", deadline: "15m",
                   on_deadline: on_deadline, poll: ->(_h) { batch.poll_hook })
    job.submit(-> { batch })
    result = job.result

    assert_same batch, result, "should hand back the completed batch handle"
    assert_equal 0, fallback_ran[:n], "the fallback ran when the batch was fine"
    assert_equal false, batch.cancelled, "cancelled a batch that completed in time"
    assert_equal false, job.fell_back
  ensure
    server&.close
  end

  def test_completes_in_time_reports_a_run_batch_hit
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    batch = FakeBatch.new(completes_after: 1)

    job = bw.batch("gpt-5.6-sol", deadline: "15m",
                   on_deadline: -> { "SYNC" }, poll: ->(_h) { batch.poll_hook })
    job.submit(-> { batch })
    job.result
    assert bw.flush(timeout: 5.0)

    body = outcome(server)
    refute_nil body, "no outcome reported - the test proves nothing"
    assert_equal true, body["acted_verdict"]
    assert_equal 900.0, body["deadline_s"]
  ensure
    server&.close
  end

  # ------------------------------------------------------------------- deadline

  def test_deadline_fires_cancels_runs_fallback_returns_its_result
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    batch = FakeBatch.new(completes_after: nil)   # never completes

    on_deadline = -> { "SYNC FALLBACK RESULT" }

    # A tiny deadline and a tiny poll interval so the test is fast; the guard
    # clamps the sleep to the deadline, so this returns in well under a second.
    job = bw.batch("gpt-5.6-sol", deadline: "0.2s", poll_interval: 0.05,
                   on_deadline: on_deadline, poll: ->(_h) { batch.poll_hook })
    job.submit(-> { batch })
    result = job.result

    assert_equal "SYNC FALLBACK RESULT", result, "did not return the fallback"
    assert_equal true, batch.cancelled, "the batch was not cancelled on fallback"
    assert_equal true, job.fell_back
  ensure
    server&.close
  end

  def test_deadline_fallback_reports_a_run_sync_outcome
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    batch = FakeBatch.new(completes_after: nil)

    job = bw.batch("gpt-5.6-sol", deadline: "0.2s", poll_interval: 0.05,
                   on_deadline: -> { "SYNC" }, poll: ->(_h) { batch.poll_hook })
    job.submit(-> { batch })
    job.result
    assert bw.flush(timeout: 5.0)

    body = outcome(server)
    refute_nil body, "no outcome reported on fallback"
    assert_equal false, body["acted_verdict"], "a fallback is a run_sync outcome"
    assert_equal 0.2, body["deadline_s"], "the deadline the guard used is reported"
  ensure
    server&.close
  end

  def test_a_failed_batch_falls_back_too
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    batch = FakeBatch.new(completes_after: 1, final_status: "failed")

    job = bw.batch("gpt-5.6-sol", deadline: "15m",
                   on_deadline: -> { "SYNC AFTER FAIL" },
                   poll: ->(_h) { batch.poll_hook })
    job.submit(-> { batch })
    result = job.result

    assert_equal "SYNC AFTER FAIL", result
    assert_equal true, job.fell_back
  ensure
    server&.close
  end

  # --------------------------------------------------------------------- misuse

  def test_result_before_submit_is_a_loud_error
    # The job path is the user's job, not telemetry: a misuse must not silently
    # strand the caller waiting on a result that never comes.
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    job = bw.batch("gpt-5.6-sol", deadline: "15m", on_deadline: -> { "X" })
    assert_raises(Batchwatch::BatchJobError) { job.result }
  ensure
    server&.close
  end

  def test_deadline_with_no_fallback_is_a_loud_error
    # If the deadline can fire but there is nothing to fall back to, say so - a
    # silent no-op would strand the caller.
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    batch = FakeBatch.new(completes_after: nil)

    job = bw.batch("gpt-5.6-sol", deadline: "0.1s", poll_interval: 0.02,
                   on_deadline: nil, poll: ->(_h) { batch.poll_hook })
    job.submit(-> { batch })
    assert_raises(Batchwatch::BatchJobError) { job.result }
  ensure
    server&.close
  end

  def test_double_submit_is_a_loud_error
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    job = bw.batch("gpt-5.6-sol", on_deadline: -> { "X" })
    job.submit(-> { FakeBatch.new(completes_after: 1) })
    assert_raises(Batchwatch::BatchJobError) do
      job.submit(-> { FakeBatch.new(completes_after: 1) })
    end
  ensure
    server&.close
  end

  # ------------------------------------------------------------------ idempotency

  def test_result_is_idempotent
    # A second result returns the same answer without re-waiting or re-reporting.
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    batch = FakeBatch.new(completes_after: nil)

    calls = { fallback: 0 }
    on_deadline = lambda do
      calls[:fallback] += 1
      "SYNC"
    end

    job = bw.batch("gpt-5.6-sol", deadline: "0.2s", poll_interval: 0.05,
                   on_deadline: on_deadline, poll: ->(_h) { batch.poll_hook })
    job.submit(-> { batch })
    first = job.result
    second = job.result

    assert_equal "SYNC", first
    assert_equal "SYNC", second
    assert_equal 1, calls[:fallback], "the fallback ran twice - result re-ran"
  ensure
    server&.close
  end

  # ------------------------------------------------------------- no payload leaks

  def test_the_job_never_sends_the_payload
    # The whole promise: the caller's payload never leaves the machine. The
    # create callable builds a body full of 'secret'; nothing the server sees may
    # contain it.
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)

    create = lambda do
      # A realistic provider call the client never inspects. If any of this
      # leaked, it would show up in what the server received.
      _payload = { "messages" => [{ "role" => "user",
                                    "content" => "SECRET-PROMPT-DO-NOT-LEAK" }] }
      FakeBatch.new(completes_after: nil)
    end

    job = bw.batch("gpt-5.6-sol", deadline: "0.2s", poll_interval: 0.05,
                   on_deadline: -> { "SECRET-FALLBACK-RESULT" },
                   poll: ->(h) { h.poll_hook })
    job.submit(create)
    job.result
    assert bw.flush(timeout: 5.0)

    received = server.everything_we_received
    refute_includes received, "SECRET-PROMPT-DO-NOT-LEAK"
    refute_includes received, "SECRET-FALLBACK-RESULT"
    # Positive control: the model DID go out, so this test is not vacuous.
    assert_includes received, "gpt-5.6-sol"
  ensure
    server&.close
  end

  def test_default_cancel_and_poll_duck_type_a_plain_object
    # The card example wires no poll/cancel: the defaults must work against a
    # plain handle that just carries .status and .cancel.
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    batch = FakeBatch.new(completes_after: nil)   # .status + .cancel only

    job = bw.batch("gpt-5.6-sol", deadline: "0.2s", poll_interval: 0.05,
                   on_deadline: -> { "SYNC" })    # no poll/cancel given
    job.submit(-> { batch })
    result = job.result

    assert_equal "SYNC", result
    assert_equal true, batch.cancelled, "the default cancel hook did not fire"
  ensure
    server&.close
  end
end
