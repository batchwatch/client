# frozen_string_literal: true

# Partial completion (#180): landed / failed / expired, mapped by custom_id.
#
# A real batch is not binary. A job of 20,000 requests comes back with some
# landed, some failed per-request, and some never returned before the 24h expiry
# - and the gap between "the job completed" and "all 20,000 came back" is where
# silent data loss lives. job.split separates the three, mapped to the caller's
# own objects by custom_id (never by index), and retry_failed resubmits only the
# failed subset, once.
#
# Fixtures cover all three shapes; the ordering test must fail against a
# zip-by-index implementation; retry_failed is proven idempotent; and no expired
# job ever reports as complete.
require_relative "test_helper"

class TestPartialCompletion < Minitest::Test
  include CleanEnv

  # A provider batch output line is {custom_id, response|error}. These build the
  # three shapes the card names.
  def ok(cid, value: "ok")
    { "custom_id" => cid, "response" => { "status_code" => 200, "body" => value },
      "error" => nil }
  end

  def err(cid, msg: "boom")
    { "custom_id" => cid, "response" => nil, "error" => { "message" => msg } }
  end

  def http_err(cid, code: 500)
    { "custom_id" => cid, "response" => { "status_code" => code }, "error" => nil }
  end

  class DummyHandle
    attr_reader :status

    def initialize(status: "completed")
      @id = "batch_partial"
      @status = status
    end
  end

  def make_job(server, handle: nil)
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    job = bw.batch("gpt-5.6-sol", on_deadline: -> { "SYNC" },
                   poll: ->(_h) { true }, use_p50_cadence: false)
    job.submit(-> { handle || DummyHandle.new })
    [bw, job]
  end

  # ---------------------------------------------------------- shape 1: fully landed

  def test_fully_landed_is_complete
    server = FakeServer.new
    _bw, job = make_job(server)
    submitted = ["r-1", "r-2", "r-3"]
    results = [ok("r-1"), ok("r-2"), ok("r-3")]

    res = job.split(results, submitted)
    assert_equal 3, res.landed
    assert_equal 0, res.failed
    assert_equal 0, res.expired
    assert_equal true, res.complete?
    assert_equal ["r-1", "r-2", "r-3"], res.landed_ids.sort
  ensure
    server&.close
  end

  # ------------------------------------------------ shape 2: partial per-request fail

  def test_partial_with_per_request_failures_splits_landed_from_failed
    # Both an error field and a non-2xx status_code count as failed.
    server = FakeServer.new
    _bw, job = make_job(server)
    submitted = ["r-1", "r-2", "r-3", "r-4"]
    results = [ok("r-1"), err("r-2"), http_err("r-3", code: 429), ok("r-4")]

    res = job.split(results, submitted)
    assert_equal 2, res.landed
    assert_equal 2, res.failed
    assert_equal 0, res.expired
    assert_equal ["r-1", "r-4"], res.landed_ids.sort
    assert_equal ["r-2", "r-3"], res.failed_ids.sort
    assert_equal false, res.complete?, "a job with failures reported complete"
  ensure
    server&.close
  end

  # ------------------------------------------------------ shape 3: expired outstanding

  def test_expired_with_work_outstanding_is_never_complete
    # Requests submitted but never returned are expired. A job with outstanding
    # work at expiry must NEVER read as complete.
    server = FakeServer.new
    _bw, job = make_job(server)
    submitted = ["r-1", "r-2", "r-3", "r-4", "r-5"]
    # Only 1-3 came back before the 24h cutoff; 4 and 5 are outstanding.
    results = [ok("r-1"), ok("r-2"), err("r-3")]

    res = job.split(results, submitted)
    assert_equal 2, res.landed
    assert_equal 1, res.failed
    assert_equal 2, res.expired
    assert_equal ["r-4", "r-5"], res.expired_ids.sort
    assert_equal false, res.complete?, "an expired job reported as complete - silent loss"
    assert_equal 5, res.total, "the split lost requests: #{res.total} != 5"
  ensure
    server&.close
  end

  # ------------------------------------------------------------------- ordering

  def test_out_of_order_results_map_to_the_right_caller_objects
    # Provider ordering is not guaranteed. Results returned out of order must map
    # to the correct caller objects - by custom_id, never by index.
    #
    # This test is CONSTRUCTED to fail a zip-by-index implementation: the submit
    # order and the result order disagree, and the result BODY names the caller
    # object it belongs to, so a positional map lands the wrong body on the wrong
    # id and the assertion catches it.
    server = FakeServer.new
    _bw, job = make_job(server)
    submitted = ["alpha", "beta", "gamma"]
    # Results come back in a DIFFERENT order, each body naming its true owner.
    results = [
      ok("gamma", value: "BODY-FOR-GAMMA"),
      ok("alpha", value: "BODY-FOR-ALPHA"),
      ok("beta", value: "BODY-FOR-BETA")
    ]

    res = job.split(results, submitted)

    # The map-back is by id: each caller object gets ITS body.
    assert_equal "BODY-FOR-ALPHA", res.result_for("alpha")["response"]["body"]
    assert_equal "BODY-FOR-BETA", res.result_for("beta")["response"]["body"]
    assert_equal "BODY-FOR-GAMMA", res.result_for("gamma")["response"]["body"]

    # The zip-by-index bug would map submitted[0]='alpha' to results[0]=gamma's
    # body. Assert explicitly that did NOT happen.
    refute_equal "BODY-FOR-GAMMA", res.result_for("alpha")["response"]["body"],
                 "zip-by-index mapping: alpha got gamma's result"
  ensure
    server&.close
  end

  def test_a_zip_by_index_baseline_would_get_it_wrong
    # The negative control: demonstrate that the naive zip-by-index actually
    # produces the wrong mapping on this fixture, so the test above is
    # meaningfully guarding against a real mistake and not a strawman.
    server = FakeServer.new
    submitted = ["alpha", "beta", "gamma"]
    results = [
      ok("gamma", value: "BODY-FOR-GAMMA"),
      ok("alpha", value: "BODY-FOR-ALPHA"),
      ok("beta", value: "BODY-FOR-BETA")
    ]
    # The mistake the SDK must not make:
    zip_map = submitted.zip(results).to_h
    assert_equal "BODY-FOR-GAMMA", zip_map["alpha"]["response"]["body"],
                 "fixture no longer exercises the ordering bug"

    # The SDK does it right:
    _bw, job = make_job(server)
    res = job.split(results, submitted)
    assert_equal "BODY-FOR-ALPHA", res.result_for("alpha")["response"]["body"]
  ensure
    server&.close
  end

  # -------------------------------------------------------- retry_failed

  def test_retry_failed_resubmits_only_the_failed_subset
    # retry_failed hands the resubmit callable ONLY the failed ids, and returns a
    # fresh child job over them.
    server = FakeServer.new
    _bw, job = make_job(server)
    submitted = ["r-1", "r-2", "r-3"]
    results = [ok("r-1"), err("r-2"), err("r-3")]
    res = job.split(results, submitted)

    got = {}
    resubmit = lambda do |failed_ids|
      got[:ids] = failed_ids.to_a
      DummyHandle.new
    end

    child = job.retry_failed(resubmit, result: res)
    refute_nil child
    assert_equal ["r-2", "r-3"], got[:ids].sort, "retried the wrong subset"
    refute_includes got[:ids], "r-1", "retried a request that landed"
  ensure
    server&.close
  end

  def test_retry_failed_is_idempotent_two_calls_one_retry
    # Calling retry_failed twice submits ONE retry. Duplicating a 20,000-request
    # job is an expensive failure a library must make impossible.
    server = FakeServer.new
    _bw, job = make_job(server)
    submitted = ["r-1", "r-2", "r-3"]
    results = [ok("r-1"), err("r-2"), err("r-3")]
    res = job.split(results, submitted)

    calls = { n: 0 }
    resubmit = lambda do |_failed_ids|
      calls[:n] += 1
      DummyHandle.new
    end

    first = job.retry_failed(resubmit, result: res)
    second = job.retry_failed(resubmit, result: res)

    assert_equal 1, calls[:n], "retry_failed submitted #{calls[:n]} times, not once"
    assert_same first, second, "a second retry_failed made a different child"
  ensure
    server&.close
  end

  def test_retry_failed_with_nothing_failed_is_a_no_op
    # A clean batch has nothing to retry: no child, no empty batch submitted.
    server = FakeServer.new
    _bw, job = make_job(server)
    submitted = ["r-1", "r-2"]
    results = [ok("r-1"), ok("r-2")]
    res = job.split(results, submitted)

    calls = { n: 0 }
    resubmit = lambda do |_failed_ids|
      calls[:n] += 1
      DummyHandle.new
    end

    child = job.retry_failed(resubmit, result: res)
    assert_nil child
    assert_equal 0, calls[:n], "submitted an empty retry batch"
  ensure
    server&.close
  end

  def test_a_different_failure_set_is_a_different_retry
    # The idempotency key is WHAT is retried, not WHEN. A later split with a
    # different failure set is genuinely a different retry and does submit.
    server = FakeServer.new
    _bw, job = make_job(server)

    res_a = job.split([ok("r-1"), err("r-2")], ["r-1", "r-2"])
    res_b = job.split([err("r-3"), err("r-4")], ["r-3", "r-4"])

    calls = { n: 0 }
    resubmit = lambda do |_failed_ids|
      calls[:n] += 1
      DummyHandle.new
    end

    job.retry_failed(resubmit, result: res_a)
    job.retry_failed(resubmit, result: res_b)
    assert_equal 2, calls[:n], "a different failure set was wrongly deduped"
  ensure
    server&.close
  end

  # ------------------------------------------------- handle-status fallback (coarse)

  def test_split_from_handle_status_when_no_lines_are_given
    # A provider that reports no per-request lines still gets a split from the
    # whole-batch terminal status: an expired handle is all-expired.
    server = FakeServer.new
    _bw, job = make_job(server, handle: DummyHandle.new(status: "expired"))
    res = job.split   # no results, no custom_ids
    assert_equal 1, res.expired
    assert_equal 0, res.landed
    assert_equal false, res.complete?
  ensure
    server&.close
  end

  def test_split_from_a_completed_handle_is_landed
    server = FakeServer.new
    _bw, job = make_job(server, handle: DummyHandle.new(status: "completed"))
    res = job.split
    assert_equal 1, res.landed
    assert_equal true, res.complete?
  ensure
    server&.close
  end

  # --------------------------------------------------------------- no payload leak

  def test_split_and_retry_never_send_the_payload
    # The no-content promise across the #180 paths: split reads only custom_id
    # and the error/status envelope; retry takes a callable. The caller's result
    # BODIES never leave the machine through batchwatch.
    server = FakeServer.new
    bw, job = make_job(server)
    submitted = ["r-1", "r-2"]
    results = [ok("r-1", value: "SECRET-RESULT-BODY"), err("r-2")]
    res = job.split(results, submitted)

    resubmit = lambda do |_failed_ids|
      _secret = { "prompt" => "SECRET-RETRY-PROMPT" }
      DummyHandle.new
    end

    child = job.retry_failed(resubmit, result: res)
    # Resolve the child so it actually contacts batchwatch (reports the outcome
    # of the retried batch) - that is the path a leak would ride out on.
    child.result
    assert bw.flush(timeout: 5.0)

    received = server.everything_we_received
    refute_includes received, "SECRET-RESULT-BODY"
    refute_includes received, "SECRET-RETRY-PROMPT"
    # Positive control: resolving the child DID report a job outcome for the
    # model, so batchwatch was genuinely called - the test is not vacuous.
    assert_includes received, "gpt-5.6-sol"
  ensure
    server&.close
  end
end
