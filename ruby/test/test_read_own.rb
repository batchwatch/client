# frozen_string_literal: true

# Reading your own contributions and key status from the client.
#
# Both routes are per-key: they carry the caller's Bearer token, and without a
# key there is nothing to read. So - unlike the measurement path, which fails
# open - they raise a clear error rather than return an empty answer a caller
# would misread as "no contributions".
#
# The client returns the server's row untouched; nothing is renamed.
require_relative "test_helper"

class TestReadOwn < Minitest::Test
  include CleanEnv

  MINE_ROW = {
    "label" => "prod-pipeline",
    "count" => 1,
    "next" => nil,
    "calls" => [
      { "id" => "c_684f85eb12f34bf3b365", "mode" => "batch",
        "provider" => "anthropic", "model" => "claude-haiku-4-5",
        "status" => "completed", "duration_s" => 2460, "excluded" => false }
    ],
    "note" => "Everything we hold that came from this key."
  }.freeze

  KEY_ROW = {
    "label" => "prod-pipeline", "tier" => "contributor",
    "contributing" => true, "recent_measurements" => 7, "required" => 5,
    "window_days" => 7, "delayed_by_s" => 300, "live" => false,
    "quota" => { "calls_used" => 0, "calls_limit" => 10_000,
                 "calls_left" => 10_000, "window" => "7 days" }
  }.freeze

  def test_my_calls_hits_the_path_and_returns_the_row_verbatim
    server = FakeServer.new(responses: { "/v1/calls/mine" => MINE_ROW })
    bw = Batchwatch::Client.new(base_url: server.url, token: "tk_test", timeout: 2.0)

    r = bw.my_calls

    # The row comes back untouched - keys are not renamed.
    assert_equal 1, r["count"]
    assert_nil r["next"]
    assert_equal "claude-haiku-4-5", r["calls"][0]["model"]

    calls = server.calls_to("/v1/calls/mine", "GET")
    assert_equal 1, calls.length, "exactly one GET /v1/calls/mine was not sent"
    assert_equal "/v1/calls/mine", calls[0][:path]        # no query when unset
    assert_equal "Bearer tk_test", calls[0][:headers]["authorization"]
  ensure
    server&.close
  end

  def test_my_calls_passes_after_and_limit_as_query
    server = FakeServer.new(responses: { "/v1/calls/mine" => { "count" => 0, "next" => nil, "calls" => [] } })
    bw = Batchwatch::Client.new(base_url: server.url, token: "tk_test", timeout: 2.0)

    bw.my_calls(after: 1_787_666_964, limit: 100)

    path = server.calls_to("/v1/calls/mine", "GET").last[:path]
    assert_includes path, "after=1787666964"
    assert_includes path, "limit=100"
  ensure
    server&.close
  end

  def test_key_status_hits_the_path_and_returns_the_row_verbatim
    server = FakeServer.new(responses: { "/v1/keys/current" => KEY_ROW })
    bw = Batchwatch::Client.new(base_url: server.url, token: "tk_test", timeout: 2.0)

    r = bw.key_status

    assert_equal "contributor", r["tier"]
    assert_equal true, r["contributing"]
    assert_equal 10_000, r["quota"]["calls_left"]

    calls = server.calls_to("/v1/keys/current", "GET")
    assert_equal 1, calls.length
    assert_equal "Bearer tk_test", calls[0][:headers]["authorization"]
  ensure
    server&.close
  end

  def test_without_a_token_both_raise_and_make_no_network_call
    # No silent empty answer: without a key there is nothing to read.
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)  # no token
    assert_nil bw.token

    assert_raises(Batchwatch::AuthError) { bw.my_calls }
    assert_raises(Batchwatch::AuthError) { bw.key_status }

    # The error fell before any network call.
    assert_empty server.calls
  ensure
    server&.close
  end
end
