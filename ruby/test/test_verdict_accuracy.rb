# frozen_string_literal: true

# Outcome measurement (#101): the advice we gave is attached to the later
# completion.
#
# So the server can later show "our p90 held X% of the time", the client must
# remember what it recommended - and attach it to the completion of the SAME
# job. The correlation is a documented approximation: latest-advice-per-model.
#
# No new PII: only the model, the times we already send, and the numbers we got
# back from the server ourselves. If we have no advice, we attach nothing - and
# certainly not an invented zero.
require_relative "test_helper"

class TestVerdictAccuracy < Minitest::Test
  include CleanEnv

  # A should-i-batch response with real percentiles to quote.
  ADVICE_RESPONSE = { "verdict" => "run_batch", "p50_s" => 1234.0, "p90_s" => 5678.0, "p95_s" => 9000.0 }.freeze

  def last_completion(server)
    calls = server.calls_to("/v1/calls/c_", "PATCH")
    refute_empty calls, "no completion captured - the test proves nothing"
    calls.last[:body]
  end

  def test_completion_carries_the_advice_after_should_batch
    server = FakeServer.new(responses: { "/v1/should-i-batch" => ADVICE_RESPONSE })
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)

    assert_equal true, bw.should_batch("gpt-5.6-sol", max_wait: "15m")

    bw.track("gpt-5.6-sol", input_tokens: 9720) { |t| t.done(output_tokens: 4519) }
    assert bw.flush(timeout: 5.0)

    body = last_completion(server)
    assert_equal true, body["acted_verdict"]
    assert_equal 900.0, body["deadline_s"]          # 15m -> 900 s
    assert_equal 5678.0, body["quoted_p90_s"]
    assert_equal 1234.0, body["quoted_p50_s"]       # optional, but sent
  ensure
    server&.close
  end

  def test_completion_without_prior_advice_carries_nothing
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)

    # No should_batch for this model first.
    bw.track("gpt-5.6-sol", input_tokens: 9720) { |t| t.done(output_tokens: 4519) }
    assert bw.flush(timeout: 5.0)

    body = last_completion(server)
    %w[acted_verdict deadline_s quoted_p50_s quoted_p90_s].each do |field|
      refute body.key?(field), "attached #{field} without any advice"
    end
  ensure
    server&.close
  end

  def test_the_advice_is_per_model
    server = FakeServer.new(responses: { "/v1/should-i-batch" => ADVICE_RESPONSE })
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)

    bw.should_batch("gpt-5.6-sol", max_wait: "15m")

    # Complete a COMPLETELY different model - it has no advice.
    bw.track("claude-4-haiku", input_tokens: 100) { |t| t.done(output_tokens: 50) }
    assert bw.flush(timeout: 5.0)

    body = last_completion(server)
    refute body.key?("acted_verdict"), "the advice leaked across models"
  ensure
    server&.close
  end

  def test_run_sync_gives_acted_verdict_false
    server = FakeServer.new(responses: { "/v1/should-i-batch" => { "verdict" => "run_sync", "p50_s" => 12.0, "p90_s" => 34.0 } })
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)

    assert_equal false, bw.should_batch("gpt-5.6-sol", max_wait: "5m")

    bw.track("gpt-5.6-sol", input_tokens: 10) { |t| t.done(output_tokens: 5) }
    assert bw.flush(timeout: 5.0)

    body = last_completion(server)
    assert_equal false, body["acted_verdict"]
    assert_equal 300.0, body["deadline_s"]
    assert_equal 34.0, body["quoted_p90_s"]
  ensure
    server&.close
  end

  def test_a_missing_percentile_is_omitted_not_invented
    server = FakeServer.new(responses: { "/v1/should-i-batch" => { "verdict" => "run_batch", "p50_s" => 7.0 } })
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)

    bw.should_batch("gpt-5.6-sol", max_wait: "15m")
    bw.track("gpt-5.6-sol", input_tokens: 9720) { |t| t.done(output_tokens: 4519) }
    assert bw.flush(timeout: 5.0)

    body = last_completion(server)
    assert_equal true, body["acted_verdict"]
    assert_equal 7.0, body["quoted_p50_s"]
    refute body.key?("quoted_p90_s"), "invented a missing p90"
  ensure
    server&.close
  end

  def test_seconds_parses_the_units_else_nil
    assert_equal 900.0, Batchwatch.seconds("15m")
    assert_equal 3600.0, Batchwatch.seconds("1h")
    assert_equal 30.0, Batchwatch.seconds("30s")
    assert_equal 172_800.0, Batchwatch.seconds("2d")
    assert_equal 45.0, Batchwatch.seconds("45")    # bare number = seconds
    assert_nil Batchwatch.seconds(nil)
    assert_nil Batchwatch.seconds("")
    assert_nil Batchwatch.seconds("nonsense")      # unintelligible -> nil, not a guess
  end

  def test_the_advice_fields_are_on_the_allowlist
    %w[acted_verdict deadline_s quoted_p50_s quoted_p90_s].each do |field|
      assert_includes Batchwatch::ALLOWED_FIELDS, field
    end
  end
end
