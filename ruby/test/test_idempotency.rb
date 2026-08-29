# frozen_string_literal: true

# The idempotency key on submission (#30).
#
# WHAT IS TESTED: the dataset does not count the same job twice because a
# client dies and replays its spool.
#
# The server dedupes on an Idempotency-Key. The guard works ONLY if the replay
# carries the SAME key as the first attempt. A fresh key per submission would
# give two different keys -> no dedup -> the bug is not fixed. So: (a) the key
# is SET on the write, and (b) it is the SAME when the record is sent again
# from the spool.
require_relative "test_helper"

class TestIdempotency < Minitest::Test
  include CleanEnv

  def lines(path)
    return [] unless File.exist?(path)

    File.readlines(path).reject { |l| l.strip.empty? }.map { |l| JSON.parse(l) }
  end

  def key_of(call)
    call && call[:headers]["idempotency-key"]
  end

  def test_the_start_call_carries_an_idempotency_key
    srv = FakeServer.new
    begin
      bw = Batchwatch::Client.new(base_url: srv.url, timeout: 2.0)
      bw.track("gpt-5.6-sol", input_tokens: 9720) { |t| t.done(output_tokens: 4519) }
      assert bw.flush(timeout: 5.0)

      start = srv.calls_to("/v1/calls", "POST")
      refute_empty start, "no POST /v1/calls"
      key = key_of(start.last)
      refute_nil key, "the start call sent no idempotency-key"
      assert key.start_with?("bw-start-"), "unexpected start key: #{key}"
    ensure
      srv.close
    end
  end

  def test_complete_fallback_carries_a_key
    # No "id" in the /v1/calls response -> the client falls back to complete.
    srv = FakeServer.new(responses: { "/v1/calls" => {} })
    begin
      bw = Batchwatch::Client.new(base_url: srv.url, timeout: 2.0)
      bw.track("gpt-5.6-sol", input_tokens: 9720) { |t| t.done(output_tokens: 4519) }
      assert bw.flush(timeout: 5.0)

      comp = srv.calls_to("/v1/calls/complete", "POST")
      refute_empty comp, "no complete fallback"
      key = key_of(comp.last)
      refute_nil key, "complete sent no idempotency-key"
      assert key.start_with?("bw-complete-"), "unexpected complete key: #{key}"
    ensure
      srv.close
    end
  end

  def test_replay_from_spool_carries_the_same_key
    # The core of #30. A record that sits in the spool and is sent twice must
    # carry the SAME key both times, otherwise the server does not dedupe.
    Dir.mktmpdir("bw-test") do |dir|
      path = File.join(dir, "spool.jsonl")
      down = Batchwatch::Client.new(base_url: closed_port, token: "tk_test",
                                    timeout: 0.5, spool: path)
      down.track("gpt-5.6-sol", input_tokens: 100) { |t| t.done(output_tokens: 40) }
      assert down.flush(timeout: 5.0)
      records = lines(path)
      assert_equal 1, records.length, "the measurement did not reach the spool"

      expected = Batchwatch.idem_complete(records)
      refute_nil expected
      assert expected.start_with?("bw-complete-")

      srv = FakeServer.new
      begin
        up = Batchwatch::Client.new(base_url: srv.url, token: "tk_test",
                                    timeout: 2.0, spool: path)
        assert_equal 1, up.flush_spool
        key1 = key_of(srv.calls_to("/v1/calls/complete", "POST").last)
        assert_equal expected, key1, "the first replay used a different key than derived"

        # ANOTHER client replays the SAME record (the first response was lost,
        # so the record is still there). The key must be identical.
        path2 = File.join(dir, "spool2.jsonl")
        File.write(path2, "#{JSON.generate(records[0])}\n")
        again = Batchwatch::Client.new(base_url: srv.url, token: "tk_test",
                                       timeout: 2.0, spool: path2)
        assert_equal 1, again.flush_spool
        key2 = key_of(srv.calls_to("/v1/calls/complete", "POST").last)
        assert_equal key1, key2, "#30 not fixed: the replay used a different key"
      ensure
        srv.close
      end
    end
  end

  def test_the_key_is_deterministic_and_server_safe
    record = {
      "provider" => "openai", "model" => "gpt-5.6-sol", "mode" => "batch",
      "started_at" => "2026-08-25T10:00:00Z", "ended_at" => "2026-08-25T10:04:00Z",
      "status" => "completed"
    }
    assert_equal Batchwatch.idem_start(record), Batchwatch.idem_start(record.dup)
    assert_equal Batchwatch.idem_complete([record]), Batchwatch.idem_complete([record.dup])
    [Batchwatch.idem_start(record), Batchwatch.idem_complete([record])].each do |k|
      assert k.length.positive? && k.length <= 255, "key length out of bounds"
      assert_nil k[/[\x00-\x1f\x7f]/], "the key has a control character"
    end
  end

  def test_distinct_same_second_measurements_get_different_start_keys
    # Regression for the live 409 body_differs collision: started_at is
    # second-resolution, so two DISTINCT same-second measurements of the same
    # provider+model must NOT share a start key, or the server refuses the
    # second write and it is lost. Same key + different body is exactly what the
    # server rejects.
    rec = lambda do |input_tokens|
      { "provider" => "openai", "model" => "gpt-5.6-sol", "mode" => "batch",
        "started_at" => "2026-08-25T10:00:00Z", "input_tokens" => input_tokens }
    end

    key_a = Batchwatch.idem_start(rec.call(100))
    key_b = Batchwatch.idem_start(rec.call(999))
    assert key_a.start_with?("bw-start-") && key_b.start_with?("bw-start-"),
           "keys lost the readable prefix: #{key_a} / #{key_b}"
    refute_equal key_a, key_b,
                 "two distinct same-second measurements shared a start key " \
                 "(#{key_a}) - the server would 409 the second and drop it"

    # An identical body still hashes to the same key (retry / replay dedup).
    assert_equal key_a, Batchwatch.idem_start(rec.call(100)),
                 "an identical body produced a different key - dedup would break"
  end
end
