# frozen_string_literal: true

# The client sends times and token counts. Never a prompt, never a completion.
#
# And: output_tokens defaults to nil, NEVER 0. Zero is a measurement, absence
# is not, and the server prices them differently on purpose - output costs five
# to six times as much as input, so a default of zero yields a systematically
# too-low saving without anyone seeing it.
require_relative "test_helper"

class TestNoContent < Minitest::Test
  include CleanEnv

  SECRET_PROMPT = "SECRET-PROMPT-customer-record-ssn-0101781234"
  SECRET_COMPLETION = "SECRET-COMPLETION-the-diagnosis-is-confidential"

  def test_no_prompt_or_completion_leaves_the_machine
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    prompt = SECRET_PROMPT # the user's data, in his own code
    answer = SECRET_COMPLETION
    bw.track("gpt-5.6-sol", input_tokens: 9720) do |t|
      t.done(output_tokens: answer.split.length)
    end
    assert bw.flush(timeout: 5.0)

    everything = server.everything_we_received
    refute_includes everything, SECRET_PROMPT
    refute_includes everything, SECRET_COMPLETION
    refute_includes everything, prompt

    # Positive control: the recorder WORKS. Without this one, the test above
    # would also pass if the client had not sent anything at all.
    assert_includes everything, "gpt-5.6-sol"
    assert_includes everything, "9720"
  ensure
    server&.close
  end

  def test_the_body_contains_only_allowed_fields
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    bw.track("gpt-5.6-sol", input_tokens: 9720,
             endpoint: "/v1/chat/completions") do |t|
      t.done(output_tokens: 4519)
    end
    assert bw.flush(timeout: 5.0)

    calls = server.calls_to("/v1/calls")
    refute_empty calls, "the client sent nothing - the test proves nothing"
    calls.each do |k|
      (k[:body] || {}).each_key do |name|
        assert_includes Batchwatch::ALLOWED_FIELDS, name, "unknown field sent: #{name}"
      end
    end
  ensure
    server&.close
  end

  def test_sanitize_drops_everything_off_the_list
    # The unit test on the barrier itself. sanitize is the place you point to
    # when someone asks how we know a prompt cannot get out.
    out = Batchwatch.sanitize("model" => "m", "prompt" => SECRET_PROMPT,
                              "messages" => [{ "content" => SECRET_COMPLETION }],
                              "input_tokens" => 5)
    assert_equal({ "model" => "m", "input_tokens" => 5 }, out)
  end

  def test_sanitize_also_handles_symbol_keys
    # The client's internal bodies use string keys, but sanitize must be robust
    # if a symbol key sneaks in - it must never let a prompt out on a
    # technicality.
    out = Batchwatch.sanitize(model: "m", prompt: SECRET_PROMPT, input_tokens: 5)
    assert_equal({ "model" => "m", "input_tokens" => 5 }, out)
  end

  def test_output_tokens_is_nil_and_not_zero_when_unknown
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    bw.track("gpt-5.6-sol", input_tokens: 9720) do |t|
      t.done # we do not know them
    end
    assert bw.flush(timeout: 5.0)

    patch = server.calls_to("/v1/calls/c_", "PATCH")
    refute_empty patch, "no PATCH - then there is nothing to prove"
    body = patch.last[:body]
    assert_includes body.keys, "output_tokens"
    assert_nil body["output_tokens"], "output_tokens became #{body['output_tokens'].inspect}"
  ensure
    server&.close
  end

  def test_output_tokens_zero_is_sent_as_zero
    # Zero is a valid measured number. We must not turn it into absence.
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    bw.track("gpt-5.6-sol", input_tokens: 9720) do |t|
      t.done(output_tokens: 0)
    end
    assert bw.flush(timeout: 5.0)
    body = server.calls_to("/v1/calls/c_", "PATCH").last[:body]
    assert_equal 0, body["output_tokens"]
  ensure
    server&.close
  end

  def test_advice_omits_output_tokens_when_not_provided
    server = FakeServer.new
    server.responses["/v1/should-i-batch"] = { "verdict" => "run_batch" }
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    assert_equal true, bw.should_batch("gpt-5.6-sol", max_wait: "15m")
    path = server.calls_to("/v1/should-i-batch").last[:path]
    refute_includes path, "output_tokens"
    assert_includes path, "max_wait=15m"
    # Positive control on the query building itself.
    bw.advice("gpt-5.6-sol", output_tokens: 4519)
    assert_includes server.calls_to("/v1/should-i-batch").last[:path], "output_tokens=4519"
  ensure
    server&.close
  end

  def test_spooled_measurement_also_has_nil
    # The spool writes the full measurement. The nil must also survive the disk.
    Dir.mktmpdir("bw-test") do |dir|
      path = File.join(dir, "spool.jsonl")
      bw = Batchwatch::Client.new(base_url: closed_port, token: "tk_test",
                                  timeout: 0.5, spool: path)
      bw.track("gpt-5.6-sol", input_tokens: 9720) { |t| t.done }
      assert bw.flush(timeout: 5.0)
      records = File.readlines(path).reject { |l| l.strip.empty? }.map { |l| JSON.parse(l) }
      assert_equal 1, records.length
      assert_nil records[0]["output_tokens"]
      refute_includes File.read(path), SECRET_PROMPT
    end
  end
end
