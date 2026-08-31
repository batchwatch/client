# frozen_string_literal: true

# Subscribing to outcome alerts from the client.
#
# The server route is per-key: all three calls carry the caller's Bearer token,
# and without a key there is no one to bind the subscription to. That is why
# THESE methods do NOT fail open like the measurement path - they raise a clear
# error, so a user who thinks he subscribed is not left silently without one.
require_relative "test_helper"

class TestSubscriptions < Minitest::Test
  include CleanEnv

  # The server's response shapes, taken from the documented contract on
  # /v1/subscriptions: POST returns the created row (with a plaintext secret ONLY
  # when the server made it up itself), GET wraps the list in
  # {"subscriptions": [...]}, DELETE answers {id, revoked}.
  GENERATED_SECRET = "whsec_the_server_made_this_one_up_once"

  def test_subscribe_posts_the_path_and_body_and_returns_the_row
    server = FakeServer.new(responses: { "/v1/subscriptions" => {
      "id" => 5, "channel" => "webhook", "target" => "https://example.com/hook",
      "providers" => ["openai"], "models" => nil, "min_severity" => "severe",
      "created_at" => 111, "has_secret" => true,
      "secret" => GENERATED_SECRET,
      "secret_note" => "stored encrypted; shown only here and never again"
    } })
    bw = Batchwatch::Client.new(base_url: server.url, token: "tk_test", timeout: 2.0)
    r = bw.subscribe("webhook", "https://example.com/hook",
                     providers: "openai", min_severity: "severe")

    # We got the row back - including the one-time secret the server generated.
    assert_equal 5, r["id"]
    assert_equal GENERATED_SECRET, r["secret"]

    calls = server.calls_to("/v1/subscriptions", "POST")
    assert_equal 1, calls.length, "exactly one subscription was not POSTed"
    k = calls[0]
    assert_equal "/v1/subscriptions", k[:path]
    assert_equal "Bearer tk_test", k[:headers]["authorization"]
    # The body is built ONLY from the fields that are not nil.
    assert_equal({ "channel" => "webhook", "target" => "https://example.com/hook",
                   "providers" => "openai", "min_severity" => "severe" }, k[:body])
    refute_includes k[:body].keys, "secret"
    refute_includes k[:body].keys, "models"
  ensure
    server&.close
  end

  def test_subscribe_slack_without_secret
    server = FakeServer.new(responses: { "/v1/subscriptions" => {
      "id" => 6, "channel" => "slack", "target" => "https://hooks.slack.com/x",
      "providers" => nil, "models" => nil, "min_severity" => nil,
      "created_at" => 222, "has_secret" => false
    } })
    bw = Batchwatch::Client.new(base_url: server.url, token: "tk_test", timeout: 2.0)
    r = bw.subscribe("slack", "https://hooks.slack.com/x")

    assert_equal "slack", r["channel"]
    assert_equal false, r["has_secret"]
    # Slack never gets a secret - and we do not send the field either.
    k = server.calls_to("/v1/subscriptions", "POST").last
    assert_equal({ "channel" => "slack", "target" => "https://hooks.slack.com/x" }, k[:body])
    refute_includes r.keys, "secret"
  ensure
    server&.close
  end

  def test_subscriptions_gets_the_list
    server = FakeServer.new(responses: { "/v1/subscriptions" => { "subscriptions" => [
      { "id" => 1, "channel" => "webhook", "target" => "https://a.example/h",
        "providers" => nil, "models" => nil, "min_severity" => nil,
        "created_at" => 1, "last_ok_at" => nil, "fail_streak" => 0, "has_secret" => true },
      { "id" => 2, "channel" => "slack", "target" => "https://hooks.slack.com/y",
        "providers" => ["openai"], "models" => nil, "min_severity" => "degraded",
        "created_at" => 2, "last_ok_at" => 9, "fail_streak" => 0, "has_secret" => false }
    ] } })
    bw = Batchwatch::Client.new(base_url: server.url, token: "tk_test", timeout: 2.0)
    subs = bw.subscriptions

    # The method unwraps {"subscriptions": [...]} and returns the array itself.
    assert_kind_of Array, subs
    assert_equal [1, 2], subs.map { |s| s["id"] }

    calls = server.calls_to("/v1/subscriptions", "GET")
    assert_equal 1, calls.length
    assert_equal "Bearer tk_test", calls[0][:headers]["authorization"]
  ensure
    server&.close
  end

  def test_subscriptions_empty_list_when_none_exist
    server = FakeServer.new(responses: { "/v1/subscriptions" => { "subscriptions" => [] } })
    bw = Batchwatch::Client.new(base_url: server.url, token: "tk_test", timeout: 2.0)
    assert_equal [], bw.subscriptions
  ensure
    server&.close
  end

  def test_unsubscribe_deletes_by_id
    server = FakeServer.new(responses: { "/v1/subscriptions/7" => { "id" => 7, "revoked" => true } })
    bw = Batchwatch::Client.new(base_url: server.url, token: "tk_test", timeout: 2.0)
    r = bw.unsubscribe(7)

    assert_equal({ "id" => 7, "revoked" => true }, r)
    calls = server.calls_to("/v1/subscriptions/7", "DELETE")
    assert_equal 1, calls.length, "exactly one DELETE was not sent"
    assert_equal "/v1/subscriptions/7", calls[0][:path]
    assert_equal "Bearer tk_test", calls[0][:headers]["authorization"]
  ensure
    server&.close
  end

  def test_without_a_token_it_raises_a_clear_error_and_does_not_call
    # No silent no-op: without a key the subscription is a lie, so we say it.
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)  # no token
    assert_nil bw.token

    assert_raises(Batchwatch::AuthError) { bw.subscribe("webhook", "https://example.com/hook") }
    assert_raises(Batchwatch::AuthError) { bw.subscriptions }
    assert_raises(Batchwatch::AuthError) { bw.unsubscribe(7) }

    # And we never reached the network - the error fell before the call.
    assert_empty server.calls
  ensure
    server&.close
  end
end
