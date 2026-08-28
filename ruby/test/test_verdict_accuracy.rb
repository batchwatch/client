# frozen_string_literal: true

# Udfaldsmaaling (#101): raadet vi gav haeftes paa den senere afslutning.
#
# Saa serveren senere kan vise "vores p90 holdt X% af tiden", skal klienten
# huske hvad den anbefalede - og haefte det paa afslutningen af det SAMME job.
# Korrelationen er en dokumenteret tilnaermelse: seneste-raad-pr-model.
#
# Ingen ny PII: kun modellen, tiderne vi allerede sender, og de tal vi selv
# fik tilbage fra serveren. Har vi intet raad, haefter vi ingenting - og slet
# ikke et opfundet nul.
require_relative "test_helper"

class TestVerdictAccuracy < Minitest::Test
  include ReneOmgivelser

  # should-i-batch-svar med rigtige percentiler at citere.
  RAADSVAR = { "verdict" => "run_batch", "p50_s" => 1234.0, "p90_s" => 5678.0, "p95_s" => 9000.0 }.freeze

  def sidste_afslutning(server)
    kald = server.kald_til("/v1/calls/c_", "PATCH")
    refute_empty kald, "ingen afslutning fanget - testen beviser intet"
    kald.last[:body]
  end

  def test_afslutning_baerer_raadet_efter_should_batch
    server = FalskServer.new(svar: { "/v1/should-i-batch" => RAADSVAR })
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)

    assert_equal true, bw.should_batch("gpt-5.6-sol", max_wait: "15m")

    bw.track("gpt-5.6-sol", input_tokens: 9720) { |t| t.done(output_tokens: 4519) }
    assert bw.flush(timeout: 5.0)

    krop = sidste_afslutning(server)
    assert_equal true, krop["acted_verdict"]
    assert_equal 900.0, krop["deadline_s"]          # 15m -> 900 s
    assert_equal 5678.0, krop["quoted_p90_s"]
    assert_equal 1234.0, krop["quoted_p50_s"]       # valgfri, men sendt
  ensure
    server&.luk
  end

  def test_afslutning_uden_forudgaaende_raad_baerer_ingenting
    server = FalskServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)

    # Intet should_batch for denne model foerst.
    bw.track("gpt-5.6-sol", input_tokens: 9720) { |t| t.done(output_tokens: 4519) }
    assert bw.flush(timeout: 5.0)

    krop = sidste_afslutning(server)
    %w[acted_verdict deadline_s quoted_p50_s quoted_p90_s].each do |felt|
      refute krop.key?(felt), "haeftede #{felt} uden noget raad"
    end
  ensure
    server&.luk
  end

  def test_raadet_er_pr_model
    server = FalskServer.new(svar: { "/v1/should-i-batch" => RAADSVAR })
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)

    bw.should_batch("gpt-5.6-sol", max_wait: "15m")

    # Afslut en HELT anden model - den har intet raad.
    bw.track("claude-4-haiku", input_tokens: 100) { |t| t.done(output_tokens: 50) }
    assert bw.flush(timeout: 5.0)

    krop = sidste_afslutning(server)
    refute krop.key?("acted_verdict"), "raadet laekkede paa tvaers af modeller"
  ensure
    server&.luk
  end

  def test_run_sync_giver_acted_verdict_false
    server = FalskServer.new(svar: { "/v1/should-i-batch" => { "verdict" => "run_sync", "p50_s" => 12.0, "p90_s" => 34.0 } })
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)

    assert_equal false, bw.should_batch("gpt-5.6-sol", max_wait: "5m")

    bw.track("gpt-5.6-sol", input_tokens: 10) { |t| t.done(output_tokens: 5) }
    assert bw.flush(timeout: 5.0)

    krop = sidste_afslutning(server)
    assert_equal false, krop["acted_verdict"]
    assert_equal 300.0, krop["deadline_s"]
    assert_equal 34.0, krop["quoted_p90_s"]
  ensure
    server&.luk
  end

  def test_manglende_percentil_udelades_opfindes_ikke
    server = FalskServer.new(svar: { "/v1/should-i-batch" => { "verdict" => "run_batch", "p50_s" => 7.0 } })
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)

    bw.should_batch("gpt-5.6-sol", max_wait: "15m")
    bw.track("gpt-5.6-sol", input_tokens: 9720) { |t| t.done(output_tokens: 4519) }
    assert bw.flush(timeout: 5.0)

    krop = sidste_afslutning(server)
    assert_equal true, krop["acted_verdict"]
    assert_equal 7.0, krop["quoted_p50_s"]
    refute krop.key?("quoted_p90_s"), "opfandt en manglende p90"
  ensure
    server&.luk
  end

  def test_sekunder_tyder_enhederne_ellers_nil
    assert_equal 900.0, Batchwatch.sekunder("15m")
    assert_equal 3600.0, Batchwatch.sekunder("1h")
    assert_equal 30.0, Batchwatch.sekunder("30s")
    assert_equal 172_800.0, Batchwatch.sekunder("2d")
    assert_equal 45.0, Batchwatch.sekunder("45")    # blankt tal = sekunder
    assert_nil Batchwatch.sekunder(nil)
    assert_nil Batchwatch.sekunder("")
    assert_nil Batchwatch.sekunder("vroevl")        # uforstaaeligt -> nil, ikke gaet
  end

  def test_raadfelterne_er_paa_tilladelseslisten
    %w[acted_verdict deadline_s quoted_p50_s quoted_p90_s].each do |felt|
      assert_includes Batchwatch::TILLADTE_FELTER, felt
    end
  end
end
