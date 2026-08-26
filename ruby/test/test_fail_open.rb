# frozen_string_literal: true

# Det vigtigste krav: et batchwatch-udfald maa aldrig stoppe brugerens job.
#
# Testene her koerer mod en port ingen lytter paa, og mod en socket der lytter
# men aldrig svarer. Ingen af delene maa kunne maerkes af kalderen - hverken
# som en undtagelse eller som en ventetid der betyder noget.
require_relative "test_helper"

class TestFailOpen < Minitest::Test
  include ReneOmgivelser

  def test_track_kaster_ikke_naar_serveren_er_vaek
    bw = Batchwatch::Client.new(base_url: lukket_port, timeout: 0.5)
    resultat = nil
    bw.track("gpt-5.6-sol", input_tokens: 10) do |t|
      resultat = 2 + 2
      t.done(output_tokens: 5)
    end
    assert_equal 4, resultat
    assert bw.flush(timeout: 5.0)
  end

  def test_track_er_hurtig_naar_serveren_haenger
    # Blokerer klienten paa netvaerket, betaler brugeren for vores nedbrud.
    sorthul = SortHul.new
    bw = Batchwatch::Client.new(base_url: sorthul.url, timeout: 0.5)
    t0 = Time.now
    bw.track("gpt-5.6-sol", input_tokens: 10) { |t| t.done(output_tokens: 5) }
    brugt = Time.now - t0
    # Selve blokken maa stort set ikke koste noget: alt netvaerk ligger i
    # baggrundstraade. Loftet er rundhaandet for at taale en travl maskine.
    assert brugt < 1.0, "track() blokerede #{format('%.2f', brugt)} s"
  ensure
    sorthul&.luk
  end

  def test_brugerens_egen_undtagelse_slipper_igennem
    # Vi sluger vores egne fejl - aldrig kalderens.
    bw = Batchwatch::Client.new(base_url: lukket_port, timeout: 0.5)
    assert_raises(ZeroDivisionError) do
      bw.track("gpt-5.6-sol", input_tokens: 10) do |_t|
        1 / 0
      end
    end
    bw.flush(timeout: 5.0)
  end

  def test_should_batch_giver_kalderens_default_tilbage
    bw = Batchwatch::Client.new(base_url: lukket_port, timeout: 0.5)
    assert_equal false, bw.should_batch("gpt-5.6-sol", max_wait: "15m")
    assert_equal true, bw.should_batch("gpt-5.6-sol", max_wait: "15m", default: true)
  end

  def test_should_batch_holder_timeouten_naar_serveren_haenger
    # Denne ER synkron - kalderen venter paa svaret - saa timeouten er det
    # eneste der beskytter ham.
    sorthul = SortHul.new
    bw = Batchwatch::Client.new(base_url: sorthul.url, timeout: 0.5)
    t0 = Time.now
    assert_equal false, bw.should_batch("gpt-5.6-sol", max_wait: "15m")
    brugt = Time.now - t0
    assert brugt < 3.0, "should_batch ventede #{format('%.2f', brugt)} s paa en doed server"
  ensure
    sorthul&.luk
  end

  def test_advice_og_wait_now_returnerer_nil
    bw = Batchwatch::Client.new(base_url: lukket_port, timeout: 0.5)
    assert_nil bw.advice("gpt-5.6-sol")
    assert_nil bw.wait_now("gpt-5.6-sol")
  end

  def test_serverfejl_er_ogsaa_fejl_der_sluges
    # 500 fra en server der ER der. En anden gren end "ingen forbindelse".
    server = FalskServer.new
    server.svar["/v1"] = { "error" => "boom" }
    server.status["/v1"] = 500
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 1.0)
    assert_equal false, bw.should_batch("gpt-5.6-sol")
    bw.track("gpt-5.6-sol", input_tokens: 10) { |t| t.done(output_tokens: 5) }
    assert bw.flush(timeout: 5.0)
  ensure
    server&.luk
  end

  def test_enabled_false_sender_intet
    server = FalskServer.new
    bw = Batchwatch::Client.new(base_url: server.url, enabled: false)
    bw.track("gpt-5.6-sol", input_tokens: 10) { |t| t.done(output_tokens: 5) }
    bw.flush(timeout: 2.0)
    assert_empty server.kald
  ensure
    server&.luk
  end

  def test_positiv_kontrol_serveren_bliver_ellers_kaldt
    # Uden den her beviser testene ovenfor ingenting: en klient der aldrig
    # sender noget ville ogsaa bestaa dem alle sammen.
    server = FalskServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    bw.track("gpt-5.6-sol", input_tokens: 10) { |t| t.done(output_tokens: 5) }
    assert bw.flush(timeout: 5.0)
    refute_empty server.kald_til("/v1/calls", "POST"), "ingen POST /v1/calls"
  ensure
    server&.luk
  end
end
