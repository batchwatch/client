# frozen_string_literal: true

# Spoolen: maalinger gaar ikke tabt fordi netvaerket var nede.
#
# Det er praecis naar det halter at maalingen er interessant, saa det er ogsaa
# praecis der en klient uden spool taber det man ville have vidst.
require_relative "test_helper"

class TestSpool < Minitest::Test
  include ReneOmgivelser

  def linjer(sti)
    return [] unless File.exist?(sti)

    File.readlines(sti).reject { |l| l.strip.empty? }.map { |l| JSON.parse(l) }
  end

  def test_maalingen_lander_paa_disken_naar_serveren_er_nede
    Dir.mktmpdir("bw-test") do |dir|
      sti = File.join(dir, "spool.jsonl")
      bw = Batchwatch::Client.new(base_url: lukket_port, token: "tk_test",
                                  timeout: 0.5, spool: sti)
      bw.track("gpt-5.6-sol", input_tokens: 9720) { |t| t.done(output_tokens: 4519) }
      assert bw.flush(timeout: 5.0)

      poster = linjer(sti)
      assert_equal 1, poster.length
      p = poster[0]
      # Hele maalingen skal vaere der - ellers kan /v1/calls/complete ikke tage
      # imod den senere.
      assert_equal "gpt-5.6-sol", p["model"]
      assert_equal "openai", p["provider"]
      assert_equal "batch", p["mode"]
      assert_equal 9720, p["input_tokens"]
      assert_equal 4519, p["output_tokens"]
      assert_equal "completed", p["status"]
      assert p["started_at"].end_with?("Z")
      assert p["ended_at"].end_with?("Z")
    end
  end

  def test_det_spoolede_bliver_sendt_senere
    Dir.mktmpdir("bw-test") do |dir|
      sti = File.join(dir, "spool.jsonl")

      nede = Batchwatch::Client.new(base_url: lukket_port, token: "tk_test",
                                    timeout: 0.5, spool: sti)
      3.times do
        nede.track("gpt-5.6-sol", input_tokens: 100) { |t| t.done(output_tokens: 40) }
      end
      assert nede.flush(timeout: 5.0)
      assert_equal 3, linjer(sti).length

      server = FalskServer.new
      begin
        oppe = Batchwatch::Client.new(base_url: server.url, token: "tk_test",
                                      timeout: 2.0, spool: sti)
        assert_equal 3, oppe.flush_spool

        kald = server.kald_til("/v1/calls/complete", "POST")
        assert_equal 1, kald.length
        assert_kind_of Array, kald[0][:body]
        assert_equal 3, kald[0][:body].length
        assert_equal "Bearer tk_test", kald[0][:headers]["authorization"]
        # Filen - og pending-filen - skal vaere vaek bagefter.
        refute File.exist?(sti)
        refute File.exist?("#{sti}.pending")
      ensure
        server.luk
      end
    end
  end

  def test_fejlet_afsendelse_taber_ikke_noget
    # Kan vi stadig ikke naa frem, skal posterne blive liggende.
    Dir.mktmpdir("bw-test") do |dir|
      sti = File.join(dir, "spool.jsonl")
      s = Batchwatch::Spool.new(sti)
      s.append("model" => "m", "input_tokens" => 1)
      s.append("model" => "m", "input_tokens" => 2)

      bw = Batchwatch::Client.new(base_url: lukket_port, token: "tk_test",
                                  timeout: 0.5, spool: sti)
      assert_equal 0, bw.flush_spool
      assert_equal 2, linjer("#{sti}.pending").length

      # ... og naeste forsoeg tager dem med igen.
      assert_equal 2, Batchwatch::Spool.new(sti).size
    end
  end

  def test_uden_token_spooles_der_ikke
    # /v1/calls/complete kraever en noegle. En fil vi aldrig kan sende er ikke
    # datasikring, det er en disklaek - saa lader vi den vaere.
    Dir.mktmpdir("bw-test") do |dir|
      sti = File.join(dir, "spool.jsonl")
      bw = Batchwatch::Client.new(base_url: lukket_port, timeout: 0.5, spool: sti)
      assert_nil bw.spool
      bw.track("gpt-5.6-sol", input_tokens: 10) { |t| t.done(output_tokens: 5) }
      assert bw.flush(timeout: 5.0)
      refute File.exist?(sti)
    end
  end

  def test_spool_kan_slaas_fra
    bw = Batchwatch::Client.new(base_url: lukket_port, token: "tk_test",
                                timeout: 0.5, spool: nil)
    assert_nil bw.spool
    assert_equal 0, bw.flush_spool
  end

  def test_spool_har_et_loft
    # En uges nedbrud maa ikke fylde brugerens disk.
    Dir.mktmpdir("bw-test") do |dir|
      sti = File.join(dir, "spool.jsonl")
      s = Batchwatch::Spool.new(sti, max_bytes: 100)
      assert_equal true, s.append("model" => "m" * 150)
      assert_equal false, s.append("model" => "endnu en")
      assert_equal 1, linjer(sti).length
    end
  end

  def test_halv_linje_efter_nedbrud_koster_ikke_resten
    Dir.mktmpdir("bw-test") do |dir|
      sti = File.join(dir, "spool.jsonl")
      s = Batchwatch::Spool.new(sti)
      s.append("model" => "a")
      File.open(sti, "a") { |f| f.write('{"model": "b", "inp') } # nedbrud midt i en skrivning
      s.append("model" => "c")
      poster = s.take
      assert_equal %w[a c], poster.map { |p| p["model"] }
    end
  end

  def test_toemmes_af_sig_selv_naar_netvaerket_kommer_tilbage
    # Den bruger der aldrig kalder flush_spool skal ogsaa faa sine data afsted.
    # Vi proever naar vi lige har haft et vellykket kald - saa VED vi at
    # netvaerket er oppe.
    Dir.mktmpdir("bw-test") do |dir|
      sti = File.join(dir, "spool.jsonl")
      s = Batchwatch::Spool.new(sti)
      s.append("provider" => "openai", "model" => "gpt-5.6-sol", "mode" => "batch",
               "input_tokens" => 100, "output_tokens" => nil, "status" => "completed",
               "started_at" => "2026-08-25T10:00:00Z",
               "ended_at" => "2026-08-25T10:04:00Z")

      server = FalskServer.new
      begin
        bw = Batchwatch::Client.new(base_url: server.url, token: "tk_test",
                                    timeout: 2.0, spool: sti)
        bw.track("gpt-5.6-sol", input_tokens: 10) { |t| t.done(output_tokens: 5) }
        assert bw.flush(timeout: 5.0)

        refute_empty server.kald_til("/v1/calls/complete", "POST"),
                     "spoolen blev ikke toemt af sig selv"
        refute File.exist?(sti)
      ensure
        server.luk
      end
    end
  end

  def test_samtidige_afslutninger_taber_ikke_maalinger
    # Regressionstest paa en fejl der var der.
    #
    # Tre track()-afslutninger paa een gang gav to linjer i spoolen: hver
    # baggrundstraad fandt enden af filen og skrev, og det er ikke atomart. Her
    # koeres 40 samtidige - uden laasen i Spool falder testen.
    Dir.mktmpdir("bw-test") do |dir|
      sti = File.join(dir, "spool.jsonl")
      s = Batchwatch::Spool.new(sti)
      n = 40
      klar = Queue.new
      start = Thread::ConditionVariable.new
      laas = Mutex.new
      go = false

      traade = (0...n).map do |i|
        Thread.new do
          laas.synchronize do
            klar << true
            start.wait(laas) until go
          end
          s.append("model" => "gpt-5.6-sol", "input_tokens" => i)
        end
      end
      n.times { klar.pop } # vent til alle traade staar klar
      laas.synchronize do
        go = true
        start.broadcast
      end
      traade.each(&:join)

      poster = linjer(sti)
      assert_equal n, poster.length
      assert_equal (0...n).to_a, poster.map { |p| p["input_tokens"] }.sort
    end
  end
end
