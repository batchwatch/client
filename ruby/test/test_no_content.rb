# frozen_string_literal: true

# Klienten sender tider og tokental. Aldrig prompt, aldrig svar.
#
# Og: output_tokens defaulter til null, ALDRIG 0. Nul er en maaling, fravaer er
# ikke, og serveren prissaetter dem forskelligt med vilje - output koster
# fem-seks gange saa meget som input, saa et default paa nul giver en
# systematisk for lav besparelse uden at nogen kan se det.
require_relative "test_helper"

class TestNoContent < Minitest::Test
  include ReneOmgivelser

  HEMMELIG_PROMPT = "SECRET-PROMPT-kundens-journal-cpr-0101781234"
  HEMMELIGT_SVAR = "SECRET-COMPLETION-diagnosen-er-fortrolig"

  def test_ingen_prompt_eller_svar_forlader_maskinen
    server = FalskServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    prompt = HEMMELIG_PROMPT # brugerens data, i hans egen kode
    svar = HEMMELIGT_SVAR
    bw.track("gpt-5.6-sol", input_tokens: 9720) do |t|
      t.done(output_tokens: svar.split.length)
    end
    assert bw.flush(timeout: 5.0)

    alt = server.alt_vi_modtog
    refute_includes alt, HEMMELIG_PROMPT
    refute_includes alt, HEMMELIGT_SVAR
    refute_includes alt, prompt

    # Positiv kontrol: optageren VIRKER. Uden den her ville testen ovenfor
    # ogsaa bestaa hvis klienten slet ikke havde sendt noget.
    assert_includes alt, "gpt-5.6-sol"
    assert_includes alt, "9720"
  ensure
    server&.luk
  end

  def test_kroppen_indeholder_kun_tilladte_felter
    server = FalskServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    bw.track("gpt-5.6-sol", input_tokens: 9720,
             endpoint: "/v1/chat/completions") do |t|
      t.done(output_tokens: 4519)
    end
    assert bw.flush(timeout: 5.0)

    kald = server.kald_til("/v1/calls")
    refute_empty kald, "klienten sendte ingenting - testen beviser intet"
    kald.each do |k|
      (k[:body] || {}).each_key do |navn|
        assert_includes Batchwatch::TILLADTE_FELTER, navn, "ukendt felt sendt: #{navn}"
      end
    end
  ensure
    server&.luk
  end

  def test_rens_smider_alt_udenfor_listen_vaek
    # Enhedstesten paa selve spaerren. rens er det sted man peger paa naar nogen
    # spoerger hvordan vi ved at en prompt ikke kan slippe ud.
    ud = Batchwatch.rens("model" => "m", "prompt" => HEMMELIG_PROMPT,
                         "messages" => [{ "content" => HEMMELIGT_SVAR }],
                         "input_tokens" => 5)
    assert_equal({ "model" => "m", "input_tokens" => 5 }, ud)
  end

  def test_rens_haandterer_ogsaa_symbol_noegler
    # Klientens interne kroppe bruger string-noegler, men rens skal vaere robust
    # hvis en symbol-noegle sniger sig ind - den maa aldrig lade en prompt slippe
    # ud paa en teknikalitet.
    ud = Batchwatch.rens(model: "m", prompt: HEMMELIG_PROMPT, input_tokens: 5)
    assert_equal({ "model" => "m", "input_tokens" => 5 }, ud)
  end

  def test_output_tokens_er_null_og_ikke_nul_naar_de_er_ukendte
    server = FalskServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    bw.track("gpt-5.6-sol", input_tokens: 9720) do |t|
      t.done # vi kender dem ikke
    end
    assert bw.flush(timeout: 5.0)

    patch = server.kald_til("/v1/calls/c_", "PATCH")
    refute_empty patch, "ingen PATCH - saa er der ikke noget at bevise"
    krop = patch.last[:body]
    assert_includes krop.keys, "output_tokens"
    assert_nil krop["output_tokens"], "output_tokens blev til #{krop['output_tokens'].inspect}"
  ensure
    server&.luk
  end

  def test_output_tokens_nul_bliver_sendt_som_nul
    # Nul er et gyldigt maalt tal. Vi maa ikke lave det om til fravaer.
    server = FalskServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    bw.track("gpt-5.6-sol", input_tokens: 9720) do |t|
      t.done(output_tokens: 0)
    end
    assert bw.flush(timeout: 5.0)
    krop = server.kald_til("/v1/calls/c_", "PATCH").last[:body]
    assert_equal 0, krop["output_tokens"]
  ensure
    server&.luk
  end

  def test_advice_udelader_output_tokens_naar_de_ikke_er_oplyst
    server = FalskServer.new
    server.svar["/v1/should-i-batch"] = { "verdict" => "run_batch" }
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    assert_equal true, bw.should_batch("gpt-5.6-sol", max_wait: "15m")
    sti = server.kald_til("/v1/should-i-batch").last[:path]
    refute_includes sti, "output_tokens"
    assert_includes sti, "max_wait=15m"
    # Positiv kontrol paa selve query-bygningen.
    bw.advice("gpt-5.6-sol", output_tokens: 4519)
    assert_includes server.kald_til("/v1/should-i-batch").last[:path], "output_tokens=4519"
  ensure
    server&.luk
  end

  def test_spoolet_maaling_har_ogsaa_null
    # Spoolen skriver den fulde maaling. Nullet skal ogsaa overleve disken.
    Dir.mktmpdir("bw-test") do |dir|
      sti = File.join(dir, "spool.jsonl")
      bw = Batchwatch::Client.new(base_url: lukket_port, token: "tk_test",
                                  timeout: 0.5, spool: sti)
      bw.track("gpt-5.6-sol", input_tokens: 9720) { |t| t.done }
      assert bw.flush(timeout: 5.0)
      poster = File.readlines(sti).reject { |l| l.strip.empty? }.map { |l| JSON.parse(l) }
      assert_equal 1, poster.length
      assert_nil poster[0]["output_tokens"]
      refute_includes File.read(sti), HEMMELIG_PROMPT
    end
  end
end
