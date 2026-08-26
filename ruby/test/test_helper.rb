# frozen_string_literal: true

# Faelles testudstyr.
#
# Testene koerer mod en RIGTIG HTTP-server paa loopback, ikke mod en stubbet
# Net::HTTP. Vi tester at klienten opfoerer sig ordentligt paa netvaerket -
# saa skal netvaerket ogsaa vaere med.
#
# Alle servere binder til port 0. Portnumre er delt med alt andet paa
# maskinen, og en fast port ville goere testen flaky af grunde der intet har
# med batchwatch at goere.
#
# Vi ruller en lille raa HTTP/1.1-server paa TCPServer i stedet for WEBrick,
# saa suiten ikke afhaenger af noget uden for standardbiblioteket - praecis
# som klienten selv.
require "socket"
require "json"
require "thread"
require "minitest/autorun"

$LOAD_PATH.unshift File.expand_path("../lib", __dir__)
require "batchwatch"

# En batchwatch-server der optager alt hvad den faar.
class FalskServer
  attr_reader :port, :url

  def initialize(svar: {}, status: {})
    @kald = []      # [{method:, path:, headers:, body:}]
    @raa = []       # de raa bytes vi modtog
    @svar = svar    # sti-praefiks -> krop
    @status = status # sti-praefiks -> statuskode
    @laas = Mutex.new

    @srv = TCPServer.new("127.0.0.1", 0)
    @port = @srv.addr[1]
    @url = "http://127.0.0.1:#{@port}"
    @stop = false
    @traad = Thread.new { serve_forever }
  end

  def svar
    @svar
  end

  def status
    @status
  end

  # Alle kald hvis sti starter med praefiks (og matcher metode, hvis givet).
  def kald_til(praefiks, metode = nil)
    @laas.synchronize do
      @kald.select do |k|
        k[:path].start_with?(praefiks) && (metode.nil? || k[:method] == metode)
      end
    end
  end

  def kald
    @laas.synchronize { @kald.dup }
  end

  # Alt: stier, headere og kroppe, som een streng. Til en grov "laek secreten"-scan.
  def alt_vi_modtog
    @laas.synchronize do
      dele = []
      @kald.each_with_index do |k, i|
        dele << k[:path]
        dele << JSON.generate(k[:headers])
        dele << @raa[i]
      end
      dele.join("\n")
    end
  end

  def luk
    @stop = true
    begin
      @srv.close
    rescue StandardError
      nil
    end
    @traad.join(2)
  end

  private

  def serve_forever
    loop do
      break if @stop

      begin
        klient = @srv.accept
      rescue StandardError
        break
      end
      Thread.new(klient) { |c| haandter(c) }
    end
  end

  def haandter(conn)
    linje = conn.gets
    return if linje.nil?

    metode, sti, = linje.split(" ")
    headers = {}
    while (h = conn.gets) && h != "\r\n" && h != "\n"
      navn, _, vaerdi = h.partition(":")
      headers[navn.strip.downcase] = vaerdi.strip
    end
    n = (headers["content-length"] || "0").to_i
    raa = n > 0 ? conn.read(n) : ""
    krop = begin
      raa.empty? ? nil : JSON.parse(raa)
    rescue JSON::ParserError
      nil
    end

    @laas.synchronize do
      @kald << { method: metode, path: sti, headers: headers, body: krop }
      @raa << raa
    end

    sti_ren = sti.split("?").first
    krop_ud, kode = svar_for(sti_ren, metode)
    data = JSON.generate(krop_ud)
    statustekst = kode == 201 ? "Created" : "OK"
    conn.write("HTTP/1.1 #{kode} #{statustekst}\r\n")
    conn.write("content-type: application/json\r\n")
    conn.write("content-length: #{data.bytesize}\r\n")
    conn.write("connection: close\r\n")
    conn.write("\r\n")
    conn.write(data)
  rescue StandardError
    nil
  ensure
    begin
      conn.close
    rescue StandardError
      nil
    end
  end

  def svar_for(sti, metode)
    @svar.each do |praefiks, krop|
      return [krop, @status.fetch(praefiks, 200)] if sti.start_with?(praefiks)
    end
    if sti.start_with?("/v1/calls/complete")
      sidste = @laas.synchronize { @kald.last }
      n = sidste && sidste[:body].is_a?(Array) ? sidste[:body].length : 0
      return [{ "accepted" => n, "rejected" => 0, "ids" => [], "errors" => [] }, 201]
    end
    if sti == "/v1/calls" && metode == "POST"
      return [{ "id" => "c_test0000000000000001", "recorded_at" => 0 }, 201]
    end
    if sti.start_with?("/v1/calls/")
      return [{ "id" => sti.split("/").last, "duration_s" => 1, "status" => "completed" }, 200]
    end

    [{ "verdict" => "run_batch" }, 200]
  end
end

# Lytter, men svarer aldrig. Til at bevise at timeouten holder.
#
# En lukket port giver "connection refused" med det samme og tester dermed
# ikke timeouten - kun fejlhaandteringen. Her accepterer vi aldrig
# forbindelsen, saa klienten sidder og venter indtil den selv giver op.
class SortHul
  attr_reader :port, :url

  def initialize
    @srv = TCPServer.new("127.0.0.1", 0)
    @port = @srv.addr[1]
    @url = "http://127.0.0.1:#{@port}"
    # Vi accepterer aldrig; forbindelser bliver liggende i OS-koeen.
  end

  def luk
    @srv.close
  rescue StandardError
    nil
  end
end

# En port ingen lytter paa. Giver oejeblikkelig connection refused.
def lukket_port
  s = TCPServer.new("127.0.0.1", 0)
  port = s.addr[1]
  s.close
  "http://127.0.0.1:#{port}"
end

# En midlertidig mappe pr. testkoersel, oprydningen sker af sig selv.
require "tmpdir"

module TmpSpool
  def med_tmp
    Dir.mktmpdir("bw-test") { |d| yield d }
  end
end

# Faelles opsaetning: ingen test maa afhaenge af udviklerens egne
# miljoevariabler, og alle skruer ID_VENT_S ned saa vi ikke venter tre
# sekunder pr. afsluttet maaling.
module ReneOmgivelser
  ORIGINAL_ID_VENT = Batchwatch::ID_VENT_S

  def setup
    super
    @gemte_env = {}
    %w[BATCHWATCH_TOKEN BATCHWATCH_URL BATCHWATCH_TIMEOUT BATCHWATCH_SPOOL].each do |navn|
      @gemte_env[navn] = ENV[navn]
      ENV.delete(navn)
    end
    # Afslutningen venter paa start-kaldets id. Tre sekunder er rigtigt i drift
    # og spild i en testkoersel - serverne her svarer paa mikrosekunder, og dem
    # der aldrig svarer skal vi netop ikke vente paa.
    silence_warnings { Batchwatch.const_set(:ID_VENT_S, 0.5) }
  end

  def teardown
    @gemte_env.each { |k, v| v.nil? ? ENV.delete(k) : ENV[k] = v }
    silence_warnings { Batchwatch.const_set(:ID_VENT_S, ORIGINAL_ID_VENT) }
    super
  end

  private

  def silence_warnings
    gammel = $VERBOSE
    $VERBOSE = nil
    yield
  ensure
    $VERBOSE = gammel
  end
end
