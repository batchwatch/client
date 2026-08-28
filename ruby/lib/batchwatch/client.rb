# frozen_string_literal: true

# batchwatch client.
#
# To regler former denne fil.
#
# **Den fejler aldrig opad.** Er batchwatch nede, langsom eller i stykker,
# maa kalderens batch-job ikke maerke det. Hvert netvaerkskald sker paa en
# baggrundstraad med en kort timeout, og hver fejl bliver slugt og logget paa
# DEBUG. Den eneste undtagelse der nogensinde forlader dette modul er
# kalderens egen.
#
# **Den sender aldrig indhold.** Prompts, svar, systemprompter, tool-kald,
# filnavne - intet af det. Kroppen bygges fra en fast tilladelsesliste af
# felter: provider, model, mode, endpoint, request-antal, tokental og
# tidsstempler. Der er intet felt at putte tekst i, per konstruktion.
#
#     require "batchwatch"
#
#     bw = Batchwatch::Client.new(token: "tk_...")   # token er valgfri
#
#     # 1) foer du sender: hoerer det her til i koeen?
#     if bw.should_batch("gpt-5.6-sol", max_wait: "15m")
#       job = client.batches.create(...)
#     else
#       answer = client.chat.completions.create(...)
#     end
#
#     # 2) maal det
#     bw.track("gpt-5.6-sol", input_tokens: 9720) do |t|
#       # ...
#       t.done(output_tokens: 4519)
#     end
require "json"
require "net/http"
require "uri"
require "tmpdir"
require "time"

require_relative "spool"

module Batchwatch
  VERSION = "0.1.0"

  # Hvor ofte vi hoejst proever at toemme spoolen af os selv.
  SPOOL_INTERVAL_S = 60.0

  # Hvor laenge afslutningen venter paa at start-kaldets id lander. Kun
  # baggrundstraaden venter - kalderen er for laengst videre.
  ID_VENT_S = 3.0

  # Feltnavne der maa forlade maskinen. Alt andet findes ikke i kroppen.
  # Testen test_no_content.rb holder listen fast. Samme felter som
  # Python-, Go-, TypeScript- og .NET-klienterne.
  #
  # De fire sidste (acted_verdict, deadline_s, quoted_p50_s, quoted_p90_s) er
  # udfaldsmaalingen (#101): raadet vi selv gav, haeftet paa den senere
  # afslutning saa SERVEREN kan sammenholde sin egen maalte varighed med hvad
  # vi lovede. Alt er tal og en beslutning vi selv traf - ingen ny PII.
  TILLADTE_FELTER = %w[
    provider model mode endpoint requests
    input_tokens output_tokens started_at ended_at
    status ttfb_ms source
    acted_verdict deadline_s quoted_p50_s quoted_p90_s
  ].freeze

  def self.standard_url
    ENV["BATCHWATCH_URL"] || "https://batchwatch.dev"
  end

  def self.standard_timeout
    (ENV["BATCHWATCH_TIMEOUT"] || "2.0").to_f
  end

  def self.standard_spool
    v = ENV["BATCHWATCH_SPOOL"]
    unless v.nil?
      # Tom streng slaar spoolen fra.
      return v.empty? ? nil : v
    end
    File.join(Dir.tmpdir, "batchwatch-spool.jsonl")
  end

  # Fjern alt der ikke staar paa tilladelseslisten.
  #
  # Sidste stop foer netvaerket. Selv om ingen offentlig metode tager imod
  # fritekst, skal DENNE funktion vaere det sted man kan pege paa naar nogen
  # spoerger "hvordan ved I at en prompt ikke kan slippe ud".
  def self.rens(krop)
    krop.each_with_object({}) do |(k, v), ud|
      ud[k.to_s] = v if TILLADTE_FELTER.include?(k.to_s)
    end
  end

  def self.iso(tid)
    tid.utc.strftime("%Y-%m-%dT%H:%M:%SZ")
  end

  # Oversaet et max_wait til sekunder, eller nil hvis vi ikke kan tyde det.
  #
  # Kalderen skriver typisk "15m", "1h", "30s" eller "2d" - samme sprog som
  # /v1/should-i-batch selv tager imod. Et blankt tal laeses som sekunder. Kan
  # vi ikke tyde det, sender vi hellere nil end et gaet (regel #30).
  def self.sekunder(max_wait)
    return nil if max_wait.nil?
    return max_wait.to_f if max_wait.is_a?(Numeric)

    s = max_wait.to_s.strip.downcase
    return nil if s.empty?

    faktor = { "s" => 1.0, "m" => 60.0, "h" => 3600.0, "d" => 86_400.0 }
    enhed = s[-1]
    if faktor.key?(enhed)
      tal = s[0..-2]
      mult = faktor[enhed]
    else
      tal = s
      mult = 1.0
    end
    tal = tal.strip
    return nil unless tal.match?(/\A-?\d+(\.\d+)?\z/)

    tal.to_f * mult
  end

  # De felter fra et gemt raad der maa haeftes paa en afslutning (#101).
  #
  # Kun ikke-nil vaerdier kommer med: mangler en percentil eller en frist,
  # UDELADES feltet helt - vi opfinder ikke et nul (regel #30). Uden raad
  # overhovedet er resultatet en tom hash, saa ingenting haeftes paa.
  def self.udfaldsfelter(raad)
    return {} if raad.nil?

    ud = { "acted_verdict" => raad["acted_verdict"] }
    %w[deadline_s quoted_p50_s quoted_p90_s].each do |navn|
      ud[navn] = raad[navn] unless raad[navn].nil?
    end
    ud
  end

  # En ikke-2xx-svar. Naar aldrig kalderen af en offentlig metode - kun den
  # valgfri debug-logger.
  class HTTPError < StandardError
    attr_reader :status, :body

    def initialize(status, body)
      @status = status
      @body = body
      super("batchwatch #{status}")
    end
  end

  # Klienten. Hver afsendelse er ikke-blokerende og fejler aabent.
  #
  # Args:
  #   token: API-noegle. Falder tilbage til $BATCHWATCH_TOKEN. Valgfri til
  #     maaling, paakraevet for at genafspille en spool.
  #   base_url: Default $BATCHWATCH_URL eller https://batchwatch.dev
  #   timeout: Sekunder pr. HTTP-kald. Default $BATCHWATCH_TIMEOUT eller 2.0.
  #   enabled: false goer hvert netvaerkskald til en no-op.
  #   spool: Sti til spoolfilen, nil for at slaa fra. Default $BATCHWATCH_SPOOL
  #     eller en fil i temp-mappen. Spooling er inaktiv uden token, fordi
  #     genafspilnings-ruten kraever en.
  #   logger: Valgfri logger. Alle slugte fejl gaar til logger.debug.
  class Client
    attr_reader :token, :base, :timeout, :enabled, :spool

    UNSET = Object.new
    private_constant :UNSET

    def initialize(token: nil, base_url: nil, timeout: nil, enabled: true,
                   spool: UNSET, logger: nil)
      @token = token || ENV["BATCHWATCH_TOKEN"]
      @base = (base_url || Batchwatch.standard_url).sub(%r{/+\z}, "")
      @timeout = timeout.nil? ? Batchwatch.standard_timeout : timeout
      @enabled = enabled
      @logger = logger
      @traade = []
      @traade_laas = Mutex.new

      sti = spool.equal?(UNSET) ? Batchwatch.standard_spool : spool
      # Uden noegle kan /v1/calls/complete ikke tage imod, saa en spoolfil
      # ville aldrig kunne sendes. Saa lader vi vaere med at skrive den.
      @spool = (sti && @token) ? Spool.new(sti, logger: logger) : nil
      if sti && !@token
        debug("batchwatch: ingen token - spool slaaet fra " \
              "(/v1/calls/complete kraever en noegle)")
      end
      @spool_sidst = 0.0
      @spool_laas = Mutex.new
      # Sidste raad pr. model (#101). Naar should_batch svarer, gemmer vi her
      # hvad vi anbefalede + de citerede percentiler, saa den NAESTE afslutning
      # for samme model kan haefte dem paa. Korrelationen er en dokumenteret
      # tilnaermelse: seneste-raad-pr-model, ikke pr-job.
      @raad = {}
      @raad_laas = Mutex.new
    end

    # ---------------------------------------------------------------- kerne

    # Eet HTTP-kald. Kaster ved fejl - kun offentlige metoder sluger.
    def kald(sti, metode: "GET", krop: nil, timeout: nil)
      uri = URI.parse(@base + sti)
      frist = timeout || @timeout

      req_klasse = case metode
                   when "GET" then Net::HTTP::Get
                   when "POST" then Net::HTTP::Post
                   when "PATCH" then Net::HTTP::Patch
                   else raise ArgumentError, "ukendt metode #{metode}"
                   end
      req = req_klasse.new(uri)
      req["user-agent"] = "batchwatch-ruby/#{VERSION}"
      unless krop.nil?
        req["content-type"] = "application/json"
        req.body = JSON.generate(krop)
      end
      req["authorization"] = "Bearer #{@token}" if @token

      http = Net::HTTP.new(uri.host, uri.port)
      http.use_ssl = (uri.scheme == "https")
      # Baade opkoblings- og laese-timeout, saa en server der accepterer men
      # aldrig svarer ikke kan holde os fanget laengere end fristen.
      http.open_timeout = frist
      http.read_timeout = frist

      res = http.request(req)
      kode = res.code.to_i
      raa = res.body || ""
      raise HTTPError.new(kode, raa) if kode < 200 || kode >= 300

      raa.strip.empty? ? nil : JSON.parse(raa)
    end

    # Koer paa en baggrundstraad. Fejl bliver slugt - dette maa aldrig tage
    # kalderens eget kald ned med sig.
    def i_baggrunden(&blok)
      return nil unless @enabled

      t = Thread.new do
        begin
          blok.call
        rescue HTTPError => e
          debug("batchwatch #{e.status}: #{e.body}")
        rescue StandardError => e
          debug("batchwatch utilgaengelig: #{e}")
        end
      end
      # Ryd op i traade der er faerdige, saa listen ikke vokser uden ende i en
      # langtidskoerende proces.
      @traade_laas.synchronize do
        @traade.reject! { |x| !x.alive? }
        @traade << t
      end
      t
    end

    # Vent paa udestaaende afsendelser. Kald det foer processen slutter.
    def flush(timeout: 5.0)
      frist = monotonic + timeout
      snapshot = @traade_laas.synchronize { @traade.dup }
      snapshot.each do |t|
        rest = frist - monotonic
        t.join(rest > 0 ? rest : 0)
      end
      @traade_laas.synchronize { @traade.reject! { |t| !t.alive? } }
      @traade_laas.synchronize { @traade.empty? }
    end

    # ---------------------------------------------------------- beslutning

    # Hvad koeen laver lige nu, eller nil hvis vi ikke kan sige det.
    def wait_now(model, provider: "openai", mode: "batch")
      q = URI.encode_www_form(provider: provider, model: model, mode: mode)
      r = kald("/v1/wait?#{q}")
      return nil if !r || r["verdict"] == "insufficient_data"

      r
    rescue StandardError => e
      debug("batchwatch wait fejlede: #{e}")
      nil
    end

    # Hele dommen. Returnerer nil hvis vi ikke kan svare.
    #
    # output_tokens er som regel UKENDT paa dette tidspunkt - modellen
    # bestemmer dem. Defaulten er derfor nil, ikke nul. At sende nul ville faa
    # serveren til at regne besparelsen paa nul output, og output koster fem
    # til seks gange saa meget som input: svaret ville vaere systematisk for
    # lavt, uden at nogen kan se det. Kender du et loft, saa send max_tokens.
    def advice(model, max_wait: nil, provider: "openai",
               input_tokens: nil, output_tokens: nil, max_tokens: nil,
               risk: "p90")
      q = { "provider" => provider, "model" => model, "risk" => risk }
      { "input_tokens" => input_tokens, "output_tokens" => output_tokens,
        "max_tokens" => max_tokens }.each do |navn, vaerdi|
        q[navn] = vaerdi.to_i unless vaerdi.nil?
      end
      q["max_wait"] = max_wait unless max_wait.nil?
      kald("/v1/should-i-batch?#{URI.encode_www_form(q)}")
    rescue StandardError => e
      debug("batchwatch advice fejlede: #{e}")
      nil
    end

    # true/false. Ved enhver tvivl faar du din default tilbage.
    #
    # Vi gaetter aldrig paa kalderens vegne: kan vi ikke svare, faar kalderen
    # sin egen forudbestemte vaerdi. Defaulten er false - "koer det synkront" -
    # som er den sikre maade at tage fejl paa, for et synkront kald koster bare
    # mere, mens en uventet otte-timers koe kan tage et produkt ned.
    def should_batch(model, max_wait: nil, default: false, **kw)
      r = advice(model, max_wait: max_wait, **kw)
      return default unless r

      svar = case r["verdict"]
             when "run_batch" then true
             when "run_sync", "batch_at" then false
             else default
             end
      husk_raad(model, svar, max_wait, r)
      svar
    end

    # Gem det raad vi lige gav for DENNE model (#101). Kun tal og vores egen
    # beslutning ender her - intet brugerdata. De citerede percentiler tages
    # fra serverens svar; mangler et af dem, gemmer vi nil og haefter det
    # simpelthen ikke paa (regel #30: intet opfundet 0).
    def husk_raad(model, acted_verdict, max_wait, svar)
      tal = ->(v) { v.is_a?(Numeric) ? v.to_f : nil }
      raad = {
        "acted_verdict" => acted_verdict,
        "deadline_s" => Batchwatch.sekunder(max_wait),
        "quoted_p50_s" => tal.call(svar["p50_s"]),
        "quoted_p90_s" => tal.call(svar["p90_s"])
      }
      @raad_laas.synchronize { @raad[model] = raad }
    end

    # Det seneste raad for en model, eller nil. Tilnaermelsen er
    # seneste-raad-pr-model: det nyeste should_batch haefter paa den naeste
    # afslutning af samme model.
    def hent_raad(model)
      @raad_laas.synchronize { @raad[model] }
    end

    # ------------------------------------------------------------- maaling

    # Maal eet kald. Afsendelsen sker i baggrunden.
    #
    # Ingen undtagelse fra batchwatch naar nogensinde kalderen. En undtagelse
    # fra kalderens egen blok optages som "failed" og kastes videre uroert.
    #
    # Med en blok fungerer den som Python-kontekstmanageren: den lukker
    # maalingen for dig, ogsaa paa fejl-stien. Uden blok returneres sporingen,
    # og du kalder selv done().
    def track(model, provider: "openai", mode: "batch", requests: 1,
              input_tokens: nil, endpoint: nil)
      t = Tracking.new(self, provider, model, mode, requests, input_tokens,
                       endpoint)
      t.start
      return t unless block_given?

      begin
        yield t
      rescue Exception # rubocop:disable Lint/RescueException
        # Alt - ogsaa Interrupt/SignalException - optages som failed og kastes
        # videre uroert. Vi sluger vores egne fejl, aldrig kalderens.
        t.done(status: "failed")
        raise
      else
        t.done unless t.afsluttet?
      end
    end

    # --------------------------------------------------------------- spool

    # Send alt der venter paa disken. Returnerer antallet accepteret.
    #
    # Synkron og sikker at kalde fra en shutdown-hook. Kaster aldrig. Poster
    # serveren afviser som ugyldige droppes - de bliver aldrig gyldige - og
    # antallet logges.
    def flush_spool(timeout: nil)
      return 0 if !@spool || !@enabled

      poster = @spool.take
      return 0 if poster.empty?

      sendt = 0
      rest = poster.dup
      until rest.empty?
        gruppe = rest.shift(MAX_BATCH)
        begin
          r = kald("/v1/calls/complete", metode: "POST", krop: gruppe,
                                         timeout: timeout || [@timeout, 10.0].max)
        rescue StandardError => e
          debug("batchwatch: spool kunne ikke sendes: #{e}")
          # Gruppen der fejlede bliver liggende sammen med resten.
          @spool.keep(gruppe + rest)
          return sendt
        end
        sendt += (r || {}).fetch("accepted", 0)
        afvist = (r || {}).fetch("rejected", 0)
        if afvist && afvist > 0
          debug("batchwatch: #{afvist} spoolede maalinger blev afvist og er droppet")
        end
      end
      @spool.keep([])
      debug("batchwatch: #{sendt} spoolede maalinger sendt")
      sendt
    end

    # Kaldes fra baggrundstraaden EFTER et vellykket kald - saa ved vi at
    # netvaerket er oppe lige nu, og vi undgaar at hamre paa en server der
    # alligevel ikke svarer.
    def maaske_toem_spool
      return unless @spool

      nu = monotonic
      @spool_laas.synchronize do
        return if nu - @spool_sidst < SPOOL_INTERVAL_S

        @spool_sidst = nu
      end
      flush_spool
    rescue StandardError => e
      debug("batchwatch: spooltoemning fejlede: #{e}")
    end

    # Gem en FAERDIG maaling der ikke kunne afleveres.
    def spool_maaling(krop)
      if @spool
        @spool.append(krop)
      else
        debug("batchwatch: maalingen gik tabt (ingen spool)")
      end
    end

    private

    def monotonic
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end

    def debug(besked)
      @logger&.debug(besked)
    end
  end

  # Haandtag for een maaling i luften. Returneres af track().
  class Tracking
    attr_reader :id

    def initialize(bw, provider, model, mode, requests, input_tokens, endpoint)
      @bw = bw
      @krop = { "provider" => provider, "model" => model, "mode" => mode,
                "requests" => requests, "endpoint" => endpoint }
      @input_tokens = input_tokens
      @id = nil
      @t0 = Time.now
      @afsluttet = false
      @laas = Mutex.new
      @id_klar = false
      @id_cond = ConditionVariable.new
    end

    def afsluttet?
      @laas.synchronize { @afsluttet }
    end

    def start
      krop = @krop.dup
      krop["input_tokens"] = @input_tokens
      krop["started_at"] = Batchwatch.iso(@t0)

      @bw.i_baggrunden do
        begin
          r = @bw.kald("/v1/calls", metode: "POST", krop: Batchwatch.rens(krop))
          @laas.synchronize do
            @id = r && r["id"]
            @id_klar = true
            @id_cond.broadcast
          end
          @bw.maaske_toem_spool if r
        rescue StandardError
          @laas.synchronize do
            @id_klar = true
            @id_cond.broadcast
          end
          raise
        end
      end
    end

    # Opdater tokentallet naar det foerst kendes efter afsendelsen.
    def started(input_tokens: nil)
      @input_tokens = input_tokens unless input_tokens.nil?
    end

    # Luk maalingen.
    #
    # output_tokens forbliver nil naar du ikke kender dem. Den defaultes aldrig
    # til nul: nul er en maaling, fravaer er ikke, og serveren prissaetter dem
    # forskelligt med vilje.
    def done(output_tokens: nil, status: "completed", ttfb_ms: nil)
      @laas.synchronize do
        return if @afsluttet

        @afsluttet = true
      end
      slut = Time.now

      # Udfaldsmaalingen (#101): det seneste raad for DENNE model, haeftet paa
      # afslutningen. Intet raad -> tom hash -> felterne udelades helt.
      raad = Batchwatch.udfaldsfelter(@bw.hent_raad(@krop["model"]))

      @bw.i_baggrunden do
        # Vent kort paa at id'et lander fra start-kaldet.
        vent_paa_id
        id = @laas.synchronize { @id }

        fuld = @krop.dup
        fuld.merge!("input_tokens" => @input_tokens,
                    "output_tokens" => output_tokens, "status" => status,
                    "started_at" => Batchwatch.iso(@t0),
                    "ended_at" => Batchwatch.iso(slut))
        fuld["ttfb_ms"] = ttfb_ms unless ttfb_ms.nil?
        fuld.merge!(raad)

        if id
          begin
            @bw.kald("/v1/calls/#{id}", metode: "PATCH", krop: Batchwatch.rens(
              { "status" => status, "output_tokens" => output_tokens,
                "ttfb_ms" => ttfb_ms, "ended_at" => Batchwatch.iso(slut) }.merge(raad)
            ))
            next
          rescue StandardError
            # Serveren har allerede starten. En spoolet genindsendelse kan
            # derfor give en dublet hvis PATCH'en naaede frem alligevel - valgt
            # med vilje: en dublet kan ses i datasaettet, en tabt maaling kan
            # ikke.
            @bw.spool_maaling(Batchwatch.rens(fuld))
            next
          end
        end

        # Start-kaldet naaede aldrig frem. Send hele maalingen paa een gang i
        # stedet for at tabe den.
        begin
          @bw.kald("/v1/calls/complete", metode: "POST", krop: Batchwatch.rens(fuld))
        rescue StandardError
          @bw.spool_maaling(Batchwatch.rens(fuld))
        end
      end
    end

    # Optag jobbet som ikke-faerdigt. En uafsluttet ventetid er ikke en ventetid.
    def failed(status: "failed")
      done(status: status)
    end

    private

    def vent_paa_id
      frist = Process.clock_gettime(Process::CLOCK_MONOTONIC) + ID_VENT_S
      @laas.synchronize do
        until @id_klar
          rest = frist - Process.clock_gettime(Process::CLOCK_MONOTONIC)
          break if rest <= 0

          @id_cond.wait(@laas, rest)
        end
      end
    end
  end

  @standard = nil
  @standard_laas = Mutex.new

  # Genvej der bruger en delt standard-klient, til at komme hurtigt i gang.
  def self.track(model, **kw, &blk)
    @standard_laas.synchronize { @standard ||= Client.new }
    @standard.track(model, **kw, &blk)
  end
end
