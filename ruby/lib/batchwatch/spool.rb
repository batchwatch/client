# frozen_string_literal: true

# On-disk spool for measurements that could not be delivered.
#
# En maaling er mest vaerd praecis naar netvaerket driller, saa det er det
# vaerst taenkelige oejeblik at tabe en. Uafleverbare *faerdige* maalinger
# bliver derfor lagt i en JSONL-fil og spillet af senere gennem
# POST /v1/calls/complete.
#
# Filformatet er eet JSON-objekt pr. linje, i praecis den form
# /v1/calls/complete tager imod. Det er det samme format i Python-, Go-,
# TypeScript- og .NET-klienterne, saa en spoolfil skrevet af den ene kan
# toemmes af den anden.
#
# Genafspilning kraever en API-noegle: /v1/calls/complete tager kalderens
# egne tidsstempler og er lukket for anonyme kaldere af den grund. En klient
# uden token spooler derfor slet ikke - en fil ingen kan sende er bare en
# disklaek.
#
# Traade er haandteret med en mutex; separate processer der deler een
# spoolfil er de ikke. At appende fra flere processer gaar naesten altid
# godt, men to processer der toemmer den samme fil samtidig kan sende den
# samme maaling to gange. Giv hver proces sin egen BATCHWATCH_SPOOL hvis det
# betyder noget.
require "json"

module Batchwatch
  # Serverens loft paa een POST /v1/calls/complete.
  MAX_BATCH = 500

  # Loft paa spoolfilen. Er batchwatch nede i en uge, skal en travl pipeline
  # ikke fylde brugerens disk op. Naar loftet er naaet, tabes maalingen - og
  # det er det rigtige valg: hans maskine er ikke vores lager.
  MAX_BYTES = 5 * 1024 * 1024

  # Append-only JSONL-fil af faerdige maalinger der venter paa at blive sendt.
  class Spool
    attr_reader :path, :pending, :max_bytes

    def initialize(path, max_bytes: MAX_BYTES, logger: nil)
      @path = path
      @pending = "#{path}.pending"
      @max_bytes = max_bytes
      @logger = logger
      # Maalingerne kommer fra baggrundstraade, een pr. afsluttet kald.
      # Uden laasen taber to samtidige afslutninger den ene af sig selv:
      # "find enden, skriv" er ikke atomart. Set i en test med tre paa een
      # gang: to linjer naaede frem.
      @laas = Mutex.new
    end

    # ------------------------------------------------------------------ skriv

    # Gem een faerdig maaling. Returnerer true hvis den blev gemt.
    #
    # Kaster aldrig: at fejle en spool maa ikke vaere vaerre end den
    # netvaerksfejl der udloeste spoolen.
    def append(record)
      @laas.synchronize { skriv_en(record) }
    rescue StandardError => e
      debug("batchwatch: kunne ikke spoole: #{e}")
      false
    end

    # ------------------------------------------------------------------- laes

    # Flyt alt spoolet ind i pending-filen og returner det.
    #
    # Returnerer en liste af poster. En tom liste betyder at der ikke er
    # noget at sende - ogsaa naar spoolen slet ikke kunne laeses.
    def take
      @laas.synchronize { tag }
    rescue StandardError => e
      debug("batchwatch: kunne ikke laese spool: #{e}")
      []
    end

    # Laeg poster tilbage efter en delvis eller fejlet toemning.
    def keep(remaining)
      @laas.synchronize do
        if remaining && !remaining.empty?
          skriv(@pending, remaining)
        elsif File.exist?(@pending)
          File.delete(@pending)
        end
      end
    rescue StandardError => e
      debug("batchwatch: kunne ikke skrive spool tilbage: #{e}")
    end

    # Antal poster der venter paa disken. Bedste forsoeg, kaster aldrig.
    def size
      @laas.synchronize { laes(@pending).length + laes(@path).length }
    rescue StandardError => e
      debug("batchwatch: kunne ikke taelle spool: #{e}")
      0
    end

    private

    def skriv_en(record)
      if File.exist?(@path) && File.size(@path) >= @max_bytes
        debug("batchwatch: spool er fuld (#{@path}) - maalingen tabes")
        return false
      end
      mappe = File.dirname(@path)
      FileUtils_mkdir_p(mappe) if mappe && !mappe.empty? && mappe != "."

      linje = JSON.generate(record)
      # "r+b"/"a+b"-agtig adfaerd: vi skal kunne LAESE den sidste byte, og en
      # ren append-tilstand er skrivebeskyttet. Slutter filen midt i en linje
      # efter et nedbrud, skal den naeste maaling ikke limes fast paa den -
      # saa taber vi ikke bare den halve linje, men ogsaa den hele.
      File.open(@path, File::WRONLY | File::CREAT, 0o644) do |f|
        f.seek(0, IO::SEEK_END)
        stoerrelse = f.pos
        foran = ""
        if stoerrelse > 0
          # Laes den sidste byte gennem en separat handle - WRONLY kan ikke
          # laese. Mangler den afsluttende newline, skyder vi en ind foran.
          sidste = File.open(@path, "rb") { |r| r.seek(-1, IO::SEEK_END); r.read(1) }
          foran = "\n" if sidste != "\n"
        end
        # EEN skrivning. Deles den op, kan en anden skriver naa at skyde sin
        # linje ind imellem de to halvdele.
        f.write("#{foran}#{linje}\n")
      end
      debug("batchwatch: maaling spoolet til #{@path}")
      true
    end

    def tag
      poster = laes(@pending) + laes(@path)
      return [] if poster.empty?

      # Raekkefoelgen er med vilje: skriv pending FOER kilden fjernes. Et
      # nedbrud midt imellem skal give dubletter, ikke tab - en dublet kan
      # ses og filtreres fra, en tabt maaling findes ikke.
      skriv(@pending, poster)
      File.delete(@path) if File.exist?(@path)
      poster
    end

    def laes(sti)
      return [] unless File.exist?(sti)

      ud = []
      File.foreach(sti) do |linje|
        linje = linje.strip
        next if linje.empty?

        begin
          ud << JSON.parse(linje)
        rescue JSON::ParserError
          # En halvskreven linje efter et nedbrud. Spring den over i stedet
          # for at tabe resten af filen.
          debug("batchwatch: ubrugelig linje i spool sprunget over")
        end
      end
      ud
    end

    def skriv(sti, poster)
      File.open(sti, "w") do |f|
        poster.each { |p| f.write("#{JSON.generate(p)}\n") }
      end
    end

    # Vi undgaar en afhaengighed af 'fileutils' i biblioteket ved at rulle en
    # lille rekursiv mkdir selv - standardbiblioteket kan det hele.
    def FileUtils_mkdir_p(mappe)
      return if File.directory?(mappe)

      forael = File.dirname(mappe)
      FileUtils_mkdir_p(forael) if forael != mappe && !File.directory?(forael)
      begin
        Dir.mkdir(mappe)
      rescue Errno::EEXIST
        # En anden traad naaede at lave den. Fint.
      end
    end

    def debug(besked)
      @logger&.debug(besked)
    end
  end
end
