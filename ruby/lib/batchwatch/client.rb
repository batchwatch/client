# frozen_string_literal: true

# batchwatch client.
#
# Two rules shape this file.
#
# **It never fails upward.** If batchwatch is down, slow, or broken, the
# caller's batch job must not notice. Every network call runs on a background
# thread with a short timeout, and every error is swallowed and logged at
# DEBUG. The only exception that ever leaves this module is the caller's own.
#
# **It never sends content.** Prompts, completions, system prompts, tool
# calls, file names - none of it. The body is built from a fixed allowlist of
# fields: provider, model, mode, endpoint, request count, token counts and
# timestamps. There is no field to put text in, by construction.
#
#     require "batchwatch"
#
#     bw = Batchwatch::Client.new(token: "bw_...")   # token is optional
#
#     # 1) before you submit: does this belong in the queue?
#     if bw.should_batch("gpt-5.6-sol", max_wait: "15m")
#       job = client.batches.create(...)
#     else
#       answer = client.chat.completions.create(...)
#     end
#
#     # 2) measure it
#     bw.track("gpt-5.6-sol", input_tokens: 9720) do |t|
#       # ...
#       t.done(output_tokens: 4519)
#     end
require "digest"
require "json"
require "net/http"
require "uri"
require "tmpdir"
require "time"

require_relative "spool"

module Batchwatch
  VERSION = "0.2.2"

  # How often, at most, we try to drain the spool on our own.
  SPOOL_INTERVAL_S = 60.0

  # How long completion waits for the start call's id to land. Only the
  # background thread waits - the caller is long gone.
  ID_WAIT_S = 3.0

  # Field names allowed to leave the machine. Everything else is not in the
  # body. The test test_no_content.rb pins this list. Same fields as the
  # Python, Go, TypeScript and .NET clients.
  #
  # The last four (acted_verdict, deadline_s, quoted_p50_s, quoted_p90_s) are
  # the outcome measurement (#101): the advice we gave ourselves, attached to
  # the later completion so the SERVER can compare its own measured duration
  # with what we promised. All of it is numbers and a decision we made
  # ourselves - no new PII.
  ALLOWED_FIELDS = %w[
    provider model mode endpoint requests
    input_tokens output_tokens started_at ended_at
    status ttfb_ms source
    acted_verdict deadline_s quoted_p50_s quoted_p90_s
  ].freeze

  def self.default_url
    ENV["BATCHWATCH_URL"] || "https://batchwatch.dev"
  end

  def self.default_timeout
    (ENV["BATCHWATCH_TIMEOUT"] || "2.0").to_f
  end

  def self.default_spool
    v = ENV["BATCHWATCH_SPOOL"]
    unless v.nil?
      # An empty string turns the spool off.
      return v.empty? ? nil : v
    end
    File.join(Dir.tmpdir, "batchwatch-spool.jsonl")
  end

  # Drop everything not on the allowlist.
  #
  # The last stop before the network. Even though no public method accepts free
  # text, THIS function is the place you can point to when someone asks "how do
  # you know a prompt cannot get out".
  def self.sanitize(body)
    body.each_with_object({}) do |(k, v), out|
      out[k.to_s] = v if ALLOWED_FIELDS.include?(k.to_s)
    end
  end

  def self.iso(time)
    time.utc.strftime("%Y-%m-%dT%H:%M:%SZ")
  end

  # ---------------------------------------------------------- idempotency (#30)
  #
  # The die-and-reflush problem: the process dies with a completed measurement
  # on disk, restarts, and replays it. If the first attempt already reached the
  # server, the replay must NOT count the same job twice - a duplicate row drags
  # the percentiles (the whole product) toward the slow tail, because the slow
  # calls are exactly the ones that time out and get resent.
  #
  # The fix is an Idempotency-Key that the server dedupes on. The rule that
  # makes it work: the key IS DERIVED FROM THE MEASUREMENT, deterministically,
  # so the replay reconstructs exactly the same key as the first attempt. A
  # fresh key at send time (a UUID per call) would give the replay a DIFFERENT
  # key, and nothing would be deduped. The key is a pure function of the
  # measurement's content - the record IS its own stored key material.
  #
  # The scheme follows backfill.py's send(): a readable, named string built from
  # the identifying fields; printable ASCII with no control characters.

  def self.idem_field(body, key)
    v = body[key] || body[key.to_sym]
    v.nil? ? "" : v.to_s
  end
  private_class_method :idem_field

  # A short, stable content hash of a record. Hex SHA-256 (first 16 bytes) of
  # the record's canonical JSON, serialised in the same insertion order the
  # client sends on the wire - so the same record hashes to the same value
  # every time, on every run, and a replay reconstructs it exactly. Printable
  # ASCII, no control characters, well within the server's 255-char key limit.
  def self.content_hash(body)
    Digest::SHA256.hexdigest(JSON.generate(body))[0, 32]
  end
  private_class_method :content_hash

  # Per-record key for POST /v1/calls (the start call).
  #
  # Keeps the readable provider/model prefix for logs, then a content hash of
  # the full (sanitized) start body. started_at is second-resolution, so two
  # DISTINCT measurements of the same provider+model within one second would
  # otherwise share a key - and the server refuses a reused key that carries a
  # different body (409 body_differs), silently dropping the second measurement.
  # Hashing the whole body keeps distinct measurements apart; an identical body
  # (a retry or a die-and-reflush replay) still hashes the same and dedupes, so
  # #30 holds. This key is only ever computed live at the start POST, never
  # reconstructed from a spool line, so idem_complete's cross-client
  # spool-replay key format is untouched.
  def self.idem_start(body)
    "bw-start-#{idem_field(body, 'provider')}-#{idem_field(body, 'model')}-" \
      "#{content_hash(body)}"
  end

  # Per-request key for POST /v1/calls/complete. Derived from the group being
  # sent, exactly like backfill.py: a single record is just a group of one.
  # A replay of the SAME records chunks them identically (the spool preserves
  # the order), so the same request carries the same key.
  def self.idem_complete(group)
    return nil if group.nil? || group.empty?

    first = group.first
    last = group.last
    "bw-complete-#{idem_field(first, 'provider')}-#{idem_field(first, 'started_at')}-" \
      "#{group.length}-#{idem_field(last, 'ended_at')}"
  end

  # Translate a max_wait into seconds, or nil if we cannot make sense of it.
  #
  # The caller typically writes "15m", "1h", "30s" or "2d" - the same language
  # /v1/should-i-batch itself accepts. A bare number is read as seconds. If we
  # cannot parse it, we send nil rather than a guess (rule #30).
  def self.seconds(max_wait)
    return nil if max_wait.nil?
    return max_wait.to_f if max_wait.is_a?(Numeric)

    s = max_wait.to_s.strip.downcase
    return nil if s.empty?

    factor = { "s" => 1.0, "m" => 60.0, "h" => 3600.0, "d" => 86_400.0 }
    unit = s[-1]
    if factor.key?(unit)
      num = s[0..-2]
      mult = factor[unit]
    else
      num = s
      mult = 1.0
    end
    num = num.strip
    return nil unless num.match?(/\A-?\d+(\.\d+)?\z/)

    num.to_f * mult
  end

  # The fields from a stored advice that may be attached to a completion (#101).
  #
  # Only non-nil values come along: if a percentile or a deadline is missing,
  # the field is OMITTED entirely - we do not invent a zero (rule #30). With no
  # advice at all the result is an empty hash, so nothing is attached.
  def self.outcome_fields(advice)
    return {} if advice.nil?

    out = { "acted_verdict" => advice["acted_verdict"] }
    %w[deadline_s quoted_p50_s quoted_p90_s].each do |name|
      out[name] = advice[name] unless advice[name].nil?
    end
    out
  end

  # A non-2xx response. Never reaches the caller of a public method - only the
  # optional debug logger.
  class HTTPError < StandardError
    attr_reader :status, :body

    def initialize(status, body)
      @status = status
      @body = body
      super("batchwatch #{status}")
    end
  end

  # Raised when an action REQUIRES a key and none is set.
  #
  # The measurement path fails open - with no key it degrades silently, because
  # a missing telemetry call must never stand in the way of the caller's job.
  # But reading your own contributions is an EXPLICIT action against a per-key
  # route: here a silent empty answer would be a lie - the caller reads "no
  # contributions" when in truth there was nothing to read. So we say it out
  # loud instead.
  class AuthError < StandardError; end

  # The client. Every submission is non-blocking and fails open.
  #
  # Args:
  #   token: API key. Falls back to $BATCHWATCH_TOKEN. Optional for
  #     measurement, required to replay a spool.
  #   base_url: Default $BATCHWATCH_URL or https://batchwatch.dev
  #   timeout: Seconds per HTTP call. Default $BATCHWATCH_TIMEOUT or 2.0.
  #   enabled: false turns every network call into a no-op.
  #   spool: Path to the spool file, nil to turn it off. Default
  #     $BATCHWATCH_SPOOL or a file in the temp directory. Spooling is inactive
  #     without a token, because the replay route requires one.
  #   logger: Optional logger. All swallowed errors go to logger.debug.
  class Client
    attr_reader :token, :base, :timeout, :enabled, :spool

    UNSET = Object.new
    private_constant :UNSET

    def initialize(token: nil, base_url: nil, timeout: nil, enabled: true,
                   spool: UNSET, logger: nil)
      @token = token || ENV["BATCHWATCH_TOKEN"]
      @base = (base_url || Batchwatch.default_url).sub(%r{/+\z}, "")
      @timeout = timeout.nil? ? Batchwatch.default_timeout : timeout
      @enabled = enabled
      @logger = logger
      @threads = []
      @threads_lock = Mutex.new

      path = spool.equal?(UNSET) ? Batchwatch.default_spool : spool
      # Without a key /v1/calls/complete cannot accept it, so a spool file could
      # never be sent. So we do not write it.
      @spool = (path && @token) ? Spool.new(path, logger: logger) : nil
      if path && !@token
        debug("batchwatch: no token - spool disabled " \
              "(/v1/calls/complete requires a key)")
      end
      @spool_last = 0.0
      @spool_lock = Mutex.new
      # Last advice per model (#101). When should_batch answers, we store here
      # what we recommended + the quoted percentiles, so the NEXT completion for
      # the same model can attach them. The correlation is a documented
      # approximation: latest-advice-per-model, not per-job.
      @advice = {}
      @advice_lock = Mutex.new
    end

    # ----------------------------------------------------------------- core

    # One HTTP call. Raises on error - only public methods swallow.
    #
    # +idem+ is an optional Idempotency-Key. On the write routes (/v1/calls and
    # /v1/calls/complete) it lets the server dedupe a resend: the same body +
    # the same key writes the measurement once, no matter how many times a
    # die-and-reflush sends it (#30). The key is derived from the measurement,
    # so the replay carries the same key as the first attempt. nil = no header.
    def call(path, method: "GET", body: nil, timeout: nil, idem: nil)
      uri = URI.parse(@base + path)
      deadline = timeout || @timeout

      req_class = case method
                  when "GET" then Net::HTTP::Get
                  when "POST" then Net::HTTP::Post
                  when "PATCH" then Net::HTTP::Patch
                  when "DELETE" then Net::HTTP::Delete
                  else raise ArgumentError, "unknown method #{method}"
                  end
      req = req_class.new(uri)
      req["user-agent"] = "batchwatch-ruby/#{VERSION}"
      unless body.nil?
        req["content-type"] = "application/json"
        req.body = JSON.generate(body)
      end
      req["authorization"] = "Bearer #{@token}" if @token
      req["idempotency-key"] = idem if idem && !idem.empty?

      http = Net::HTTP.new(uri.host, uri.port)
      http.use_ssl = (uri.scheme == "https")
      # Both the connect and the read timeout, so a server that accepts but
      # never answers cannot hold us longer than the deadline.
      http.open_timeout = deadline
      http.read_timeout = deadline

      res = http.request(req)
      code = res.code.to_i
      raw = res.body || ""
      raise HTTPError.new(code, raw) if code < 200 || code >= 300

      raw.strip.empty? ? nil : JSON.parse(raw)
    end

    # Run on a background thread. Errors are swallowed - this must never take
    # the caller's own call down with it.
    def in_background(&block)
      return nil unless @enabled

      t = Thread.new do
        begin
          block.call
        rescue HTTPError => e
          debug("batchwatch #{e.status}: #{e.body}")
        rescue StandardError => e
          debug("batchwatch unavailable: #{e}")
        end
      end
      # Clean up finished threads, so the list does not grow without bound in a
      # long-running process.
      @threads_lock.synchronize do
        @threads.reject! { |x| !x.alive? }
        @threads << t
      end
      t
    end

    # Wait for outstanding submissions. Call it before the process exits.
    def flush(timeout: 5.0)
      deadline = monotonic + timeout
      snapshot = @threads_lock.synchronize { @threads.dup }
      snapshot.each do |t|
        rest = deadline - monotonic
        t.join(rest > 0 ? rest : 0)
      end
      @threads_lock.synchronize { @threads.reject! { |t| !t.alive? } }
      @threads_lock.synchronize { @threads.empty? }
    end

    # ---------------------------------------------------------- decision

    # What the queue is doing right now, or nil if we cannot say.
    def wait_now(model, provider: "openai", mode: "batch")
      q = URI.encode_www_form(provider: provider, model: model, mode: mode)
      r = call("/v1/wait?#{q}")
      return nil if !r || r["verdict"] == "insufficient_data"

      r
    rescue StandardError => e
      debug("batchwatch wait failed: #{e}")
      nil
    end

    # The whole verdict. Returns nil if we cannot answer.
    #
    # output_tokens is usually UNKNOWN at this point - the model decides them.
    # The default is therefore nil, not zero. Sending zero would make the
    # server compute the saving on zero output, and output costs five to six
    # times as much as input: the answer would be systematically too low,
    # without anyone seeing it. If you know a ceiling, pass max_tokens.
    def advice(model, max_wait: nil, provider: "openai",
               input_tokens: nil, output_tokens: nil, max_tokens: nil,
               risk: "p90")
      q = { "provider" => provider, "model" => model, "risk" => risk }
      { "input_tokens" => input_tokens, "output_tokens" => output_tokens,
        "max_tokens" => max_tokens }.each do |name, value|
        q[name] = value.to_i unless value.nil?
      end
      q["max_wait"] = max_wait unless max_wait.nil?
      call("/v1/should-i-batch?#{URI.encode_www_form(q)}")
    rescue StandardError => e
      debug("batchwatch advice failed: #{e}")
      nil
    end

    # true/false. On any doubt you get your default back.
    #
    # We never guess on the caller's behalf: if we cannot answer, the caller
    # gets their own predetermined value. The default is false - "run it
    # synchronously" - which is the safe way to be wrong, because a synchronous
    # call just costs more, while an unexpected eight-hour queue can take a
    # product down.
    def should_batch(model, max_wait: nil, default: false, **kw)
      r = advice(model, max_wait: max_wait, **kw)
      return default unless r

      answer = case r["verdict"]
               when "run_batch" then true
               when "run_sync", "batch_at" then false
               else default
               end
      remember_advice(model, answer, max_wait, r)
      answer
    end

    # Store the advice we just gave for THIS model (#101). Only numbers and our
    # own decision end up here - no user data. The quoted percentiles are taken
    # from the server's response; if one of them is missing, we store nil and
    # simply do not attach it (rule #30: nothing invented as 0).
    def remember_advice(model, acted_verdict, max_wait, answer)
      num = ->(v) { v.is_a?(Numeric) ? v.to_f : nil }
      advice = {
        "acted_verdict" => acted_verdict,
        "deadline_s" => Batchwatch.seconds(max_wait),
        "quoted_p50_s" => num.call(answer["p50_s"]),
        "quoted_p90_s" => num.call(answer["p90_s"])
      }
      @advice_lock.synchronize { @advice[model] = advice }
    end

    # The latest advice for a model, or nil. The approximation is
    # latest-advice-per-model: the newest should_batch attaches to the next
    # completion of the same model.
    def get_advice(model)
      @advice_lock.synchronize { @advice[model] }
    end

    # ---------------------------------------------------------- subscription

    # Subscribe to outcome alerts for THIS key. Returns the row.
    #
    # +channel+ is "webhook" or "slack", +target+ an https URL. +secret+ applies
    # only to webhook: if you omit it, the server makes one itself and returns
    # the plaintext ONCE in +secret+ - read it here and configure your receiver,
    # it never comes again. +providers+ and +models+ are comma-strings (or omit
    # = all), +min_severity+ is "degraded" or "severe".
    #
    # Unlike the measurement path, this one does NOT fail open: subscribing is an
    # explicit action against an authorized route, so without a key we raise
    # AuthError rather than silently pretend.
    def subscribe(channel, target, secret: nil, providers: nil, models: nil,
                  min_severity: nil)
      require_key("subscribe")
      body = { "channel" => channel, "target" => target }
      { "secret" => secret, "providers" => providers, "models" => models,
        "min_severity" => min_severity }.each do |name, value|
        body[name] = value unless value.nil?
      end
      call("/v1/subscriptions", method: "POST", body: body)
    end

    # THIS key's active subscriptions, as an array. Never the secret.
    def subscriptions
      require_key("subscriptions")
      r = call("/v1/subscriptions")
      (r || {}).fetch("subscriptions", [])
    end

    # Revoke one of your OWN subscriptions by numeric id. Returns the response.
    def unsubscribe(sub_id)
      require_key("unsubscribe")
      call("/v1/subscriptions/#{sub_id}", method: "DELETE")
    end

    # --------------------------------------------------------------- job (#178)

    # A high-level batch job: deadline guard (#178) + poll loop (#179) + partial
    # completion (#180).
    #
    # The epic's promise: *we take the callable, never the payload*. You give us
    # two callables - the batch-create and the synchronous fallback - and we run
    # them, watch the deadline, poll the batch, and hand back a result. We never
    # see or construct the provider payload, exactly as with track().
    #
    #     job = bw.batch("gpt-5.6-sol", deadline: "15m",
    #                    on_deadline: -> { client.chat.completions.create(...) })
    #     job.submit(-> { client.batches.create(...) })
    #     result = job.result
    #
    # If the batch finishes before +deadline+ you get its result. If the deadline
    # arrives first we cancel the batch (best-effort), run +on_deadline+ and
    # return that instead - so the caller's job always gets an answer, on time.
    # Every fallback is reported down the existing #101 accuracy path
    # (acted_verdict=false on a completion) so the server can score the
    # prediction; nothing new is sent.
    #
    # See Batchwatch::BatchJob for the full contract (poll cadence, poll_once,
    # split, retry_failed, and the injectable clock/sleep/rng seams).
    def batch(model, deadline: nil, on_deadline: nil, provider: "openai", **kw)
      BatchJob.new(self, model, deadline: deadline, on_deadline: on_deadline,
                              provider: provider, **kw)
    end

    # Report a deadline-guard outcome down the existing #101 path.
    #
    # The deadline guard is a should_batch-style prediction carried out: when it
    # falls back, the outcome is the server's "run_sync" case ("batching would
    # have missed"). #101 already carries exactly that - a completion measurement
    # bearing acted_verdict and deadline_s, which the server judges against its
    # own measured duration and rolls into /v1/accuracy. So we seed the same
    # per-model advice slot should_batch writes and emit a completion through the
    # SAME track() path - no second reporter, no new route.
    #
    # A completion in time carries acted_verdict=true (the batch held the
    # deadline); a fallback carries false. Both sides are reported, which is what
    # keeps the accuracy number honest. Percentiles are omitted, not invented as
    # zero (rule #30): the guard did not quote a p90.
    def record_job_outcome(model, provider, acted_verdict, deadline_s)
      @advice_lock.synchronize do
        @advice[model] = {
          "acted_verdict" => acted_verdict,
          "deadline_s" => deadline_s,
          "quoted_p50_s" => nil,
          "quoted_p90_s" => nil
        }
      end
      track(model, provider: provider, mode: "batch") { |t| t.done }
    end

    # ------------------------------------------------------------- measurement

    # Measure one call. The submission happens in the background.
    #
    # No exception from batchwatch ever reaches the caller. An exception from
    # the caller's own block is recorded as "failed" and re-raised untouched.
    #
    # With a block it acts like the Python context manager: it closes the
    # measurement for you, including on the error path. Without a block it
    # returns the tracking handle and you call done() yourself.
    def track(model, provider: "openai", mode: "batch", requests: 1,
              input_tokens: nil, endpoint: nil)
      t = Tracking.new(self, provider, model, mode, requests, input_tokens,
                       endpoint)
      t.start
      return t unless block_given?

      begin
        yield t
      rescue Exception # rubocop:disable Lint/RescueException
        # Everything - including Interrupt/SignalException - is recorded as
        # failed and re-raised untouched. We swallow our own errors, never the
        # caller's.
        t.done(status: "failed")
        raise
      else
        t.done unless t.finished?
      end
    end

    # ------------------------------------------------------- read your own key

    # The measurements THIS key has contributed. Requires a key.
    #
    # GET /v1/calls/mine returns everything the service holds that came from
    # your key - the only readback there is: there is no route to a single call
    # by id, and none to anyone else's rows. Use it to confirm a measurement
    # landed after track() / flush_spool().
    #
    # Returns the server's row verbatim: {"label", "count", "next", "calls":
    # [...], "note"}. +next+ is a ready-made URL for the following page (null on
    # the last), keyed on started_server so a walk cannot skip a row that
    # arrives mid-walk.
    #
    #   after: unix seconds; only rows with a later started_server come back.
    #     Omit for the first page.
    #   limit: rows per page, clamped server-side to 1-1000 (default 500).
    #
    # Unlike the measurement path this does NOT fail open: the route is per-key,
    # so without one we raise AuthError rather than pretend.
    def my_calls(after: nil, limit: nil)
      require_key("my_calls")
      q = {}
      q["after"] = after.to_i unless after.nil?
      q["limit"] = limit.to_i unless limit.nil?
      path = "/v1/calls/mine"
      path += "?#{URI.encode_www_form(q)}" unless q.empty?
      call(path)
    end

    # THIS key's tier, contribution status and quota. Requires a key.
    #
    # GET /v1/keys/current returns the row verbatim: {"label", "tier",
    # "contributing", "recent_measurements", "required", "window_days",
    # "delayed_by_s", "live", "quota": {...}}. +tier+ is the effective tier
    # derived from your measurements (free / contributor; only paid is
    # operator-assigned), and +quota+ reports the calls window for the gated
    # routes.
    #
    # Unlike the measurement path this does NOT fail open: without a key there
    # is no key to describe, so we raise AuthError.
    def key_status
      require_key("key_status")
      call("/v1/keys/current")
    end

    # --------------------------------------------------------------- spool

    # Send everything waiting on disk. Returns the number accepted.
    #
    # Synchronous and safe to call from a shutdown hook. Never raises. Records
    # the server rejects as invalid are dropped - they will never become valid
    # - and the count is logged.
    def flush_spool(timeout: nil)
      return 0 if !@spool || !@enabled

      records = @spool.take
      return 0 if records.empty?

      sent = 0
      rest = records.dup
      until rest.empty?
        group = rest.shift(MAX_BATCH)
        begin
          # The key is derived from the group itself: a replay after a crash
          # chunks the records identically (the spool preserves the order), so
          # the key is the same and the server dedupes the double write (#30).
          r = call("/v1/calls/complete", method: "POST", body: group,
                                         timeout: timeout || [@timeout, 10.0].max,
                                         idem: Batchwatch.idem_complete(group))
        rescue StandardError => e
          debug("batchwatch: spool could not be sent: #{e}")
          # The group that failed stays put along with the rest.
          @spool.keep(group + rest)
          return sent
        end
        sent += (r || {}).fetch("accepted", 0)
        rejected = (r || {}).fetch("rejected", 0)
        if rejected && rejected > 0
          debug("batchwatch: #{rejected} spooled measurements were rejected and dropped")
        end
      end
      @spool.keep([])
      debug("batchwatch: #{sent} spooled measurements sent")
      sent
    end

    # Called from the background thread AFTER a successful call - so we know the
    # network is up right now, and we avoid hammering a server that is not
    # answering anyway.
    def maybe_flush_spool
      return unless @spool

      now = monotonic
      @spool_lock.synchronize do
        return if now - @spool_last < SPOOL_INTERVAL_S

        @spool_last = now
      end
      flush_spool
    rescue StandardError => e
      debug("batchwatch: spool drain failed: #{e}")
    end

    # Store a COMPLETED measurement that could not be delivered.
    def spool_measurement(body)
      if @spool
        @spool.append(body)
      else
        debug("batchwatch: the measurement was lost (no spool)")
      end
    end

    private

    # Fail loudly if there is no key. The read routes are per-key - without one
    # there is nothing to read, and a silent empty answer would be misread as
    # "no contributions".
    def require_key(action)
      return if @token

      raise AuthError,
            "batchwatch: #{action} requires a key - set token: ... or " \
            "$BATCHWATCH_TOKEN"
    end

    def monotonic
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end

    def debug(msg)
      @logger&.debug(msg)
    end
  end

  # Handle for one measurement in flight. Returned by track().
  class Tracking
    attr_reader :id

    def initialize(bw, provider, model, mode, requests, input_tokens, endpoint)
      @bw = bw
      @body = { "provider" => provider, "model" => model, "mode" => mode,
                "requests" => requests, "endpoint" => endpoint }
      @input_tokens = input_tokens
      @id = nil
      @t0 = Time.now
      @finished = false
      @lock = Mutex.new
      @id_ready = false
      @id_cond = ConditionVariable.new
    end

    def finished?
      @lock.synchronize { @finished }
    end

    def start
      body = @body.dup
      body["input_tokens"] = @input_tokens
      body["started_at"] = Batchwatch.iso(@t0)

      start_body = Batchwatch.sanitize(body)
      @bw.in_background do
        begin
          r = @bw.call("/v1/calls", method: "POST", body: start_body,
                                    idem: Batchwatch.idem_start(start_body))
          @lock.synchronize do
            @id = r && r["id"]
            @id_ready = true
            @id_cond.broadcast
          end
          @bw.maybe_flush_spool if r
        rescue StandardError
          @lock.synchronize do
            @id_ready = true
            @id_cond.broadcast
          end
          raise
        end
      end
    end

    # Update the token count when it is only known after submission.
    def started(input_tokens: nil)
      @input_tokens = input_tokens unless input_tokens.nil?
    end

    # Close the measurement.
    #
    # output_tokens stays nil when you do not know it. It is never defaulted to
    # zero: zero is a measurement, absence is not, and the server prices them
    # differently on purpose.
    def done(output_tokens: nil, status: "completed", ttfb_ms: nil)
      @lock.synchronize do
        return if @finished

        @finished = true
      end
      ended = Time.now

      # The outcome measurement (#101): the latest advice for THIS model,
      # attached to the completion. No advice -> empty hash -> the fields are
      # omitted entirely.
      advice = Batchwatch.outcome_fields(@bw.get_advice(@body["model"]))

      @bw.in_background do
        # Wait briefly for the id to land from the start call.
        wait_for_id
        id = @lock.synchronize { @id }

        full = @body.dup
        full.merge!("input_tokens" => @input_tokens,
                    "output_tokens" => output_tokens, "status" => status,
                    "started_at" => Batchwatch.iso(@t0),
                    "ended_at" => Batchwatch.iso(ended))
        full["ttfb_ms"] = ttfb_ms unless ttfb_ms.nil?
        full.merge!(advice)

        if id
          begin
            @bw.call("/v1/calls/#{id}", method: "PATCH", body: Batchwatch.sanitize(
              { "status" => status, "output_tokens" => output_tokens,
                "ttfb_ms" => ttfb_ms, "ended_at" => Batchwatch.iso(ended) }.merge(advice)
            ))
            next
          rescue StandardError
            # The server already has the start. A spooled resend can therefore
            # produce a duplicate if the PATCH reached the server anyway -
            # chosen on purpose: a duplicate can be seen in the dataset, a lost
            # measurement cannot.
            @bw.spool_measurement(Batchwatch.sanitize(full))
            next
          end
        end

        # The start call never reached the server. Send the whole measurement
        # in one go instead of losing it. The key is derived from the
        # measurement, so a later spool replay of exactly this record carries
        # the SAME key and is deduped (#30).
        cleaned = Batchwatch.sanitize(full)
        begin
          @bw.call("/v1/calls/complete", method: "POST", body: cleaned,
                                         idem: Batchwatch.idem_complete([cleaned]))
        rescue StandardError
          @bw.spool_measurement(cleaned)
        end
      end
    end

    # Record the job as not-completed. An unfinished wait is not a wait.
    def failed(status: "failed")
      done(status: status)
    end

    private

    def wait_for_id
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + ID_WAIT_S
      @lock.synchronize do
        until @id_ready
          rest = deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
          break if rest <= 0

          @id_cond.wait(@lock, rest)
        end
      end
    end
  end

  @default = nil
  @default_lock = Mutex.new

  # Shortcut that uses a shared default client, to get started quickly.
  def self.track(model, **kw, &blk)
    @default_lock.synchronize { @default ||= Client.new }
    @default.track(model, **kw, &blk)
  end
end
