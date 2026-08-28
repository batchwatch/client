# frozen_string_literal: true

# Shared test harness.
#
# The tests run against a REAL HTTP server on loopback, not a stubbed
# Net::HTTP. We test that the client behaves properly on the network - so the
# network should be part of it.
#
# All servers bind to port 0. Port numbers are shared with everything else on
# the machine, and a fixed port would make the tests flaky for reasons that
# have nothing to do with batchwatch.
#
# We roll a small raw HTTP/1.1 server on TCPServer instead of WEBrick, so the
# suite does not depend on anything outside the standard library - exactly like
# the client itself.
require "socket"
require "json"
require "thread"
require "minitest/autorun"

$LOAD_PATH.unshift File.expand_path("../lib", __dir__)
require "batchwatch"

# A batchwatch server that records everything it receives.
class FakeServer
  attr_reader :port, :url

  def initialize(responses: {}, statuses: {})
    @calls = []       # [{method:, path:, headers:, body:}]
    @raw = []         # the raw bytes we received
    @responses = responses  # path prefix -> body
    @statuses = statuses    # path prefix -> status code
    @lock = Mutex.new

    @srv = TCPServer.new("127.0.0.1", 0)
    @port = @srv.addr[1]
    @url = "http://127.0.0.1:#{@port}"
    @stop = false
    @thread = Thread.new { serve_forever }
  end

  def responses
    @responses
  end

  def statuses
    @statuses
  end

  # All calls whose path starts with prefix (and matches method, if given).
  def calls_to(prefix, method = nil)
    @lock.synchronize do
      @calls.select do |k|
        k[:path].start_with?(prefix) && (method.nil? || k[:method] == method)
      end
    end
  end

  def calls
    @lock.synchronize { @calls.dup }
  end

  # Everything: paths, headers and bodies, as one string. For a rough
  # "leak the secret" scan.
  def everything_we_received
    @lock.synchronize do
      parts = []
      @calls.each_with_index do |k, i|
        parts << k[:path]
        parts << JSON.generate(k[:headers])
        parts << @raw[i]
      end
      parts.join("\n")
    end
  end

  def close
    @stop = true
    begin
      @srv.close
    rescue StandardError
      nil
    end
    @thread.join(2)
  end

  private

  def serve_forever
    loop do
      break if @stop

      begin
        client = @srv.accept
      rescue StandardError
        break
      end
      Thread.new(client) { |c| handle(c) }
    end
  end

  def handle(conn)
    line = conn.gets
    return if line.nil?

    method, path, = line.split(" ")
    headers = {}
    while (h = conn.gets) && h != "\r\n" && h != "\n"
      name, _, value = h.partition(":")
      headers[name.strip.downcase] = value.strip
    end
    n = (headers["content-length"] || "0").to_i
    raw = n > 0 ? conn.read(n) : ""
    body = begin
      raw.empty? ? nil : JSON.parse(raw)
    rescue JSON::ParserError
      nil
    end

    @lock.synchronize do
      @calls << { method: method, path: path, headers: headers, body: body }
      @raw << raw
    end

    path_clean = path.split("?").first
    body_out, code = response_for(path_clean, method)
    data = JSON.generate(body_out)
    status_text = code == 201 ? "Created" : "OK"
    conn.write("HTTP/1.1 #{code} #{status_text}\r\n")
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

  def response_for(path, method)
    @responses.each do |prefix, body|
      return [body, @statuses.fetch(prefix, 200)] if path.start_with?(prefix)
    end
    if path.start_with?("/v1/calls/complete")
      last = @lock.synchronize { @calls.last }
      n = last && last[:body].is_a?(Array) ? last[:body].length : 0
      return [{ "accepted" => n, "rejected" => 0, "ids" => [], "errors" => [] }, 201]
    end
    if path == "/v1/calls" && method == "POST"
      return [{ "id" => "c_test0000000000000001", "recorded_at" => 0 }, 201]
    end
    if path.start_with?("/v1/calls/")
      return [{ "id" => path.split("/").last, "duration_s" => 1, "status" => "completed" }, 200]
    end

    [{ "verdict" => "run_batch" }, 200]
  end
end

# Listens, but never answers. To prove that the timeout holds.
#
# A closed port gives "connection refused" immediately and therefore does not
# test the timeout - only the error handling. Here we never accept the
# connection, so the client sits and waits until it gives up on its own.
class BlackHole
  attr_reader :port, :url

  def initialize
    @srv = TCPServer.new("127.0.0.1", 0)
    @port = @srv.addr[1]
    @url = "http://127.0.0.1:#{@port}"
    # We never accept; connections stay in the OS queue.
  end

  def close
    @srv.close
  rescue StandardError
    nil
  end
end

# A port nobody listens on. Gives immediate connection refused.
def closed_port
  s = TCPServer.new("127.0.0.1", 0)
  port = s.addr[1]
  s.close
  "http://127.0.0.1:#{port}"
end

# A temporary directory per test run, cleaned up on its own.
require "tmpdir"

module TmpSpool
  def with_tmp
    Dir.mktmpdir("bw-test") { |d| yield d }
  end
end

# Shared setup: no test may depend on the developer's own environment
# variables, and all of them turn ID_WAIT_S down so we do not wait three
# seconds per completed measurement.
module CleanEnv
  ORIGINAL_ID_WAIT = Batchwatch::ID_WAIT_S

  def setup
    super
    @saved_env = {}
    %w[BATCHWATCH_TOKEN BATCHWATCH_URL BATCHWATCH_TIMEOUT BATCHWATCH_SPOOL].each do |name|
      @saved_env[name] = ENV[name]
      ENV.delete(name)
    end
    # Completion waits for the start call's id. Three seconds is right in
    # production and wasted in a test run - the servers here answer in
    # microseconds, and the ones that never answer are exactly the ones we must
    # not wait for.
    silence_warnings { Batchwatch.const_set(:ID_WAIT_S, 0.5) }
  end

  def teardown
    @saved_env.each { |k, v| v.nil? ? ENV.delete(k) : ENV[k] = v }
    silence_warnings { Batchwatch.const_set(:ID_WAIT_S, ORIGINAL_ID_WAIT) }
    super
  end

  private

  def silence_warnings
    old = $VERBOSE
    $VERBOSE = nil
    yield
  ensure
    $VERBOSE = old
  end
end
