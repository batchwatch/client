# frozen_string_literal: true

# The spool: measurements are not lost because the network was down.
#
# It is exactly when things are struggling that the measurement is interesting,
# so that is also exactly where a client without a spool loses what you would
# have wanted to know.
require_relative "test_helper"

class TestSpool < Minitest::Test
  include CleanEnv

  def lines(path)
    return [] unless File.exist?(path)

    File.readlines(path).reject { |l| l.strip.empty? }.map { |l| JSON.parse(l) }
  end

  def test_the_measurement_lands_on_disk_when_the_server_is_down
    Dir.mktmpdir("bw-test") do |dir|
      path = File.join(dir, "spool.jsonl")
      bw = Batchwatch::Client.new(base_url: closed_port, token: "tk_test",
                                  timeout: 0.5, spool: path)
      bw.track("gpt-5.6-sol", input_tokens: 9720) { |t| t.done(output_tokens: 4519) }
      assert bw.flush(timeout: 5.0)

      records = lines(path)
      assert_equal 1, records.length
      p = records[0]
      # The whole measurement must be there - otherwise /v1/calls/complete
      # cannot accept it later.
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

  def test_the_spooled_records_are_sent_later
    Dir.mktmpdir("bw-test") do |dir|
      path = File.join(dir, "spool.jsonl")

      down = Batchwatch::Client.new(base_url: closed_port, token: "tk_test",
                                    timeout: 0.5, spool: path)
      3.times do
        down.track("gpt-5.6-sol", input_tokens: 100) { |t| t.done(output_tokens: 40) }
      end
      assert down.flush(timeout: 5.0)
      assert_equal 3, lines(path).length

      server = FakeServer.new
      begin
        up = Batchwatch::Client.new(base_url: server.url, token: "tk_test",
                                    timeout: 2.0, spool: path)
        assert_equal 3, up.flush_spool

        calls = server.calls_to("/v1/calls/complete", "POST")
        assert_equal 1, calls.length
        assert_kind_of Array, calls[0][:body]
        assert_equal 3, calls[0][:body].length
        assert_equal "Bearer tk_test", calls[0][:headers]["authorization"]
        # The file - and the pending file - must be gone afterwards.
        refute File.exist?(path)
        refute File.exist?("#{path}.pending")
      ensure
        server.close
      end
    end
  end

  def test_a_failed_send_loses_nothing
    # If we still cannot reach the server, the records must stay put.
    Dir.mktmpdir("bw-test") do |dir|
      path = File.join(dir, "spool.jsonl")
      s = Batchwatch::Spool.new(path)
      s.append("model" => "m", "input_tokens" => 1)
      s.append("model" => "m", "input_tokens" => 2)

      bw = Batchwatch::Client.new(base_url: closed_port, token: "tk_test",
                                  timeout: 0.5, spool: path)
      assert_equal 0, bw.flush_spool
      assert_equal 2, lines("#{path}.pending").length

      # ... and the next attempt takes them along again.
      assert_equal 2, Batchwatch::Spool.new(path).size
    end
  end

  def test_without_a_token_nothing_is_spooled
    # /v1/calls/complete requires a key. A file we can never send is not data
    # safety, it is a disk leak - so we leave it be.
    Dir.mktmpdir("bw-test") do |dir|
      path = File.join(dir, "spool.jsonl")
      bw = Batchwatch::Client.new(base_url: closed_port, timeout: 0.5, spool: path)
      assert_nil bw.spool
      bw.track("gpt-5.6-sol", input_tokens: 10) { |t| t.done(output_tokens: 5) }
      assert bw.flush(timeout: 5.0)
      refute File.exist?(path)
    end
  end

  def test_the_spool_can_be_turned_off
    bw = Batchwatch::Client.new(base_url: closed_port, token: "tk_test",
                                timeout: 0.5, spool: nil)
    assert_nil bw.spool
    assert_equal 0, bw.flush_spool
  end

  def test_the_spool_has_a_cap
    # A week-long outage must not fill the user's disk.
    Dir.mktmpdir("bw-test") do |dir|
      path = File.join(dir, "spool.jsonl")
      s = Batchwatch::Spool.new(path, max_bytes: 100)
      assert_equal true, s.append("model" => "m" * 150)
      assert_equal false, s.append("model" => "another one")
      assert_equal 1, lines(path).length
    end
  end

  def test_a_half_line_after_a_crash_does_not_cost_the_rest
    Dir.mktmpdir("bw-test") do |dir|
      path = File.join(dir, "spool.jsonl")
      s = Batchwatch::Spool.new(path)
      s.append("model" => "a")
      File.open(path, "a") { |f| f.write('{"model": "b", "inp') } # crash mid-write
      s.append("model" => "c")
      records = s.take
      assert_equal %w[a c], records.map { |p| p["model"] }
    end
  end

  def test_it_drains_itself_when_the_network_comes_back
    # The user who never calls flush_spool must also get his data out. We try
    # right after a successful call - because then we KNOW the network is up.
    Dir.mktmpdir("bw-test") do |dir|
      path = File.join(dir, "spool.jsonl")
      s = Batchwatch::Spool.new(path)
      s.append("provider" => "openai", "model" => "gpt-5.6-sol", "mode" => "batch",
               "input_tokens" => 100, "output_tokens" => nil, "status" => "completed",
               "started_at" => "2026-08-25T10:00:00Z",
               "ended_at" => "2026-08-25T10:04:00Z")

      server = FakeServer.new
      begin
        bw = Batchwatch::Client.new(base_url: server.url, token: "tk_test",
                                    timeout: 2.0, spool: path)
        bw.track("gpt-5.6-sol", input_tokens: 10) { |t| t.done(output_tokens: 5) }
        assert bw.flush(timeout: 5.0)

        refute_empty server.calls_to("/v1/calls/complete", "POST"),
                     "the spool did not drain itself"
        refute File.exist?(path)
      ensure
        server.close
      end
    end
  end

  def test_concurrent_completions_do_not_lose_measurements
    # Regression test on a bug that was there.
    #
    # Three track() completions at once gave two lines in the spool: each
    # background thread found the end of the file and wrote, and that is not
    # atomic. Here 40 run concurrently - without the lock in Spool the test
    # fails.
    Dir.mktmpdir("bw-test") do |dir|
      path = File.join(dir, "spool.jsonl")
      s = Batchwatch::Spool.new(path)
      n = 40
      ready = Queue.new
      start = Thread::ConditionVariable.new
      lock = Mutex.new
      go = false

      threads = (0...n).map do |i|
        Thread.new do
          lock.synchronize do
            ready << true
            start.wait(lock) until go
          end
          s.append("model" => "gpt-5.6-sol", "input_tokens" => i)
        end
      end
      n.times { ready.pop } # wait until all threads are ready
      lock.synchronize do
        go = true
        start.broadcast
      end
      threads.each(&:join)

      records = lines(path)
      assert_equal n, records.length
      assert_equal (0...n).to_a, records.map { |p| p["input_tokens"] }.sort
    end
  end
end
