# frozen_string_literal: true

# The poll loop (#179): backoff, jitter, a rate-limit floor, p50 cadence.
#
# The client owns the wait so the caller does not rewrite the same sleep/backoff
# loop everyone else does. result polls with exponential backoff and jitter,
# never faster than a rate-limit floor, never slower than a ceiling, and seeds
# the first interval from the model's own measured p50 when batchwatch can tell
# us one.
#
# These tests pin the SCHEDULE with a fake clock, a fake sleep and a fake rng -
# no real sleeps at all - so the poll count for an N-minute job is deterministic
# and asserted. The cadence, the no-data fallback and the fail-open path each
# get their own test, and expiry is proven a distinct terminal state.
require_relative "test_helper"

class TestPollLoop < Minitest::Test
  include CleanEnv

  # A monotonic clock we advance ourselves. sleep moves it forward.
  #
  # The job reads time only through now and sleep (its clock:/sleep: seams), so a
  # test that owns both owns the whole schedule with no real time passing.
  class FakeClock
    attr_reader :sleeps

    def initialize
      @t = 0.0
      @sleeps = [] # every interval the loop actually slept
    end

    def now
      @t
    end

    def sleep(s)
      @sleeps << s
      @t += s
    end
  end

  # A handle that turns terminal after a fixed number of POLLS. Unlike wall-clock
  # completion, it completes on the Nth *look*, so with a fake clock we can say
  # "the batch finishes after 6 polls" and count exactly how many requests a real
  # provider would have seen.
  class SteppingBatch
    attr_reader :cancelled

    def initialize(done_after:, final_status: "completed")
      @id = "batch_test_poll"
      @polls = 0
      @done_after = done_after
      @final = final_status
      @cancelled = false
    end

    def status
      return "cancelled" if @cancelled

      @polls >= @done_after ? @final : "in_progress"
    end

    def poll
      @polls += 1
      Batchwatch.default_poll(self)
    end

    def cancel
      @cancelled = true
    end
  end

  # A job wired to the fake clock/sleep/rng and the stepping batch.
  #
  # rng defaults to 1.0 - full jitter draws the TOP of the window, i.e. the
  # un-jittered interval - so a schedule test is not fighting randomness. A
  # separate test drives rng to prove the jitter window itself.
  def make_job(server, batch, clock, rng: -> { 1.0 }, **kw)
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    defaults = { clock: -> { clock.now }, sleep: ->(s) { clock.sleep(s) }, rng: rng,
                 poll: ->(_h) { batch.poll }, cancel: ->(_h) { batch.cancel },
                 use_p50_cadence: false }
    defaults.merge!(kw)
    job = bw.batch("gpt-5.6-sol", **defaults)
    job.submit(-> { batch })
    [bw, job]
  end

  # ------------------------------------------------------------------ backoff shape

  def test_the_interval_backs_off_exponentially_from_the_base
    server = FakeServer.new
    clock = FakeClock.new
    batch = SteppingBatch.new(done_after: 6)   # completes on the 6th poll
    _bw, job = make_job(server, batch, clock,
                        poll_base: 10.0, poll_floor: 1.0, poll_ceiling: 100.0,
                        poll_backoff: 2.0, poll_jitter: 0.0)
    job.result

    # 5 misses before the 6th poll succeeds -> 5 sleeps, doubling and clamped.
    assert_equal [10.0, 20.0, 40.0, 80.0, 100.0], clock.sleeps
    assert_equal 6, job.poll_count
  ensure
    server&.close
  end

  def test_the_floor_is_a_rate_limit_guard_never_polls_faster
    server = FakeServer.new
    clock = FakeClock.new
    batch = SteppingBatch.new(done_after: 4)
    # Ask for a 0.2s base against a 5s floor: the floor must win.
    _bw, job = make_job(server, batch, clock,
                        poll_base: 0.2, poll_floor: 5.0, poll_ceiling: 300.0,
                        poll_backoff: 2.0, poll_jitter: 0.0)
    job.result

    assert clock.sleeps.min >= 5.0, "polled faster than the floor: #{clock.sleeps}"
    assert_equal 5.0, clock.sleeps[0], "base below the floor was not clamped up"
  ensure
    server&.close
  end

  def test_the_ceiling_bounds_a_long_wait_so_the_rate_does_not_run_away
    server = FakeServer.new
    clock = FakeClock.new
    batch = SteppingBatch.new(done_after: 8)
    _bw, job = make_job(server, batch, clock,
                        poll_base: 10.0, poll_floor: 1.0, poll_ceiling: 40.0,
                        poll_backoff: 2.0, poll_jitter: 0.0)
    job.result

    assert clock.sleeps.max <= 40.0, "interval blew past the ceiling: #{clock.sleeps}"
    # Once it reaches the ceiling it stays there.
    assert_equal 40.0, clock.sleeps.last
  ensure
    server&.close
  end

  def test_the_poll_count_for_a_long_job_is_bounded_and_asserted
    # The poll count is the number that gets someone rate-limited, so it is
    # bounded and asserted. Over a 24h wait, backoff keeps it small.
    server = FakeServer.new
    clock = FakeClock.new
    # A batch that never completes on its own; a deadline ends the wait.
    batch = SteppingBatch.new(done_after: 10**9)
    _bw, job = make_job(server, batch, clock,
                        deadline: "24h", on_deadline: -> { "SYNC" },
                        poll_base: 30.0, poll_floor: 5.0, poll_ceiling: 900.0,
                        poll_backoff: 2.0, poll_jitter: 0.0)
    job.result

    # 24h at a 900s (15min) ceiling is at most ~96 polls, not 86,400.
    assert job.poll_count < 120, "poll count #{job.poll_count} is rate-limit territory"
    assert_equal true, job.fell_back, "the deadline should have ended the wait"
  ensure
    server&.close
  end

  # --------------------------------------------------------------------- jitter

  def test_full_jitter_spreads_the_interval_across_its_window
    # Jitter draws the actual sleep from [(1-j)*interval, interval], so a fleet
    # that all submitted at once does not stampede on the same tick. rng=0 -> the
    # bottom of the window, rng=1 -> the top.
    server = FakeServer.new
    clock_lo = FakeClock.new
    batch_lo = SteppingBatch.new(done_after: 2)
    _bw, job_lo = make_job(server, batch_lo, clock_lo, rng: -> { 0.0 },
                           poll_base: 20.0, poll_floor: 1.0, poll_ceiling: 300.0,
                           poll_jitter: 0.5)
    job_lo.result

    clock_hi = FakeClock.new
    batch_hi = SteppingBatch.new(done_after: 2)
    _bw2, job_hi = make_job(server, batch_hi, clock_hi, rng: -> { 1.0 },
                            poll_base: 20.0, poll_floor: 1.0, poll_ceiling: 300.0,
                            poll_jitter: 0.5)
    job_hi.result

    # base 20, jitter 0.5 -> window [10, 20]. rng 0 -> 10, rng 1 -> 20.
    assert_equal 10.0, clock_lo.sleeps[0]
    assert_equal 20.0, clock_hi.sleeps[0]
    assert clock_lo.sleeps[0] < clock_hi.sleeps[0], "jitter did not spread the tick"
  ensure
    server&.close
  end

  def test_no_jitter_gives_the_exact_interval
    # jitter=0 is a fixed schedule - the un-jittered interval, exactly. This is
    # what makes the backoff tests above deterministic.
    server = FakeServer.new
    clock = FakeClock.new
    batch = SteppingBatch.new(done_after: 3)
    _bw, job = make_job(server, batch, clock, poll_base: 7.0, poll_floor: 1.0,
                        poll_ceiling: 300.0, poll_backoff: 3.0, poll_jitter: 0.0)
    job.result
    assert_equal [7.0, 21.0], clock.sleeps
  ensure
    server&.close
  end

  # ------------------------------------------------------------------ p50 cadence

  def test_cadence_is_seeded_from_the_measured_p50
    # With a measured p50 we do not poll every few seconds - the first interval
    # is a fraction of the p50. A 2400s (40min) median seeds a patient first poll.
    server = FakeServer.new(responses: { "/v1/wait" => { "p50_s" => 2400.0 } })
    clock = FakeClock.new
    batch = SteppingBatch.new(done_after: 2)
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    job = bw.batch("gpt-5.6-sol", clock: -> { clock.now }, sleep: ->(s) { clock.sleep(s) },
                   rng: -> { 1.0 }, poll: ->(_h) { batch.poll },
                   poll_base: 5.0, poll_floor: 5.0, poll_ceiling: 3600.0,
                   poll_jitter: 0.0, use_p50_cadence: true)
    job.submit(-> { batch })
    job.result

    # POLL_P50_FRACTION is 0.5 -> first interval 1200s, not the 5s base.
    assert_equal 1200.0, clock.sleeps[0]
    assert clock.sleeps[0] > 5.0, "cadence ignored the measured p50"
  ensure
    server&.close
  end

  def test_no_measurement_falls_back_to_the_fixed_base
    # The no-data path: with no p50 the first interval is the fixed base, NOT a
    # guess. The server answers /v1/wait with insufficient_data -> nil.
    server = FakeServer.new(responses: { "/v1/wait" => { "verdict" => "insufficient_data" } })
    clock = FakeClock.new
    batch = SteppingBatch.new(done_after: 2)
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    job = bw.batch("gpt-5.6-sol", clock: -> { clock.now }, sleep: ->(s) { clock.sleep(s) },
                   rng: -> { 1.0 }, poll: ->(_h) { batch.poll },
                   poll_base: 8.0, poll_floor: 5.0, poll_ceiling: 300.0,
                   poll_jitter: 0.0, use_p50_cadence: true)
    job.submit(-> { batch })
    job.result

    assert_equal 8.0, clock.sleeps[0], "no-data path did not use the fixed base: #{clock.sleeps}"
  ensure
    server&.close
  end

  def test_fail_open_unreachable_batchwatch_still_polls_on_the_fallback
    # If batchwatch is unreachable we cannot read p50, and polling must CONTINUE
    # on the fallback schedule rather than stopping. We point the p50 read at a
    # dead port; the loop must complete on the fixed base.
    clock = FakeClock.new
    batch = SteppingBatch.new(done_after: 3)
    # base_url points nowhere -> wait_now returns nil -> fixed base.
    bw = Batchwatch::Client.new(base_url: closed_port, timeout: 0.3)
    job = bw.batch("gpt-5.6-sol", clock: -> { clock.now }, sleep: ->(s) { clock.sleep(s) },
                   rng: -> { 1.0 }, poll: ->(_h) { batch.poll },
                   poll_base: 12.0, poll_floor: 5.0, poll_ceiling: 300.0,
                   poll_backoff: 2.0, poll_jitter: 0.0, use_p50_cadence: true)
    job.submit(-> { batch })
    result = job.result

    assert_same batch, result, "the poll loop stopped when p50 was unreadable"
    assert_equal [12.0, 24.0], clock.sleeps, "did not poll on the fallback schedule: #{clock.sleeps}"
  end

  # ------------------------------------------------------------------ expiry

  def test_expiry_is_a_distinct_terminal_state_not_a_timeout
    # The 24h expiry is terminal and DISTINCT - never silently a timeout. A batch
    # that reaches 'expired' surfaces job.expired and poll_once reports
    # PollState::EXPIRED, not FAILED and not RUNNING-till-deadline.
    server = FakeServer.new
    clock = FakeClock.new
    batch = SteppingBatch.new(done_after: 1, final_status: "expired")
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    job = bw.batch("gpt-5.6-sol", clock: -> { clock.now }, sleep: ->(s) { clock.sleep(s) },
                   on_deadline: -> { "SYNC" }, poll: ->(_h) { batch.poll },
                   use_p50_cadence: false)
    job.submit(-> { batch })

    state = job.poll_once
    assert_equal Batchwatch::PollState::EXPIRED, state, "expiry read as #{state}"
    assert_equal true, job.expired

    # And through result: an expired batch falls back (still needs an answer),
    # but the expiry flag is set so the caller can tell it from a plain timeout.
    result = job.result
    assert_equal "SYNC", result
    assert_equal true, job.expired, "expiry flag lost after result"
  ensure
    server&.close
  end

  def test_a_failed_batch_is_not_flagged_expired
    # The discriminator: a failed (not expired) batch must NOT set the expiry
    # flag, or the two states collapse and the 'queue was slow' signal is lost.
    server = FakeServer.new
    clock = FakeClock.new
    batch = SteppingBatch.new(done_after: 1, final_status: "failed")
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    job = bw.batch("gpt-5.6-sol", clock: -> { clock.now }, sleep: ->(s) { clock.sleep(s) },
                   on_deadline: -> { "SYNC" }, poll: ->(_h) { batch.poll },
                   use_p50_cadence: false)
    job.submit(-> { batch })

    assert_equal Batchwatch::PollState::FAILED, job.poll_once
    assert_equal false, job.expired, "a plain failure was mislabelled as expiry"
  ensure
    server&.close
  end

  # --------------------------------------------------------- non-blocking variant

  def test_poll_once_drives_the_loop_without_a_thread
    # The non-blocking variant: an async/worker context steps the state machine
    # itself. Each RUNNING step advances next_interval; the terminal step reports
    # DONE and result then hands back the value.
    server = FakeServer.new
    clock = FakeClock.new
    batch = SteppingBatch.new(done_after: 3)
    _bw, job = make_job(server, batch, clock, poll_base: 10.0, poll_floor: 1.0,
                        poll_ceiling: 300.0, poll_backoff: 2.0, poll_jitter: 0.0)

    seen = []
    intervals = []
    5.times do
      state = job.poll_once
      seen << state
      break if state != Batchwatch::PollState::RUNNING

      intervals << job.next_interval
    end

    assert_equal [Batchwatch::PollState::RUNNING, Batchwatch::PollState::RUNNING,
                  Batchwatch::PollState::DONE], seen
    # next_interval backed off between the two RUNNING steps, and NO real sleep
    # happened - the driver owns the waiting.
    assert_equal [20.0, 40.0], intervals
    assert_equal [], clock.sleeps, "poll_once slept - it must never block"
    assert_same batch, job.result
  ensure
    server&.close
  end

  def test_poll_once_before_submit_is_a_loud_error
    # The job path is the caller's job: a poll before a submit is a misuse we say
    # out loud, not a silent RUNNING-forever.
    server = FakeServer.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    job = bw.batch("gpt-5.6-sol", on_deadline: -> { "X" })
    assert_raises(Batchwatch::BatchJobError) { job.poll_once }
  ensure
    server&.close
  end

  # --------------------------------------------------------------- no payload leak

  def test_the_poll_loop_never_sends_the_payload
    # Every new code path keeps the no-content promise. The poll loop reads the
    # handle's status and the p50 route - never the caller's payload.
    server = FakeServer.new(responses: { "/v1/wait" => { "p50_s" => 60.0 } })
    clock = FakeClock.new
    bw = Batchwatch::Client.new(base_url: server.url, timeout: 2.0)
    batch_holder = {}

    create_and_hold = lambda do
      _payload = { "messages" => [{ "role" => "user", "content" => "SECRET-POLL-PROMPT" }] }
      b = SteppingBatch.new(done_after: 2)
      batch_holder[:b] = b
      b
    end

    job = bw.batch("gpt-5.6-sol", clock: -> { clock.now }, sleep: ->(s) { clock.sleep(s) },
                   rng: -> { 1.0 }, poll: ->(_h) { batch_holder[:b].poll },
                   use_p50_cadence: true, poll_jitter: 0.0)
    job.submit(create_and_hold)
    job.result
    assert bw.flush(timeout: 5.0)

    received = server.everything_we_received
    refute_includes received, "SECRET-POLL-PROMPT"
    # Positive control: the model DID go out (on the /v1/wait cadence read), so
    # this is not vacuous.
    assert_includes received, "gpt-5.6-sol"
  ensure
    server&.close
  end
end
