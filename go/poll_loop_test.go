package batchwatch

// The poll loop (#179): backoff, jitter, a rate-limit floor, p50 cadence.
//
// The client owns the wait so the caller does not rewrite the same sleep/backoff
// loop everyone else does. Result() polls with exponential backoff and jitter,
// never faster than a rate-limit floor, never slower than a ceiling, and seeds
// the first interval from the model's own measured p50 when batchwatch can tell
// us one.
//
// These tests pin the SCHEDULE with a fake clock, a fake sleep and a fake rng -
// no real sleeps at all - so the poll count for an N-minute job is deterministic
// and asserted. Expiry is proven a distinct terminal state; the fail-open path
// polls on the fixed schedule when the p50 is unreadable.

import (
	"errors"
	"testing"
	"time"
)

// steppingBatch turns terminal after a fixed number of POLLS. Unlike wall-clock
// completion it completes on the Nth look, so with a fake clock we can say "the
// batch finishes after 6 polls" and count exactly how many requests a real
// provider would have seen. It carries Status()+Cancel() for the default hooks.
type steppingBatch struct {
	fb *fakeBatch
}

func newSteppingBatch(doneAfter int, finalStatus string) *steppingBatch {
	return &steppingBatch{fb: newFakeBatch(doneAfter, finalStatus)}
}

// poll counts a look then reads the default status.
func (b *steppingBatch) poll(handle any) bool { return b.fb.countingPoll(b.fb) }

// jobWiredTo builds a job on the fake clock/sleep/rng and the stepping batch.
// rng defaults to 1.0 - full jitter draws the TOP of the window, i.e. the
// un-jittered interval - so a schedule test is not fighting randomness.
func jobWiredTo(bw *Batchwatch, batch *steppingBatch, clock *fakeClock, extra JobOpts) *BatchJob {
	extra.Clock = clock.now
	extra.Sleep = clock.sleep
	if extra.Rng == nil {
		extra.Rng = func() float64 { return 1.0 }
	}
	extra.Poll = batch.poll
	extra.Cancel = func(any) { batch.fb.Cancel() }
	extra.DisableP50Cadence = true
	if extra.PollJitter == nil {
		extra.PollJitter = FloatP(0)
	}
	job := bw.Batch("gpt-5.6-sol", extra)
	job.Submit(func() any { return batch.fb })
	return job
}

func eqFloats(a, b []float64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// ------------------------------------------------------------------ backoff shape

func TestTheIntervalBacksOffExponentiallyFromTheBase(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	clock := &fakeClock{}
	batch := newSteppingBatch(6, "completed") // completes on the 6th poll
	job := jobWiredTo(bw, batch, clock, JobOpts{
		PollBase: 10.0, PollFloor: 1.0, PollCeiling: 100.0, PollBackoff: 2.0,
	})
	if _, err := job.Result(); err != nil {
		t.Fatalf("Result error: %v", err)
	}

	// 5 misses before the 6th poll succeeds -> 5 sleeps, doubling and clamped.
	want := []float64{10.0, 20.0, 40.0, 80.0, 100.0}
	if got := clock.recorded(); !eqFloats(got, want) {
		t.Fatalf("sleeps = %v, want %v", got, want)
	}
	if job.PollCount() != 6 {
		t.Fatalf("PollCount = %d, want 6", job.PollCount())
	}
}

func TestTheFloorIsARateLimitGuardNeverPollsFaster(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	clock := &fakeClock{}
	batch := newSteppingBatch(4, "completed")
	// Ask for a 0.2s base against a 5s floor: the floor must win.
	job := jobWiredTo(bw, batch, clock, JobOpts{
		PollBase: 0.2, PollFloor: 5.0, PollCeiling: 300.0, PollBackoff: 2.0,
	})
	if _, err := job.Result(); err != nil {
		t.Fatalf("Result error: %v", err)
	}

	sleeps := clock.recorded()
	for _, s := range sleeps {
		if s < 5.0 {
			t.Fatalf("polled faster than the floor: %v", sleeps)
		}
	}
	if sleeps[0] != 5.0 {
		t.Fatalf("base below the floor was not clamped up: %v", sleeps)
	}
}

func TestTheCeilingBoundsALongWaitSoTheRateDoesNotRunAway(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	clock := &fakeClock{}
	batch := newSteppingBatch(8, "completed")
	job := jobWiredTo(bw, batch, clock, JobOpts{
		PollBase: 10.0, PollFloor: 1.0, PollCeiling: 40.0, PollBackoff: 2.0,
	})
	if _, err := job.Result(); err != nil {
		t.Fatalf("Result error: %v", err)
	}

	sleeps := clock.recorded()
	for _, s := range sleeps {
		if s > 40.0 {
			t.Fatalf("interval blew past the ceiling: %v", sleeps)
		}
	}
	if sleeps[len(sleeps)-1] != 40.0 {
		t.Fatalf("once at the ceiling it should stay there: %v", sleeps)
	}
}

func TestThePollCountForALongJobIsBoundedAndAsserted(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	clock := &fakeClock{}
	// A batch that never completes on its own; a deadline ends the wait.
	batch := newSteppingBatch(1000000000, "completed")
	job := jobWiredTo(bw, batch, clock, JobOpts{
		Deadline: "24h", OnDeadline: func() any { return "SYNC" },
		PollBase: 30.0, PollFloor: 5.0, PollCeiling: 900.0, PollBackoff: 2.0,
	})
	if _, err := job.Result(); err != nil {
		t.Fatalf("Result error: %v", err)
	}

	// 24h at a 900s (15min) ceiling is at most ~96 polls, not 86,400.
	if job.PollCount() >= 120 {
		t.Fatalf("poll count %d is rate-limit territory", job.PollCount())
	}
	if !job.FellBack() {
		t.Fatal("the deadline should have ended the wait")
	}
}

// --------------------------------------------------------------------- jitter

func TestFullJitterSpreadsTheIntervalAcrossItsWindow(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})

	clockLo := &fakeClock{}
	batchLo := newSteppingBatch(2, "completed")
	jobLo := jobWiredTo(bw, batchLo, clockLo, JobOpts{
		Rng: func() float64 { return 0.0 },
		PollBase: 20.0, PollFloor: 1.0, PollCeiling: 300.0, PollJitter: FloatP(0.5),
	})
	if _, err := jobLo.Result(); err != nil {
		t.Fatalf("Result error: %v", err)
	}

	clockHi := &fakeClock{}
	batchHi := newSteppingBatch(2, "completed")
	jobHi := jobWiredTo(bw, batchHi, clockHi, JobOpts{
		Rng: func() float64 { return 1.0 },
		PollBase: 20.0, PollFloor: 1.0, PollCeiling: 300.0, PollJitter: FloatP(0.5),
	})
	if _, err := jobHi.Result(); err != nil {
		t.Fatalf("Result error: %v", err)
	}

	// base 20, jitter 0.5 -> window [10, 20]. rng 0 -> 10, rng 1 -> 20.
	lo := clockLo.recorded()
	hi := clockHi.recorded()
	if lo[0] != 10.0 {
		t.Fatalf("rng=0 sleep = %v, want 10", lo[0])
	}
	if hi[0] != 20.0 {
		t.Fatalf("rng=1 sleep = %v, want 20", hi[0])
	}
	if !(lo[0] < hi[0]) {
		t.Fatal("jitter did not spread the tick")
	}
}

func TestNoJitterGivesTheExactInterval(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	clock := &fakeClock{}
	batch := newSteppingBatch(3, "completed")
	job := jobWiredTo(bw, batch, clock, JobOpts{
		PollBase: 7.0, PollFloor: 1.0, PollCeiling: 300.0, PollBackoff: 3.0,
	})
	if _, err := job.Result(); err != nil {
		t.Fatalf("Result error: %v", err)
	}
	want := []float64{7.0, 21.0}
	if got := clock.recorded(); !eqFloats(got, want) {
		t.Fatalf("sleeps = %v, want %v", got, want)
	}
}

// ------------------------------------------------------------------ p50 cadence

func TestCadenceIsSeededFromTheMeasuredP50(t *testing.T) {
	s := startFakeServer(t)
	s.replies["/v1/wait"] = map[string]any{"p50_s": 2400.0}
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	clock := &fakeClock{}
	batch := newSteppingBatch(2, "completed")
	job := bw.Batch("gpt-5.6-sol", JobOpts{
		Clock: clock.now, Sleep: clock.sleep, Rng: func() float64 { return 1.0 },
		Poll:     batch.poll,
		PollBase: 5.0, PollFloor: 5.0, PollCeiling: 3600.0, PollJitter: FloatP(0),
		// p50 seeding ON (the default): do NOT disable it.
	})
	job.Submit(func() any { return batch.fb })
	if _, err := job.Result(); err != nil {
		t.Fatalf("Result error: %v", err)
	}

	// pollP50Fraction is 0.5 -> first interval 1200s, not the 5s base.
	sleeps := clock.recorded()
	if sleeps[0] != 1200.0 {
		t.Fatalf("first sleep = %v, want 1200 (cadence ignored the p50)", sleeps[0])
	}
}

func TestNoMeasurementFallsBackToTheFixedBase(t *testing.T) {
	s := startFakeServer(t)
	// WaitNow returns nil for insufficient_data.
	s.replies["/v1/wait"] = map[string]any{"verdict": "insufficient_data"}
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	clock := &fakeClock{}
	batch := newSteppingBatch(2, "completed")
	job := bw.Batch("gpt-5.6-sol", JobOpts{
		Clock: clock.now, Sleep: clock.sleep, Rng: func() float64 { return 1.0 },
		Poll:     batch.poll,
		PollBase: 8.0, PollFloor: 5.0, PollCeiling: 300.0, PollJitter: FloatP(0),
	})
	job.Submit(func() any { return batch.fb })
	if _, err := job.Result(); err != nil {
		t.Fatalf("Result error: %v", err)
	}

	sleeps := clock.recorded()
	if sleeps[0] != 8.0 {
		t.Fatalf("no-data path did not use the fixed base: %v", sleeps)
	}
}

func TestFailOpenUnreachableBatchwatchStillPollsOnTheFallback(t *testing.T) {
	// base_url points nowhere -> WaitNow returns nil -> fixed base.
	dead := closedPort(t)
	bw := New(Options{BaseURL: dead, Timeout: 300 * time.Millisecond, SpoolDisabled: true})
	clock := &fakeClock{}
	batch := newSteppingBatch(3, "completed")
	job := bw.Batch("gpt-5.6-sol", JobOpts{
		Clock: clock.now, Sleep: clock.sleep, Rng: func() float64 { return 1.0 },
		Poll:     batch.poll,
		PollBase: 12.0, PollFloor: 5.0, PollCeiling: 300.0, PollBackoff: 2.0,
		PollJitter: FloatP(0),
	})
	job.Submit(func() any { return batch.fb })
	result, err := job.Result()
	if err != nil {
		t.Fatalf("Result error: %v", err)
	}

	if result != batch.fb {
		t.Fatal("the poll loop stopped when p50 was unreadable")
	}
	want := []float64{12.0, 24.0}
	if got := clock.recorded(); !eqFloats(got, want) {
		t.Fatalf("did not poll on the fallback schedule: %v", got)
	}
}

// ------------------------------------------------------------------ expiry

func TestExpiryIsADistinctTerminalStateNotATimeout(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	clock := &fakeClock{}
	batch := newSteppingBatch(1, "expired")
	job := bw.Batch("gpt-5.6-sol", JobOpts{
		Clock: clock.now, Sleep: clock.sleep,
		OnDeadline: func() any { return "SYNC" },
		Poll:       batch.poll, DisableP50Cadence: true,
	})
	job.Submit(func() any { return batch.fb })

	state, err := job.PollOnce()
	if err != nil {
		t.Fatalf("PollOnce error: %v", err)
	}
	if state != PollExpired {
		t.Fatalf("expiry read as %s, want PollExpired", state)
	}
	if !job.Expired() {
		t.Fatal("Expired flag not set")
	}

	// And through Result(): an expired batch falls back (still needs an answer),
	// but the expiry flag is set so the caller can tell it from a plain timeout.
	result, err := job.Result()
	if err != nil {
		t.Fatalf("Result error: %v", err)
	}
	if result != "SYNC" {
		t.Fatalf("result = %v, want SYNC", result)
	}
	if !job.Expired() {
		t.Fatal("expiry flag lost after Result()")
	}
}

func TestAFailedBatchIsNotFlaggedExpired(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	clock := &fakeClock{}
	batch := newSteppingBatch(1, "failed")
	job := bw.Batch("gpt-5.6-sol", JobOpts{
		Clock: clock.now, Sleep: clock.sleep,
		OnDeadline: func() any { return "SYNC" },
		Poll:       batch.poll, DisableP50Cadence: true,
	})
	job.Submit(func() any { return batch.fb })

	state, err := job.PollOnce()
	if err != nil {
		t.Fatalf("PollOnce error: %v", err)
	}
	if state != PollFailed {
		t.Fatalf("state = %s, want PollFailed", state)
	}
	if job.Expired() {
		t.Fatal("a plain failure was mislabelled as expiry")
	}
}

// --------------------------------------------------------- non-blocking variant

func TestPollOnceDrivesTheLoopWithoutAGoroutine(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	clock := &fakeClock{}
	batch := newSteppingBatch(3, "completed")
	job := jobWiredTo(bw, batch, clock, JobOpts{
		PollBase: 10.0, PollFloor: 1.0, PollCeiling: 300.0, PollBackoff: 2.0,
	})

	var seen []PollState
	var intervals []float64
	for i := 0; i < 5; i++ {
		state, err := job.PollOnce()
		if err != nil {
			t.Fatalf("PollOnce error: %v", err)
		}
		seen = append(seen, state)
		if state != PollRunning {
			break
		}
		intervals = append(intervals, job.NextInterval())
	}

	wantSeen := []PollState{PollRunning, PollRunning, PollDone}
	if len(seen) != len(wantSeen) {
		t.Fatalf("states = %v, want %v", seen, wantSeen)
	}
	for i := range wantSeen {
		if seen[i] != wantSeen[i] {
			t.Fatalf("states = %v, want %v", seen, wantSeen)
		}
	}
	// next_interval backed off between the two RUNNING steps, and NO real sleep
	// happened - the driver owns the waiting.
	wantIntervals := []float64{20.0, 40.0}
	if !eqFloats(intervals, wantIntervals) {
		t.Fatalf("intervals = %v, want %v", intervals, wantIntervals)
	}
	if len(clock.recorded()) != 0 {
		t.Fatal("PollOnce slept - it must never block")
	}
	result, err := job.Result()
	if err != nil {
		t.Fatalf("Result error: %v", err)
	}
	if result != batch.fb {
		t.Fatalf("Result = %v, want the completed handle", result)
	}
}

func TestPollOnceBeforeSubmitIsALoudError(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	job := bw.Batch("gpt-5.6-sol", JobOpts{OnDeadline: func() any { return "X" }})
	_, err := job.PollOnce()
	var jobErr *BatchJobError
	if !errors.As(err, &jobErr) {
		t.Fatalf("PollOnce before Submit = %v, want *BatchJobError", err)
	}
}
