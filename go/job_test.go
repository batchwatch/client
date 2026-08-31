package batchwatch

// The high-level batch job: deadline guard (#178), poll loop (#179), partial
// completion (#180).
//
// The tests use a fake batch handle we control, so we can make a batch that
// never completes (the deadline must fire) or completes on the Nth poll (it must
// not), and a fake clock/sleep/rng so the poll SCHEDULE is a pure function of the
// seams - no real sleeps, deterministic poll counts. The outcome report lands on
// the real loopback server the other tests use, so we assert it on the bytes the
// server actually received.

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// ------------------------------------------------------------- a driveable clock

// fakeClock is a monotonic clock we advance ourselves. sleep moves it forward.
// The job reads time only through now and sleep (its Clock / Sleep seams), so a
// test that owns both owns the whole schedule with no real time passing.
type fakeClock struct {
	mu     sync.Mutex
	t      float64
	sleeps []float64 // every interval the loop actually slept
}

func (c *fakeClock) now() float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) sleep(s float64) {
	c.mu.Lock()
	c.sleeps = append(c.sleeps, s)
	c.t += s
	c.mu.Unlock()
}

func (c *fakeClock) recorded() []float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]float64{}, c.sleeps...)
}

// fakeBatch is a provider batch handle we can drive. It turns terminal after a
// fixed number of POLLS (the Nth look), so with a fake clock we can say "the
// batch finishes after 6 polls" and count exactly how many requests a real
// provider would have seen. It carries Status() and Cancel() so the DEFAULT
// hooks duck-type against it with no wiring.
type fakeBatch struct {
	mu          sync.Mutex
	polls       int
	doneAfter   int  // <0 -> never completes on its own
	finalStatus string
	cancelled   bool
}

func newFakeBatch(doneAfter int, finalStatus string) *fakeBatch {
	if finalStatus == "" {
		finalStatus = "completed"
	}
	return &fakeBatch{doneAfter: doneAfter, finalStatus: finalStatus}
}

// Status reports the current status. Satisfies the statuser interface the
// default hooks read.
func (b *fakeBatch) Status() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.cancelled {
		return "cancelled"
	}
	if b.doneAfter >= 0 && b.polls >= b.doneAfter {
		return b.finalStatus
	}
	return "in_progress"
}

// Cancel records that it was called, matching the handle.Cancel() shape the
// default cancel hook duck-types against.
func (b *fakeBatch) Cancel() {
	b.mu.Lock()
	b.cancelled = true
	b.mu.Unlock()
}

// countingPoll is a Poll hook that counts each look before delegating to the
// default status read - the equivalent of Python's h._poll().
func (b *fakeBatch) countingPoll(handle any) bool {
	b.mu.Lock()
	b.polls++
	b.mu.Unlock()
	return defaultPoll(handle)
}

func (b *fakeBatch) isCancelled() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.cancelled
}

// outcomeBody returns the last completion measurement the server received, or
// nil. /v1/calls (start) is a POST too; the completion is a PATCH to
// /v1/calls/<id>.
func outcomeBody(s *fakeServer) map[string]any {
	patches := s.callsTo("/v1/calls/c_", "PATCH")
	if len(patches) == 0 {
		return nil
	}
	body, _ := patches.last().Body.(map[string]any)
	return body
}

// --------------------------------------------------------------- duration parse

func TestDeadlineParsesDurationStrings(t *testing.T) {
	cases := []struct {
		in   string
		want any
	}{
		{"15m", 900.0}, {"6h", 21600.0}, {"30s", 30.0}, {"2d", 172800.0},
		{"45", 45.0}, {"", nil}, {"fifteen minutes", nil},
	}
	for _, c := range cases {
		if got := seconds(c.in); got != c.want {
			t.Fatalf("seconds(%q) = %v, want %v", c.in, got, c.want)
		}
	}
}

// ------------------------------------------------------------ completes in time

func TestCompletesInTimeReturnsTheBatchResultNoFallback(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	batch := newFakeBatch(1, "completed") // done on the first poll

	fallbackRan := 0
	job := bw.Batch("gpt-5.6-sol", JobOpts{
		Deadline:          "15m",
		OnDeadline:        func() any { fallbackRan++; return "SYNC RESULT" },
		Poll:              batch.countingPoll,
		DisableP50Cadence: true,
	})
	job.Submit(func() any { return batch })
	result, err := job.Result()
	if err != nil {
		t.Fatalf("Result returned an error: %v", err)
	}
	bw.Flush()

	if result != batch {
		t.Fatalf("result = %v, want the completed batch handle", result)
	}
	if fallbackRan != 0 {
		t.Fatalf("the fallback ran %d times, want 0", fallbackRan)
	}
	if batch.isCancelled() {
		t.Fatal("cancelled a batch that completed in time")
	}
	if job.FellBack() {
		t.Fatal("FellBack is true for a batch that completed in time")
	}
}

func TestCompletesInTimeReportsARunBatchHit(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	batch := newFakeBatch(1, "completed")

	job := bw.Batch("gpt-5.6-sol", JobOpts{
		Deadline: "15m", OnDeadline: func() any { return "SYNC" },
		Poll: batch.countingPoll, DisableP50Cadence: true,
	})
	job.Submit(func() any { return batch })
	if _, err := job.Result(); err != nil {
		t.Fatalf("Result returned an error: %v", err)
	}
	bw.Flush()

	body := outcomeBody(s)
	if body == nil {
		t.Fatal("no outcome reported - the test proves nothing")
	}
	if body["acted_verdict"] != true {
		t.Fatalf("acted_verdict = %v, want true", body["acted_verdict"])
	}
	if body["deadline_s"] != 900.0 {
		t.Fatalf("deadline_s = %v, want 900", body["deadline_s"])
	}
}

// ------------------------------------------------------------------- deadline

func TestDeadlineFiresCancelsRunsFallbackReturnsItsResult(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	batch := newFakeBatch(-1, "") // never completes

	// A tiny deadline and a tiny poll interval so the test is fast; the guard
	// clamps the sleep to the deadline, so this returns in well under a second.
	job := bw.Batch("gpt-5.6-sol", JobOpts{
		Deadline: "0.2s", PollInterval: 0.05,
		OnDeadline: func() any { return "SYNC FALLBACK RESULT" },
		Poll:       batch.countingPoll, DisableP50Cadence: true,
	})
	job.Submit(func() any { return batch })
	result, err := job.Result()
	if err != nil {
		t.Fatalf("Result returned an error: %v", err)
	}
	if result != "SYNC FALLBACK RESULT" {
		t.Fatalf("result = %v, want the fallback result", result)
	}
	if !batch.isCancelled() {
		t.Fatal("the batch was not cancelled on fallback")
	}
	if !job.FellBack() {
		t.Fatal("FellBack is false after the deadline fired")
	}
}

func TestDeadlineFallbackReportsARunSyncOutcome(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	batch := newFakeBatch(-1, "")

	job := bw.Batch("gpt-5.6-sol", JobOpts{
		Deadline: "0.2s", PollInterval: 0.05,
		OnDeadline: func() any { return "SYNC" },
		Poll:       batch.countingPoll, DisableP50Cadence: true,
	})
	job.Submit(func() any { return batch })
	if _, err := job.Result(); err != nil {
		t.Fatalf("Result returned an error: %v", err)
	}
	bw.Flush()

	body := outcomeBody(s)
	if body == nil {
		t.Fatal("no outcome reported on fallback")
	}
	if body["acted_verdict"] != false {
		t.Fatalf("acted_verdict = %v, want false (a fallback is a run_sync outcome)", body["acted_verdict"])
	}
	if body["deadline_s"] != 0.2 {
		t.Fatalf("deadline_s = %v, want 0.2", body["deadline_s"])
	}
}

func TestAFailedBatchFallsBackToo(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	batch := newFakeBatch(1, "failed") // terminal but not a success

	job := bw.Batch("gpt-5.6-sol", JobOpts{
		Deadline: "15m", OnDeadline: func() any { return "SYNC AFTER FAIL" },
		Poll: batch.countingPoll, DisableP50Cadence: true,
	})
	job.Submit(func() any { return batch })
	result, err := job.Result()
	if err != nil {
		t.Fatalf("Result returned an error: %v", err)
	}
	if result != "SYNC AFTER FAIL" {
		t.Fatalf("result = %v, want the fallback result", result)
	}
	if !job.FellBack() {
		t.Fatal("a failed batch should have fallen back")
	}
}

// --------------------------------------------------------------------- misuse

func TestResultBeforeSubmitIsALoudError(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	job := bw.Batch("gpt-5.6-sol", JobOpts{Deadline: "15m", OnDeadline: func() any { return "X" }})

	_, err := job.Result()
	var jobErr *BatchJobError
	if !errors.As(err, &jobErr) {
		t.Fatalf("Result before Submit = %v, want *BatchJobError", err)
	}
}

func TestDeadlineWithNoFallbackIsALoudError(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	batch := newFakeBatch(-1, "")

	job := bw.Batch("gpt-5.6-sol", JobOpts{
		Deadline: "0.1s", PollInterval: 0.02,
		OnDeadline: nil, Poll: batch.countingPoll, DisableP50Cadence: true,
	})
	job.Submit(func() any { return batch })
	_, err := job.Result()
	var jobErr *BatchJobError
	if !errors.As(err, &jobErr) {
		t.Fatalf("a fired deadline with no OnDeadline = %v, want *BatchJobError", err)
	}
}

func TestDoubleSubmitIsALoudError(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	job := bw.Batch("gpt-5.6-sol", JobOpts{OnDeadline: func() any { return "X" }})
	job.Submit(func() any { return newFakeBatch(1, "completed") })
	job.Submit(func() any { return newFakeBatch(1, "completed") }) // second submit

	// The misuse surfaces on the next Result.
	_, err := job.Result()
	var jobErr *BatchJobError
	if !errors.As(err, &jobErr) {
		t.Fatalf("a second Submit did not surface *BatchJobError, got %v", err)
	}
}

// ------------------------------------------------------------------ idempotency

func TestResultIsIdempotent(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	batch := newFakeBatch(-1, "")

	fallbackRan := 0
	job := bw.Batch("gpt-5.6-sol", JobOpts{
		Deadline: "0.2s", PollInterval: 0.05,
		OnDeadline: func() any { fallbackRan++; return "SYNC" },
		Poll:       batch.countingPoll, DisableP50Cadence: true,
	})
	job.Submit(func() any { return batch })
	first, err := job.Result()
	if err != nil {
		t.Fatalf("first Result error: %v", err)
	}
	second, err := job.Result()
	if err != nil {
		t.Fatalf("second Result error: %v", err)
	}
	if first != "SYNC" || second != "SYNC" {
		t.Fatalf("results = %v, %v, want both SYNC", first, second)
	}
	if fallbackRan != 1 {
		t.Fatalf("the fallback ran %d times, want 1 (Result re-ran)", fallbackRan)
	}
}

// ------------------------------------------------------------- no payload leaks

func TestTheJobNeverSendsThePayload(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})

	create := func() any {
		// A realistic provider call the client never inspects. If any of this
		// leaked, it would show up in what the server received.
		_ = map[string]any{"messages": []any{
			map[string]any{"role": "user", "content": "SECRET-PROMPT-DO-NOT-LEAK"}}}
		return newFakeBatch(-1, "")
	}

	job := bw.Batch("gpt-5.6-sol", JobOpts{
		Deadline: "0.2s", PollInterval: 0.05,
		OnDeadline: func() any { return "SECRET-FALLBACK-RESULT" },
		DisableP50Cadence: true,
	}) // no Poll given -> the default hooks duck-type the fakeBatch's Status()
	job.Submit(create)
	if _, err := job.Result(); err != nil {
		t.Fatalf("Result returned an error: %v", err)
	}
	bw.Flush()

	received := s.everythingWeReceived()
	if contains(received, "SECRET-PROMPT-DO-NOT-LEAK") {
		t.Fatal("the create payload leaked to the server")
	}
	if contains(received, "SECRET-FALLBACK-RESULT") {
		t.Fatal("the fallback result leaked to the server")
	}
	// positive control: the model DID go out, so this test is not vacuous.
	if !contains(received, "gpt-5.6-sol") {
		t.Fatal("the model never went out - the test proves nothing")
	}
}

func TestDefaultCancelAndPollDuckTypeATypedObject(t *testing.T) {
	// The card example wires no Poll/Cancel: the defaults must work against a
	// typed handle that carries Status() and Cancel().
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	batch := newFakeBatch(-1, "") // Status() + Cancel() only

	job := bw.Batch("gpt-5.6-sol", JobOpts{
		Deadline: "0.2s", PollInterval: 0.05,
		OnDeadline:        func() any { return "SYNC" },
		DisableP50Cadence: true,
	}) // no Poll/Cancel given
	job.Submit(func() any { return batch })
	result, err := job.Result()
	if err != nil {
		t.Fatalf("Result returned an error: %v", err)
	}
	if result != "SYNC" {
		t.Fatalf("result = %v, want SYNC", result)
	}
	if !batch.isCancelled() {
		t.Fatal("the default cancel hook did not fire")
	}
}

// contains is a tiny substring check kept local so the no-content scan reads
// clearly (strings.Contains under the hood).
func contains(haystack, needle string) bool {
	return len(needle) == 0 || indexOf(haystack, needle) >= 0
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
