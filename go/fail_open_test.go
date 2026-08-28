package batchwatch

// The most important requirement: a batchwatch outage must never stop the
// user's job.
//
// The tests run against a port nobody listens on, and against a socket that
// listens but never answers. Neither may be noticeable to the caller -
// neither as an error nor as a wait that matters.

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestTrackDoesNotFailWhenServerIsGone(t *testing.T) {
	bw := New(Options{BaseURL: closedPort(t), Timeout: 500 * time.Millisecond, SpoolDisabled: true})
	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(10)})
	result := 2 + 2
	tr.Done(DoneOpts{OutputTokens: Int(5)})
	bw.Flush()
	if result != 4 {
		t.Fatalf("caller's own work was disturbed: got %d", result)
	}
}

func TestTrackDoesNotBlockWhenServerHangs(t *testing.T) {
	bh := startBlackHole(t)
	bw := New(Options{BaseURL: bh.URL, Timeout: 500 * time.Millisecond, SpoolDisabled: true})

	t0 := time.Now()
	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(10)})
	tr.Done(DoneOpts{OutputTokens: Int(5)})
	elapsed := time.Since(t0)

	// Track()+Done() are synchronous and must cost nothing: all network I/O
	// is on background goroutines.
	if elapsed > 200*time.Millisecond {
		t.Fatalf("Track()+Done() took %v on a hung server - it blocked the caller", elapsed)
	}
	bw.Flush()
}

func TestCallersOwnErrorEscapesMeasure(t *testing.T) {
	bw := New(Options{BaseURL: closedPort(t), Timeout: 500 * time.Millisecond, SpoolDisabled: true})
	sentinel := errors.New("the caller's own error")
	err := bw.Measure("gpt-5.6-sol", TrackOpts{InputTokens: Int(10)}, func(tr *Tracking) error {
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("Measure swallowed the caller's error: got %v", err)
	}
	bw.Flush()
}

func TestShouldBatchReturnsCallerFallback(t *testing.T) {
	bw := New(Options{BaseURL: closedPort(t), Timeout: 500 * time.Millisecond, SpoolDisabled: true})
	ctx := context.Background()
	if bw.ShouldBatch(ctx, "gpt-5.6-sol", Advice{MaxWait: "15m"}) {
		t.Fatal("default fallback should be false when we cannot answer")
	}
	if !bw.ShouldBatch(ctx, "gpt-5.6-sol", Advice{MaxWait: "15m", Fallback: true}) {
		t.Fatal("caller's Fallback=true was not returned")
	}
}

func TestShouldBatchHoldsTimeoutWhenServerHangs(t *testing.T) {
	bh := startBlackHole(t)
	bw := New(Options{BaseURL: bh.URL, Timeout: 500 * time.Millisecond, SpoolDisabled: true})

	t0 := time.Now()
	got := bw.ShouldBatch(context.Background(), "gpt-5.6-sol", Advice{})
	elapsed := time.Since(t0)

	if got {
		t.Fatal("hung server should give the fallback (false)")
	}
	// It is the one awaited call, so it does wait - but only up to the
	// timeout, never the whole hang.
	if elapsed > 3*time.Second {
		t.Fatalf("ShouldBatch waited %v on a dead server", elapsed)
	}
}

func TestAdviceAndWaitNowReturnNil(t *testing.T) {
	bw := New(Options{BaseURL: closedPort(t), Timeout: 500 * time.Millisecond, SpoolDisabled: true})
	ctx := context.Background()
	if r := bw.AdviceResult(ctx, "gpt-5.6-sol", Advice{}); r != nil {
		t.Fatalf("AdviceResult should be nil on a dead server, got %v", r)
	}
	if r := bw.WaitNow(ctx, "gpt-5.6-sol", "", ""); r != nil {
		t.Fatalf("WaitNow should be nil on a dead server, got %v", r)
	}
}

func Test500FromALiveServerIsAlsoSwallowed(t *testing.T) {
	s := startFakeServer(t)
	s.replies["/v1"] = map[string]any{"error": "boom"}
	s.status["/v1"] = 500

	bw := New(Options{BaseURL: s.URL, Timeout: time.Second, SpoolDisabled: true})
	if bw.ShouldBatch(context.Background(), "gpt-5.6-sol", Advice{}) {
		t.Fatal("a 500 should give the fallback, not true")
	}
	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(10)})
	tr.Done(DoneOpts{OutputTokens: Int(5)})
	bw.Flush() // must not panic or hang
}

func TestDisabledSendsNothing(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Enabled: boolPtr(false), SpoolDisabled: true})
	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(10)})
	tr.Done(DoneOpts{OutputTokens: Int(5)})
	bw.Flush()
	if n := len(s.allCalls()); n != 0 {
		t.Fatalf("disabled client sent %d requests, expected 0", n)
	}
}

// TestPositiveControlServerIsOtherwiseCalled is the guard that gives every
// test above its teeth: a client that never sent anything would also pass them
// all. This proves the fake server DOES see the calls under a normal run.
func TestPositiveControlServerIsOtherwiseCalled(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(10)})
	tr.Done(DoneOpts{OutputTokens: Int(5)})
	bw.Flush()

	if len(s.callsTo("/v1/calls", "POST")) == 0 {
		t.Fatal("no POST /v1/calls reached the server")
	}
	if len(s.callsTo("/v1/calls/c_", "PATCH")) == 0 {
		t.Fatal("no PATCH /v1/calls/c_... reached the server")
	}
}
