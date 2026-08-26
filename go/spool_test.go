package batchwatch

// The spool: measurements do not get lost because the network was down.
//
// It is precisely when the network is struggling that a measurement is
// interesting, so that is precisely where a client without a spool loses what
// it would otherwise have known.

import (
	"context"
	"os"
	"sort"
	"sync"
	"testing"
	"time"
)

func TestMeasurementLandsOnDiskWhenServerIsDown(t *testing.T) {
	path := tempSpool(t)
	bw := New(Options{
		BaseURL: closedPort(t), Token: "tk_test",
		Timeout: 500 * time.Millisecond, Spool: path,
	})
	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(9720)})
	tr.Done(DoneOpts{OutputTokens: Int(4519)})
	bw.Flush()

	recs := lines(t, path)
	if len(recs) != 1 {
		t.Fatalf("expected 1 spooled record, got %d", len(recs))
	}
	p := recs[0]
	// The whole measurement must be there - otherwise /v1/calls/complete
	// cannot accept it later.
	assertEq(t, p["model"], "gpt-5.6-sol")
	assertEq(t, p["provider"], "openai")
	assertEq(t, p["mode"], "batch")
	assertNum(t, p["input_tokens"], 9720)
	assertNum(t, p["output_tokens"], 4519)
	assertEq(t, p["status"], "completed")
	if s, _ := p["started_at"].(string); len(s) == 0 || s[len(s)-1] != 'Z' {
		t.Fatalf("started_at should be a Z-terminated ISO string, got %v", p["started_at"])
	}
	if s, _ := p["ended_at"].(string); len(s) == 0 || s[len(s)-1] != 'Z' {
		t.Fatalf("ended_at should be a Z-terminated ISO string, got %v", p["ended_at"])
	}
}

func TestSpooledIsSentLater(t *testing.T) {
	path := tempSpool(t)
	down := New(Options{
		BaseURL: closedPort(t), Token: "tk_test",
		Timeout: 500 * time.Millisecond, Spool: path,
	})
	for i := 0; i < 3; i++ {
		tr := down.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(100)})
		tr.Done(DoneOpts{OutputTokens: Int(40)})
	}
	down.Flush()
	if n := len(lines(t, path)); n != 3 {
		t.Fatalf("expected 3 records spooled, got %d", n)
	}

	s := startFakeServer(t)
	up := New(Options{
		BaseURL: s.URL, Token: "tk_test",
		Timeout: 2 * time.Second, Spool: path,
	})
	if n := up.FlushSpool(context.Background(), 0); n != 3 {
		t.Fatalf("FlushSpool should report 3 accepted, got %d", n)
	}

	complete := s.callsTo("/v1/calls/complete", "POST")
	if len(complete) != 1 {
		t.Fatalf("expected exactly one bulk POST, got %d", len(complete))
	}
	arr, ok := complete[0].Body.([]any)
	if !ok || len(arr) != 3 {
		t.Fatalf("bulk POST body should be a 3-element array, got %v", complete[0].Body)
	}
	if got := complete[0].Headers.Get("authorization"); got != "Bearer tk_test" {
		t.Fatalf("bulk POST should carry the token, got %q", got)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("spool file should be gone after a full flush")
	}
	if _, err := os.Stat(path + ".pending"); !os.IsNotExist(err) {
		t.Fatal("pending file should be gone after a full flush")
	}
}

func TestFailedSendLosesNothing(t *testing.T) {
	path := tempSpool(t)
	sp := NewSpool(path)
	sp.Append(Record{"model": "m", "input_tokens": 1})
	sp.Append(Record{"model": "m", "input_tokens": 2})

	bw := New(Options{
		BaseURL: closedPort(t), Token: "tk_test",
		Timeout: 500 * time.Millisecond, Spool: path,
	})
	if n := bw.FlushSpool(context.Background(), 0); n != 0 {
		t.Fatalf("a failed flush should accept 0, got %d", n)
	}
	if n := len(lines(t, path+".pending")); n != 2 {
		t.Fatalf("the two records should be held in .pending, got %d", n)
	}
	// ... and the next attempt takes them along again.
	if n := NewSpool(path).Size(); n != 2 {
		t.Fatalf("Size() should still see 2, got %d", n)
	}
}

func TestWithoutTokenThereIsNoSpool(t *testing.T) {
	// /v1/calls/complete requires a key. A file we can never send is not
	// data safety, it is a disk leak - so we leave it.
	path := tempSpool(t)
	bw := New(Options{BaseURL: closedPort(t), Timeout: 500 * time.Millisecond, Spool: path})
	if bw.Spool != nil {
		t.Fatal("no token means no spool")
	}
	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(10)})
	tr.Done(DoneOpts{OutputTokens: Int(5)})
	bw.Flush()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("no spool file should have been written without a token")
	}
}

func TestSpoolCanBeTurnedOff(t *testing.T) {
	bw := New(Options{
		BaseURL: closedPort(t), Token: "tk_test",
		Timeout: 500 * time.Millisecond, SpoolDisabled: true,
	})
	if bw.Spool != nil {
		t.Fatal("SpoolDisabled should leave Spool nil")
	}
	if n := bw.FlushSpool(context.Background(), 0); n != 0 {
		t.Fatalf("FlushSpool with no spool should be 0, got %d", n)
	}
}

func TestSpoolHasACap(t *testing.T) {
	// A week of outage must not fill the user's disk.
	path := tempSpool(t)
	sp := NewSpool(path)
	sp.MaxBytes = 100
	if ok := sp.Append(Record{"model": repeat("m", 150)}); !ok {
		t.Fatal("first (large) append should still land - the cap is checked before, not after")
	}
	if ok := sp.Append(Record{"model": "one more"}); ok {
		t.Fatal("append past the cap should be refused")
	}
	if n := len(lines(t, path)); n != 1 {
		t.Fatalf("only the first record should be on disk, got %d", n)
	}
}

func TestHalfLineAfterCrashDoesNotCostTheRest(t *testing.T) {
	path := tempSpool(t)
	sp := NewSpool(path)
	sp.Append(Record{"model": "a"})

	// Simulate a crash mid-write: append a partial line by hand.
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	f.WriteString(`{"model": "b", "inp`)
	f.Close()

	sp.Append(Record{"model": "c"})
	recs := sp.Take()
	var models []string
	for _, r := range recs {
		models = append(models, r["model"].(string))
	}
	// The half line "b" is skipped; "a" and "c" survive.
	if len(models) != 2 || models[0] != "a" || models[1] != "c" {
		t.Fatalf("expected [a c] after a mid-write crash, got %v", models)
	}
}

func TestConcurrentFinishesDoNotLoseMeasurements(t *testing.T) {
	// The same regression the Python client had: "find the end of the file,
	// write" is not atomic. Here the write is guarded by a mutex and a single
	// os.Write, but the test must catch it if someone later breaks that.
	path := tempSpool(t)
	sp := NewSpool(path)
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			sp.Append(Record{"model": "gpt-5.6-sol", "input_tokens": i})
		}(i)
	}
	wg.Wait()

	recs := lines(t, path)
	if len(recs) != 40 {
		t.Fatalf("expected all 40 concurrent appends to survive, got %d", len(recs))
	}
	got := make([]int, 0, 40)
	for _, r := range recs {
		got = append(got, int(r["input_tokens"].(float64)))
	}
	sort.Ints(got)
	for i := 0; i < 40; i++ {
		if got[i] != i {
			t.Fatalf("a measurement was lost or duplicated: index %d = %d", i, got[i])
		}
	}
}

func TestDrainsItselfWhenNetworkReturns(t *testing.T) {
	// The user who never calls FlushSpool must also get their data out. We
	// try right after a successful call - because then we KNOW the network is
	// up.
	path := tempSpool(t)
	sp := NewSpool(path)
	sp.Append(Record{
		"provider": "openai", "model": "gpt-5.6-sol", "mode": "batch",
		"input_tokens": 100, "output_tokens": nil, "status": "completed",
		"started_at": "2026-08-25T10:00:00Z", "ended_at": "2026-08-25T10:04:00Z",
	})

	s := startFakeServer(t)
	bw := New(Options{
		BaseURL: s.URL, Token: "tk_test",
		Timeout: 2 * time.Second, Spool: path,
	})
	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(10)})
	tr.Done(DoneOpts{OutputTokens: Int(5)})
	bw.Flush()

	// The self-drain runs inside the start call's background goroutine, which
	// itself fires more background work; Flush waits for the ones registered
	// at Flush time, so poll for the observable side effect.
	if !waitFor(func() bool {
		return len(s.callsTo("/v1/calls/complete", "POST")) > 0
	}, 3*time.Second) {
		t.Fatal("the spool did not drain itself after a successful call")
	}
	if !waitFor(func() bool {
		_, err := os.Stat(path)
		return os.IsNotExist(err)
	}, 3*time.Second) {
		t.Fatal("the spool file should be gone after a self-drain")
	}
}

// ------------------------------------------------------------------ helpers

func assertEq(t *testing.T, got any, want any) {
	t.Helper()
	if got != want {
		t.Fatalf("got %v (%T), want %v", got, got, want)
	}
}

func assertNum(t *testing.T, got any, want float64) {
	t.Helper()
	f, ok := got.(float64)
	if !ok {
		t.Fatalf("expected a number, got %v (%T)", got, got)
	}
	if f != want {
		t.Fatalf("got %v, want %v", f, want)
	}
}

func repeat(s string, n int) string {
	out := make([]byte, 0, len(s)*n)
	for i := 0; i < n; i++ {
		out = append(out, s...)
	}
	return string(out)
}
