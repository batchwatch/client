package batchwatch

// Verdict-accuracy (#101): the advice we gave is attached to the later
// completion.
//
// So the server can later show "our p90 held X% of the time", the client must
// remember what it recommended - and attach it to the completion of the SAME
// job. The correlation is a documented approximation: last-advice-per-model.
//
// No new PII: only the model, the timings we already send, and the numbers we
// got back from the server ourselves. With no advice we attach nothing - and
// certainly not an invented zero.

import (
	"context"
	"testing"
	"time"
)

func adviceReply() map[string]any {
	return map[string]any{
		"verdict": "run_batch", "p50_s": 1234.0, "p90_s": 5678.0, "p95_s": 9000.0,
	}
}

func lastBody(t *testing.T, s *fakeServer, prefix, method string) map[string]any {
	t.Helper()
	calls := s.callsTo(prefix, method)
	if len(calls) == 0 {
		t.Fatalf("no completion captured at %s %s - the test proves nothing", method, prefix)
	}
	body, ok := calls.last().Body.(map[string]any)
	if !ok {
		t.Fatalf("completion body was %T, not an object", calls.last().Body)
	}
	return body
}

func TestCompletionCarriesAdviceAfterShouldBatch(t *testing.T) {
	s := startFakeServer(t)
	s.replies["/v1/should-i-batch"] = adviceReply()
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})

	if !bw.ShouldBatch(context.Background(), "gpt-5.6-sol", Advice{MaxWait: "15m"}) {
		t.Fatal("expected ShouldBatch to advise batch")
	}

	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(9720)})
	tr.Done(DoneOpts{OutputTokens: Int(4519)})
	bw.Flush()

	body := lastBody(t, s, "/v1/calls/c_", "PATCH")
	if body["acted_verdict"] != true {
		t.Fatalf("acted_verdict = %v, want true", body["acted_verdict"])
	}
	if body["deadline_s"] != 900.0 {
		t.Fatalf("deadline_s = %v, want 900", body["deadline_s"])
	}
	if body["quoted_p90_s"] != 5678.0 {
		t.Fatalf("quoted_p90_s = %v, want 5678", body["quoted_p90_s"])
	}
	if body["quoted_p50_s"] != 1234.0 {
		t.Fatalf("quoted_p50_s = %v, want 1234", body["quoted_p50_s"])
	}
}

func TestCompletionWithoutPriorAdviceCarriesNothing(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})

	// No ShouldBatch for this model first.
	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(9720)})
	tr.Done(DoneOpts{OutputTokens: Int(4519)})
	bw.Flush()

	body := lastBody(t, s, "/v1/calls/c_", "PATCH")
	for _, f := range []string{"acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"} {
		if _, ok := body[f]; ok {
			t.Fatalf("attached %s with no advice", f)
		}
	}
}

func TestAdviceIsPerModel(t *testing.T) {
	s := startFakeServer(t)
	s.replies["/v1/should-i-batch"] = adviceReply()
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})

	bw.ShouldBatch(context.Background(), "gpt-5.6-sol", Advice{MaxWait: "15m"})

	// Complete a DIFFERENT model - it has no advice.
	tr := bw.Track("claude-4-haiku", TrackOpts{InputTokens: Int(100)})
	tr.Done(DoneOpts{OutputTokens: Int(50)})
	bw.Flush()

	body := lastBody(t, s, "/v1/calls/c_", "PATCH")
	if _, ok := body["acted_verdict"]; ok {
		t.Fatal("advice leaked across models")
	}
}

func TestRunSyncGivesActedVerdictFalse(t *testing.T) {
	s := startFakeServer(t)
	s.replies["/v1/should-i-batch"] = map[string]any{
		"verdict": "run_sync", "p50_s": 12.0, "p90_s": 34.0,
	}
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})

	if bw.ShouldBatch(context.Background(), "gpt-5.6-sol", Advice{MaxWait: "5m"}) {
		t.Fatal("expected ShouldBatch to advise sync")
	}

	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(10)})
	tr.Done(DoneOpts{OutputTokens: Int(5)})
	bw.Flush()

	body := lastBody(t, s, "/v1/calls/c_", "PATCH")
	if body["acted_verdict"] != false {
		t.Fatalf("acted_verdict = %v, want false", body["acted_verdict"])
	}
	if body["deadline_s"] != 300.0 {
		t.Fatalf("deadline_s = %v, want 300", body["deadline_s"])
	}
	if body["quoted_p90_s"] != 34.0 {
		t.Fatalf("quoted_p90_s = %v, want 34", body["quoted_p90_s"])
	}
}

func TestMissingPercentileIsDroppedNotInvented(t *testing.T) {
	s := startFakeServer(t)
	s.replies["/v1/should-i-batch"] = map[string]any{"verdict": "run_batch", "p50_s": 7.0}
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})

	bw.ShouldBatch(context.Background(), "gpt-5.6-sol", Advice{MaxWait: "15m"})
	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(9720)})
	tr.Done(DoneOpts{OutputTokens: Int(4519)})
	bw.Flush()

	body := lastBody(t, s, "/v1/calls/c_", "PATCH")
	if body["acted_verdict"] != true {
		t.Fatalf("acted_verdict = %v, want true", body["acted_verdict"])
	}
	if body["quoted_p50_s"] != 7.0 {
		t.Fatalf("quoted_p50_s = %v, want 7", body["quoted_p50_s"])
	}
	if _, ok := body["quoted_p90_s"]; ok {
		t.Fatal("invented a missing p90")
	}
}

func TestSecondsReadsUnitsElseNil(t *testing.T) {
	cases := []struct {
		in   string
		want any
	}{
		{"15m", 900.0}, {"1h", 3600.0}, {"30s", 30.0}, {"2d", 172800.0},
		{"45", 45.0}, {"", nil}, {"gibberish", nil},
	}
	for _, c := range cases {
		if got := seconds(c.in); got != c.want {
			t.Fatalf("seconds(%q) = %v, want %v", c.in, got, c.want)
		}
	}
}

func TestAdviceFieldsAreAllowlisted(t *testing.T) {
	for _, f := range []string{"acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"} {
		if !AllowedFields[f] {
			t.Fatalf("%s is not on the allowlist - Scrub would strip it", f)
		}
	}
}
