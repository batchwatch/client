package batchwatch

// Reading your own contributions and key status from the client.
//
// Both routes are per-key: they carry the caller's Bearer token, and without a
// key there is nothing to read. So - like a subscription, and unlike the
// measurement path - they do NOT fail open: they return a clear error rather
// than an empty answer a caller would misread as "no contributions".
//
// The response shapes here are the documented server contract (GET
// /v1/calls/mine, GET /v1/keys/current). The client returns the server's row
// untouched; nothing is renamed.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestMyCallsGetsThePathAndReturnsTheRowVerbatim(t *testing.T) {
	s := startFakeServer(t)
	s.replies["/v1/calls/mine"] = map[string]any{
		"label": "prod-pipeline",
		"count": 1,
		"next":  nil,
		"calls": []any{
			map[string]any{
				"id": "c_684f85eb12f34bf3b365", "mode": "batch",
				"provider": "anthropic", "model": "claude-haiku-4-5",
				"status": "completed", "duration_s": 2460, "excluded": false,
			},
		},
		"note": "Everything we hold that came from this key.",
	}
	bw := New(Options{BaseURL: s.URL, Token: "tk_test", Timeout: 2 * time.Second, SpoolDisabled: true})

	r, err := bw.MyCalls(context.Background(), 0, 0)
	if err != nil {
		t.Fatalf("MyCalls returned an error: %v", err)
	}
	// The row comes back untouched - keys are not renamed.
	if r["count"] != 1.0 {
		t.Fatalf("count = %v, want 1", r["count"])
	}
	if r["next"] != nil {
		t.Fatalf("next = %v, want nil", r["next"])
	}
	calls, ok := r["calls"].([]any)
	if !ok || len(calls) != 1 {
		t.Fatalf("calls was %T with %d entries, want one", r["calls"], len(calls))
	}
	first := calls[0].(map[string]any)
	if first["model"] != "claude-haiku-4-5" {
		t.Fatalf("calls[0].model = %v, want claude-haiku-4-5", first["model"])
	}

	got := s.callsTo("/v1/calls/mine", "GET")
	if len(got) != 1 {
		t.Fatalf("expected exactly one GET /v1/calls/mine, got %d", len(got))
	}
	if got[0].Path != "/v1/calls/mine" { // no query when both are unset
		t.Fatalf("path = %q, want /v1/calls/mine with no query", got[0].Path)
	}
	if auth := got[0].Headers.Get("authorization"); auth != "Bearer tk_test" {
		t.Fatalf("authorization = %q, want Bearer tk_test", auth)
	}
}

func TestMyCallsPassesAfterAndLimitAsQuery(t *testing.T) {
	s := startFakeServer(t)
	s.replies["/v1/calls/mine"] = map[string]any{"count": 0, "next": nil, "calls": []any{}}
	bw := New(Options{BaseURL: s.URL, Token: "tk_test", Timeout: 2 * time.Second, SpoolDisabled: true})

	if _, err := bw.MyCalls(context.Background(), 1787666964, 100); err != nil {
		t.Fatalf("MyCalls returned an error: %v", err)
	}

	path := s.callsTo("/v1/calls/mine", "GET").last().Path
	if !strings.Contains(path, "after=1787666964") {
		t.Fatalf("after was not forwarded: %s", path)
	}
	if !strings.Contains(path, "limit=100") {
		t.Fatalf("limit was not forwarded: %s", path)
	}
}

func TestKeyStatusGetsThePathAndReturnsTheRowVerbatim(t *testing.T) {
	s := startFakeServer(t)
	s.replies["/v1/keys/current"] = map[string]any{
		"label": "prod-pipeline", "tier": "contributor",
		"contributing": true, "recent_measurements": 7, "required": 5,
		"window_days": 7, "delayed_by_s": 300, "live": false,
		"quota": map[string]any{
			"calls_used": 0, "calls_limit": 10000,
			"calls_left": 10000, "window": "7 days",
		},
	}
	bw := New(Options{BaseURL: s.URL, Token: "tk_test", Timeout: 2 * time.Second, SpoolDisabled: true})

	r, err := bw.KeyStatus(context.Background())
	if err != nil {
		t.Fatalf("KeyStatus returned an error: %v", err)
	}
	if r["tier"] != "contributor" {
		t.Fatalf("tier = %v, want contributor", r["tier"])
	}
	if r["contributing"] != true {
		t.Fatalf("contributing = %v, want true", r["contributing"])
	}
	quota, ok := r["quota"].(map[string]any)
	if !ok {
		t.Fatalf("quota was %T, not an object", r["quota"])
	}
	if quota["calls_left"] != 10000.0 {
		t.Fatalf("quota.calls_left = %v, want 10000", quota["calls_left"])
	}

	got := s.callsTo("/v1/keys/current", "GET")
	if len(got) != 1 {
		t.Fatalf("expected exactly one GET /v1/keys/current, got %d", len(got))
	}
	if auth := got[0].Headers.Get("authorization"); auth != "Bearer tk_test" {
		t.Fatalf("authorization = %q, want Bearer tk_test", auth)
	}
}

func TestReadOwnWithoutATokenBothErrorAndDoNotCall(t *testing.T) {
	// No silent empty answer: without a key there is nothing to read.
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true}) // no token
	if bw.Token != "" {
		t.Fatalf("expected no token, got %q", bw.Token)
	}

	var authErr *BatchwatchAuthError

	if _, err := bw.MyCalls(context.Background(), 0, 0); !errors.As(err, &authErr) {
		t.Fatalf("MyCalls without a token = %v, want *BatchwatchAuthError", err)
	}
	if _, err := bw.KeyStatus(context.Background()); !errors.As(err, &authErr) {
		t.Fatalf("KeyStatus without a token = %v, want *BatchwatchAuthError", err)
	}

	// The error fell before any network call.
	if got := s.allCalls(); len(got) != 0 {
		t.Fatalf("expected no network calls, got %d", len(got))
	}
}
