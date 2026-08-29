package batchwatch

// The idempotency key on submission (#30).
//
// What is tested: the dataset does not count the same job twice because a
// client dies and replays its spool.
//
// The server dedups on an Idempotency-Key. The guard works ONLY if the replay
// carries the SAME key as the first attempt. A fresh key per send would give
// two different keys -> no dedup -> the bug is not fixed. So: (a) the key is
// set on the write, and (b) it is the SAME when the record is sent again from
// the spool.

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

func TestStartCallCarriesIdempotencyKey(t *testing.T) {
	fs := startFakeServer(t)
	bw := New(Options{BaseURL: fs.URL, Timeout: 2 * time.Second})
	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(9720)})
	tr.Done(DoneOpts{OutputTokens: Int(4519)})
	bw.Flush()

	start := fs.callsTo("/v1/calls", "POST")
	if len(start) == 0 {
		t.Fatal("no POST /v1/calls")
	}
	key := start.last().Headers.Get("Idempotency-Key")
	if key == "" {
		t.Fatal("start call sent no Idempotency-Key")
	}
	if !strings.HasPrefix(key, "bw-start-") {
		t.Fatalf("unexpected start key: %q", key)
	}
}

func TestCompleteFallbackCarriesKey(t *testing.T) {
	// No "id" in the /v1/calls reply -> the client falls back to complete.
	fs := startFakeServer(t)
	fs.replies["/v1/calls"] = map[string]any{}
	bw := New(Options{BaseURL: fs.URL, Timeout: 2 * time.Second})
	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(9720)})
	tr.Done(DoneOpts{OutputTokens: Int(4519)})
	bw.Flush()

	comp := fs.callsTo("/v1/calls/complete", "POST")
	if len(comp) == 0 {
		t.Fatal("no complete fallback")
	}
	key := comp.last().Headers.Get("Idempotency-Key")
	if key == "" {
		t.Fatal("complete fallback sent no Idempotency-Key")
	}
	if !strings.HasPrefix(key, "bw-complete-") {
		t.Fatalf("unexpected complete key: %q", key)
	}
}

func TestReplayFromSpoolCarriesSameKey(t *testing.T) {
	// The core of #30. A record on disk sent twice must carry the SAME key
	// both times, or the server does not dedup.
	path := tempSpool(t)

	down := New(Options{
		BaseURL: closedPort(t), Token: "tk_test",
		Timeout: 500 * time.Millisecond, Spool: path,
	})
	tr := down.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(100)})
	tr.Done(DoneOpts{OutputTokens: Int(40)})
	down.Flush()
	recs := lines(t, path)
	if len(recs) != 1 {
		t.Fatalf("expected the measurement in the spool, got %d", len(recs))
	}

	want := idemComplete(recs)
	if want == "" || !strings.HasPrefix(want, "bw-complete-") {
		t.Fatalf("bad derived key: %q", want)
	}

	fs := startFakeServer(t)
	up := New(Options{
		BaseURL: fs.URL, Token: "tk_test",
		Timeout: 2 * time.Second, Spool: path,
	})
	if n := up.FlushSpool(context.Background(), 0); n != 1 {
		t.Fatalf("expected 1 accepted, got %d", n)
	}
	got1 := fs.callsTo("/v1/calls/complete", "POST").last().Headers.Get("Idempotency-Key")
	if got1 != want {
		t.Fatalf("first replay key %q != derived %q", got1, want)
	}

	// A SECOND client replays the SAME record (the first response was lost, so
	// the record is still on disk). The key must be identical.
	path2 := tempSpool(t)
	line, err := json.Marshal(recs[0])
	if err != nil {
		t.Fatalf("marshal record: %v", err)
	}
	if err := os.WriteFile(path2, append(line, '\n'), 0o644); err != nil {
		t.Fatalf("seed spool2: %v", err)
	}
	again := New(Options{
		BaseURL: fs.URL, Token: "tk_test",
		Timeout: 2 * time.Second, Spool: path2,
	})
	if n := again.FlushSpool(context.Background(), 0); n != 1 {
		t.Fatalf("expected 1 accepted on replay, got %d", n)
	}
	got2 := fs.callsTo("/v1/calls/complete", "POST").last().Headers.Get("Idempotency-Key")
	if got2 != got1 {
		t.Fatalf("#30 not fixed: replay used a different key (%q != %q)", got2, got1)
	}
}

func TestKeyIsDeterministicAndServerSafe(t *testing.T) {
	rec := map[string]any{
		"provider": "openai", "model": "gpt-5.6-sol", "mode": "batch",
		"started_at": "2026-08-25T10:00:00Z", "ended_at": "2026-08-25T10:04:00Z",
		"status": "completed",
	}
	if idemStart(rec) != idemStart(clone(rec)) {
		t.Fatal("start key is not deterministic")
	}
	if idemComplete([]Record{rec}) != idemComplete([]Record{clone(rec)}) {
		t.Fatal("complete key is not deterministic")
	}
	for _, k := range []string{idemStart(rec), idemComplete([]Record{rec})} {
		if len(k) == 0 || len(k) > 255 {
			t.Fatalf("key length out of bounds: %d", len(k))
		}
		for _, c := range k {
			if c < 0x20 || c == 0x7f {
				t.Fatalf("key has a control char: %q", k)
			}
		}
	}
}

func TestDistinctSameSecondMeasurementsGetDifferentStartKeys(t *testing.T) {
	// Regression for the live 409 body_differs collision: started_at is
	// second-resolution, so two DISTINCT same-second measurements of the same
	// provider+model must NOT share a start key, or the server refuses the
	// second write and it is lost. Same key + different body is exactly what the
	// server rejects.
	rec := func(inputTokens int) map[string]any {
		return map[string]any{
			"provider": "openai", "model": "gpt-5.6-sol", "mode": "batch",
			"started_at": "2026-08-25T10:00:00Z", "input_tokens": inputTokens,
		}
	}

	ka := idemStart(rec(100))
	kb := idemStart(rec(999))
	if !strings.HasPrefix(ka, "bw-start-") || !strings.HasPrefix(kb, "bw-start-") {
		t.Fatalf("keys lost the readable prefix: %q / %q", ka, kb)
	}
	if ka == kb {
		t.Fatalf("two distinct same-second measurements shared a start key (%q) - "+
			"the server would 409 the second and drop it", ka)
	}

	// An identical body still hashes to the same key (retry / replay dedup).
	if idemStart(rec(100)) != ka {
		t.Fatal("an identical body produced a different key - dedup would break")
	}
}

func clone(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
