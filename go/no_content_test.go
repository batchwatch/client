package batchwatch

// The client sends timestamps and token counts. Never a prompt, never a
// completion.
//
// And: output_tokens defaults to null, NEVER 0. Zero is a measurement,
// absence is not, and the server prices them differently on purpose - output
// costs five to six times as much as input, so a default of zero gives a
// systematically too-low saving without anyone being able to see it.

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"
)

const (
	secretPrompt     = "SECRET-PROMPT-patient-record-ssn-0101781234"
	secretCompletion = "SECRET-COMPLETION-the-diagnosis-is-confidential"
)

func TestNoPromptOrCompletionLeavesTheMachine(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})

	// The user's data, living in the user's own code. It must never reach us.
	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(9720)})
	tr.Done(DoneOpts{OutputTokens: Int(len(strings.Split(secretCompletion, "-")))})
	bw.Flush()

	all := s.everythingWeReceived()
	if strings.Contains(all, secretPrompt) {
		t.Fatal("the prompt leaked to the server")
	}
	if strings.Contains(all, secretCompletion) {
		t.Fatal("the completion leaked to the server")
	}

	// Positive control: the recorder WORKS. Without it, the test above would
	// also pass if the client had sent nothing at all.
	if !strings.Contains(all, "gpt-5.6-sol") {
		t.Fatal("positive control failed: the model name never reached the server")
	}
	if !strings.Contains(all, "9720") {
		t.Fatal("positive control failed: the input token count never reached the server")
	}
}

func TestBodyContainsOnlyAllowlistedFields(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})

	tr := bw.Track("gpt-5.6-sol", TrackOpts{
		InputTokens: Int(9720),
		Endpoint:    "/v1/chat/completions",
	})
	tr.Done(DoneOpts{OutputTokens: Int(4519)})
	bw.Flush()

	calls := s.callsTo("/v1/calls", "")
	if len(calls) == 0 {
		t.Fatal("client sent nothing - the test proves nothing")
	}
	for _, c := range calls {
		obj, ok := c.Body.(map[string]any)
		if !ok {
			continue // e.g. an array body on /complete; checked elsewhere
		}
		for name := range obj {
			if !AllowedFields[name] {
				t.Fatalf("field %q was sent to %s but is not on the allowlist", name, c.Path)
			}
		}
	}
}

func TestScrubDropsEverythingOutsideTheList(t *testing.T) {
	// The unit test on the barrier itself.
	got := Scrub(map[string]any{
		"model":        "m",
		"prompt":       secretPrompt,
		"messages":     []any{map[string]any{"content": secretCompletion}},
		"input_tokens": 5,
	})
	want := map[string]any{"model": "m", "input_tokens": 5}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Scrub let something through: got %v, want %v", got, want)
	}
}

func TestOutputTokensIsNullNotZeroWhenUnknown(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})

	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(9720)})
	tr.Done(DoneOpts{}) // we do not know them
	bw.Flush()

	patch := s.callsTo("/v1/calls/c_", "PATCH")
	if len(patch) == 0 {
		t.Fatal("no PATCH - nothing to prove")
	}
	body, ok := patch[len(patch)-1].Body.(map[string]any)
	if !ok {
		t.Fatalf("PATCH body was not an object: %T", patch[len(patch)-1].Body)
	}
	// The field must be present AND explicitly null - not silently omitted,
	// and not 0.
	v, present := body["output_tokens"]
	if !present {
		t.Fatal("output_tokens was omitted entirely; the server cannot tell absence from a missing field")
	}
	if v != nil {
		t.Fatalf("output_tokens should be null when unknown, got %v (%T)", v, v)
	}
}

func TestOutputTokensZeroIsSentAsZero(t *testing.T) {
	// Zero is a valid measured number. We must not turn it into absence.
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})

	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(9720)})
	tr.Done(DoneOpts{OutputTokens: Int(0)})
	bw.Flush()

	patch := s.callsTo("/v1/calls/c_", "PATCH")
	if len(patch) == 0 {
		t.Fatal("no PATCH")
	}
	body := patch[len(patch)-1].Body.(map[string]any)
	// JSON numbers decode to float64.
	if v, ok := body["output_tokens"].(float64); !ok || v != 0 {
		t.Fatalf("explicit output_tokens=0 should be sent as 0, got %v (%T)", body["output_tokens"], body["output_tokens"])
	}
}

func TestAdviceOmitsOutputTokensWhenNotGiven(t *testing.T) {
	s := startFakeServer(t)
	s.replies["/v1/should-i-batch"] = map[string]any{"verdict": "run_batch"}

	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	ctx := context.Background()

	if !bw.ShouldBatch(ctx, "gpt-5.6-sol", Advice{MaxWait: "15m"}) {
		t.Fatal("expected run_batch -> true")
	}
	last := s.callsTo("/v1/should-i-batch", "").last().Path
	if strings.Contains(last, "output_tokens") {
		t.Fatalf("output_tokens should not be in the query when unknown: %s", last)
	}
	if !strings.Contains(last, "max_wait=15m") {
		t.Fatalf("max_wait was not forwarded: %s", last)
	}

	// Positive control on the query building itself.
	bw.AdviceResult(ctx, "gpt-5.6-sol", Advice{OutputTokens: Int(4519)})
	last2 := s.callsTo("/v1/should-i-batch", "").last().Path
	if !strings.Contains(last2, "output_tokens=4519") {
		t.Fatalf("an explicit output_tokens should reach the query: %s", last2)
	}
}

func TestASpooledMeasurementAlsoHasNullOnDisk(t *testing.T) {
	path := tempSpool(t)
	bw := New(Options{
		BaseURL: closedPort(t), Token: "tk_test",
		Timeout: 500 * time.Millisecond, Spool: path,
	})
	tr := bw.Track("gpt-5.6-sol", TrackOpts{InputTokens: Int(9720)})
	tr.Done(DoneOpts{}) // unknown output tokens
	bw.Flush()

	recs := lines(t, path)
	if len(recs) != 1 {
		t.Fatalf("expected 1 spooled record, got %d", len(recs))
	}
	v, present := recs[0]["output_tokens"]
	if !present {
		t.Fatal("output_tokens missing from the spooled record")
	}
	if v != nil {
		t.Fatalf("spooled output_tokens should be null, got %v", v)
	}
}
