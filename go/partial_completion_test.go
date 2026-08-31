package batchwatch

// Partial completion (#180): landed / failed / expired, mapped by custom_id.
//
// A real batch is not binary. A job of 20,000 requests comes back with some
// landed, some failed per-request, and some never returned before the 24h expiry
// - and the gap between "the job completed" and "all 20,000 came back" is where
// silent data loss lives. Split() separates the three, mapped to the caller's
// own objects by custom_id (never by index), and RetryFailed() resubmits only
// the failed subset, once.
//
// Fixtures cover all three shapes; the ordering test fails against a
// zip-by-index implementation; RetryFailed is proven idempotent; and no expired
// job ever reports as complete.

import (
	"sort"
	"testing"
	"time"
)

// A provider batch output line is {custom_id, response|error}. These build the
// three shapes the card names.

func okLine(cid, value string) map[string]any {
	return map[string]any{
		"custom_id": cid,
		"response":  map[string]any{"status_code": 200.0, "body": value},
		"error":     nil,
	}
}

func errLine(cid string) map[string]any {
	return map[string]any{
		"custom_id": cid,
		"response":  nil,
		"error":     map[string]any{"message": "boom"},
	}
}

func httpErrLine(cid string, code float64) map[string]any {
	return map[string]any{
		"custom_id": cid,
		"response":  map[string]any{"status_code": code},
		"error":     nil,
	}
}

// dummyHandle is a whole-batch handle carrying just a status, for the
// handle-status fallback.
func dummyHandle(status string) map[string]any {
	if status == "" {
		status = "completed"
	}
	return map[string]any{"id": "batch_partial", "status": status}
}

func partialJob(t *testing.T, handle map[string]any) (*Batchwatch, *BatchJob) {
	t.Helper()
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	job := bw.Batch("gpt-5.6-sol", JobOpts{
		OnDeadline:        func() any { return "SYNC" },
		Poll:              func(any) bool { return true },
		DisableP50Cadence: true,
	})
	h := handle
	if h == nil {
		h = dummyHandle("completed")
	}
	job.Submit(func() any { return h })
	return bw, job
}

func sortedCopy(in []string) []string {
	out := append([]string{}, in...)
	sort.Strings(out)
	return out
}

func eqStrings(a, b []string) bool {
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

// ---------------------------------------------------------- shape 1: fully landed

func TestFullyLandedIsComplete(t *testing.T) {
	_, job := partialJob(t, nil)
	submitted := []string{"r-1", "r-2", "r-3"}
	results := []any{okLine("r-1", "ok"), okLine("r-2", "ok"), okLine("r-3", "ok")}

	res := job.Split(results, submitted)
	if res.Landed() != 3 || res.Failed() != 0 || res.ExpiredCount() != 0 {
		t.Fatalf("landed/failed/expired = %d/%d/%d, want 3/0/0", res.Landed(), res.Failed(), res.ExpiredCount())
	}
	if !res.Complete() {
		t.Fatal("a fully-landed batch is not Complete")
	}
	if !eqStrings(sortedCopy(res.LandedIDs), []string{"r-1", "r-2", "r-3"}) {
		t.Fatalf("LandedIDs = %v", res.LandedIDs)
	}
}

// ------------------------------------------------ shape 2: partial per-request fail

func TestPartialWithPerRequestFailuresSplitsLandedFromFailed(t *testing.T) {
	_, job := partialJob(t, nil)
	submitted := []string{"r-1", "r-2", "r-3", "r-4"}
	// Both an error field and a non-2xx status_code count as failed.
	results := []any{okLine("r-1", "ok"), errLine("r-2"), httpErrLine("r-3", 429), okLine("r-4", "ok")}

	res := job.Split(results, submitted)
	if res.Landed() != 2 || res.Failed() != 2 || res.ExpiredCount() != 0 {
		t.Fatalf("landed/failed/expired = %d/%d/%d, want 2/2/0", res.Landed(), res.Failed(), res.ExpiredCount())
	}
	if !eqStrings(sortedCopy(res.LandedIDs), []string{"r-1", "r-4"}) {
		t.Fatalf("LandedIDs = %v", res.LandedIDs)
	}
	if !eqStrings(sortedCopy(res.FailedIDs), []string{"r-2", "r-3"}) {
		t.Fatalf("FailedIDs = %v", res.FailedIDs)
	}
	if res.Complete() {
		t.Fatal("a job with failures reported Complete")
	}
}

// ------------------------------------------------------ shape 3: expired outstanding

func TestExpiredWithWorkOutstandingIsNeverComplete(t *testing.T) {
	_, job := partialJob(t, nil)
	submitted := []string{"r-1", "r-2", "r-3", "r-4", "r-5"}
	// Only 1-3 came back before the 24h cutoff; 4 and 5 are outstanding.
	results := []any{okLine("r-1", "ok"), okLine("r-2", "ok"), errLine("r-3")}

	res := job.Split(results, submitted)
	if res.Landed() != 2 || res.Failed() != 1 || res.ExpiredCount() != 2 {
		t.Fatalf("landed/failed/expired = %d/%d/%d, want 2/1/2", res.Landed(), res.Failed(), res.ExpiredCount())
	}
	if !eqStrings(sortedCopy(res.ExpiredIDs), []string{"r-4", "r-5"}) {
		t.Fatalf("ExpiredIDs = %v", res.ExpiredIDs)
	}
	if res.Complete() {
		t.Fatal("an expired job reported as Complete - silent loss")
	}
	if res.Total() != 5 {
		t.Fatalf("the split lost requests: Total = %d, want 5", res.Total())
	}
}

// ------------------------------------------------------------------- ordering

func TestOutOfOrderResultsMapToTheRightCallerObjects(t *testing.T) {
	_, job := partialJob(t, nil)
	submitted := []string{"alpha", "beta", "gamma"}
	// Results come back in a DIFFERENT order, each body naming its true owner.
	results := []any{
		okLine("gamma", "BODY-FOR-GAMMA"),
		okLine("alpha", "BODY-FOR-ALPHA"),
		okLine("beta", "BODY-FOR-BETA"),
	}

	res := job.Split(results, submitted)

	// The map-back is by id: each caller object gets ITS body, not the one that
	// happened to sit at its submit index.
	if bodyOf(res.ResultFor("alpha")) != "BODY-FOR-ALPHA" {
		t.Fatalf("alpha -> %v, want BODY-FOR-ALPHA", bodyOf(res.ResultFor("alpha")))
	}
	if bodyOf(res.ResultFor("beta")) != "BODY-FOR-BETA" {
		t.Fatalf("beta -> %v, want BODY-FOR-BETA", bodyOf(res.ResultFor("beta")))
	}
	if bodyOf(res.ResultFor("gamma")) != "BODY-FOR-GAMMA" {
		t.Fatalf("gamma -> %v, want BODY-FOR-GAMMA", bodyOf(res.ResultFor("gamma")))
	}
	// The zip-by-index bug would map submitted[0]='alpha' to results[0]=gamma's
	// body. Assert explicitly that did NOT happen.
	if bodyOf(res.ResultFor("alpha")) == "BODY-FOR-GAMMA" {
		t.Fatal("zip-by-index mapping: alpha got gamma's result")
	}
}

// bodyOf reads response.body off a result line, for the ordering assertions.
func bodyOf(item any) string {
	m, ok := item.(map[string]any)
	if !ok {
		return ""
	}
	resp, ok := m["response"].(map[string]any)
	if !ok {
		return ""
	}
	b, _ := resp["body"].(string)
	return b
}

// -------------------------------------------------------- RetryFailed

func TestRetryFailedResubmitsOnlyTheFailedSubset(t *testing.T) {
	_, job := partialJob(t, nil)
	submitted := []string{"r-1", "r-2", "r-3"}
	results := []any{okLine("r-1", "ok"), errLine("r-2"), errLine("r-3")}
	res := job.Split(results, submitted)

	var got []string
	resubmit := func(failedIDs []string) any {
		got = append([]string{}, failedIDs...)
		return dummyHandle("completed")
	}

	child := job.RetryFailed(resubmit, res)
	if child == nil {
		t.Fatal("RetryFailed returned nil for a set with failures")
	}
	if !eqStrings(sortedCopy(got), []string{"r-2", "r-3"}) {
		t.Fatalf("retried subset = %v, want [r-2 r-3]", got)
	}
	for _, id := range got {
		if id == "r-1" {
			t.Fatal("retried a request that landed")
		}
	}
}

func TestRetryFailedIsIdempotentTwoCallsOneRetry(t *testing.T) {
	_, job := partialJob(t, nil)
	submitted := []string{"r-1", "r-2", "r-3"}
	results := []any{okLine("r-1", "ok"), errLine("r-2"), errLine("r-3")}
	res := job.Split(results, submitted)

	n := 0
	resubmit := func(failedIDs []string) any {
		n++
		return dummyHandle("completed")
	}

	first := job.RetryFailed(resubmit, res)
	second := job.RetryFailed(resubmit, res)

	if n != 1 {
		t.Fatalf("RetryFailed submitted %d times, not once", n)
	}
	if first != second {
		t.Fatal("a second RetryFailed made a different child")
	}
}

func TestRetryFailedWithNothingFailedIsANoOp(t *testing.T) {
	_, job := partialJob(t, nil)
	submitted := []string{"r-1", "r-2"}
	results := []any{okLine("r-1", "ok"), okLine("r-2", "ok")}
	res := job.Split(results, submitted)

	n := 0
	resubmit := func(failedIDs []string) any {
		n++
		return dummyHandle("completed")
	}

	child := job.RetryFailed(resubmit, res)
	if child != nil {
		t.Fatal("RetryFailed made a child for a clean batch")
	}
	if n != 0 {
		t.Fatalf("submitted an empty retry batch (%d calls)", n)
	}
}

func TestADifferentFailureSetIsADifferentRetry(t *testing.T) {
	_, job := partialJob(t, nil)

	resA := job.Split([]any{okLine("r-1", "ok"), errLine("r-2")}, []string{"r-1", "r-2"})
	resB := job.Split([]any{errLine("r-3"), errLine("r-4")}, []string{"r-3", "r-4"})

	n := 0
	resubmit := func(failedIDs []string) any {
		n++
		return dummyHandle("completed")
	}

	job.RetryFailed(resubmit, resA)
	job.RetryFailed(resubmit, resB)
	if n != 2 {
		t.Fatalf("a different failure set was wrongly deduped (n=%d)", n)
	}
}

// ------------------------------------------------- handle-status fallback (coarse)

func TestSplitFromHandleStatusWhenNoLinesAreGiven(t *testing.T) {
	_, job := partialJob(t, dummyHandle("expired"))
	res := job.Split(nil, nil) // no results, no custom_ids
	if res.ExpiredCount() != 1 || res.Landed() != 0 {
		t.Fatalf("expired/landed = %d/%d, want 1/0", res.ExpiredCount(), res.Landed())
	}
	if res.Complete() {
		t.Fatal("an all-expired whole batch reported Complete")
	}
}

func TestSplitFromACompletedHandleIsLanded(t *testing.T) {
	_, job := partialJob(t, dummyHandle("completed"))
	res := job.Split(nil, nil)
	if res.Landed() != 1 {
		t.Fatalf("landed = %d, want 1", res.Landed())
	}
	if !res.Complete() {
		t.Fatal("an all-landed whole batch not Complete")
	}
}

// --------------------------------------------------------------- no payload leak

func TestSplitAndRetryNeverSendThePayload(t *testing.T) {
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true})
	job := bw.Batch("gpt-5.6-sol", JobOpts{
		OnDeadline:        func() any { return "SYNC" },
		Poll:              func(any) bool { return true },
		DisableP50Cadence: true,
	})
	job.Submit(func() any { return dummyHandle("completed") })

	submitted := []string{"r-1", "r-2"}
	results := []any{okLine("r-1", "SECRET-RESULT-BODY"), errLine("r-2")}
	res := job.Split(results, submitted)

	resubmit := func(failedIDs []string) any {
		_ = map[string]any{"prompt": "SECRET-RETRY-PROMPT"}
		return dummyHandle("completed")
	}
	child := job.RetryFailed(resubmit, res)
	if child == nil {
		t.Fatal("RetryFailed returned nil for a set with a failure")
	}
	// Resolve the child so it actually contacts batchwatch (reports the outcome
	// of the retried batch) - that is the path a leak would ride out on.
	if _, err := child.Result(); err != nil {
		t.Fatalf("child.Result error: %v", err)
	}
	bw.Flush()

	received := s.everythingWeReceived()
	if contains(received, "SECRET-RESULT-BODY") {
		t.Fatal("a result body leaked to the server")
	}
	if contains(received, "SECRET-RETRY-PROMPT") {
		t.Fatal("a retry prompt leaked to the server")
	}
	// positive control: resolving the child DID report a job outcome for the
	// model, so batchwatch was genuinely called - the test is not vacuous.
	if !contains(received, "gpt-5.6-sol") {
		t.Fatal("no outcome for the model reached the server - the test proves nothing")
	}
}
