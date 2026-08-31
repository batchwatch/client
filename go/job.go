package batchwatch

// The high-level batch job - the client does the annoying parts.
//
// The epic's core promise is "we take the callable, never the payload". Every
// other batchwatch surface answers a question and hands the decision back to
// you; this one carries it out. You hand us two callables - the batch-create
// and the synchronous fallback - and we run them, watch the deadline, poll the
// batch, and give you a result. We never see or construct the provider payload:
// there is no field for it, by construction, exactly as with Track().
//
//	job := bw.Batch("gpt-5.6-sol", JobOpts{
//	    Deadline:   "15m",
//	    OnDeadline: func() any { return client.Chat.Completions.Create(...) },
//	})
//	job.Submit(func() any { return client.Batches.Create(...) })
//	result, err := job.Result()
//
// What happens:
//
//   - Submit(fn) runs your batch-create callable and remembers the handle it
//     returned and the time it started. We never look inside the handle beyond
//     the questions we have to ask it - is it done, did it succeed, what did it
//     return - and those go through callables you can override.
//   - Result() waits for the batch. If it finishes before the deadline you get
//     its result. If the deadline arrives first, we cancel the batch
//     (best-effort), run OnDeadline() and give you THAT result instead - your
//     job still gets an answer, on time.
//   - Every fallback is a measured prediction outcome. A deadline miss is the
//     server's #101 run_sync case ("batching would have missed - running sync
//     was right"), so we report it down the SAME accuracy path Track() already
//     uses: a completion carrying acted_verdict=false and the deadline_s we
//     were given. No second reporter, no new route, no payload.
//
// The wait itself (#179) owns the poll loop so the caller does not: exponential
// backoff with full jitter, a rate-limit floor so a naive one-second loop
// against a 24-hour job cannot fire 86,400 requests, a ceiling so the interval
// does not run away, and a first cadence informed by our own measured p50 for
// the model. All of it fails open: if batchwatch cannot tell us the p50, we
// poll on the fixed fallback schedule rather than stopping.
//
// Partial completion (#180) is the third promise: a real batch of 20,000
// requests comes back with some landed, some failed per-request, and some never
// returned before the 24-hour expiry. Split() hands you a *BatchResult that
// separates those three, mapped back to your own objects by custom_id (never by
// index), and RetryFailed() resubmits only the failed subset with a stable
// idempotency key so a retry cannot duplicate the job.

import (
	"context"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"
)

// BatchJobError is returned for a misuse of the job API that we must not paper
// over.
//
// The measurement path fails open, because a lost telemetry call must never
// stand in the way of the user's job. The job path is different: it IS the
// user's job. If we cannot run it as asked - no Submit before a Result, no
// fallback to fall back to - a silent no-op would strand the caller waiting on
// a result that never comes. So we say it out loud instead: Result/PollOnce
// return a non-nil error (wrapping *BatchJobError) rather than no-op.
type BatchJobError struct {
	Msg string
}

func (e *BatchJobError) Error() string { return "batchwatch: " + e.Msg }

// ------------------------------------------------------------- poll cadence
//
// The floor is the rate-limit guard: never poll faster than this, no matter how
// eager the schedule, because a one-second loop against a 24-hour job is 86,400
// requests and an angry provider. The ceiling stops the backoff running away -
// once the interval reaches it we keep polling at that cadence rather than
// doubling forever. The base is where the schedule starts when we have no p50
// to inform it. All three are seconds; every one is overridable on Batch(...).
const (
	pollFloorS   = 5.0   // rate-limit floor: never poll faster than this
	pollBaseS    = 5.0   // first interval when we have no measured p50
	pollCeilingS = 300.0 // backoff ceiling: never poll slower than this
	pollBackoff  = 2.0   // multiply the interval by this each miss
	pollJitter   = 0.5   // full-jitter fraction: actual sleep in [(1-j)*d, d]

	// pollP50Fraction is how much of a model's measured p50 we spend before the
	// first poll. A median queue time of forty minutes means the batch is very
	// unlikely to be done in the first few minutes, so polling then only burns
	// rate limit. We wait a fraction of the p50, clamped to the ceiling.
	pollP50Fraction = 0.5
)

// PollState is the outcome of a single non-blocking poll - the async/worker
// driver's view.
//
// PollOnce returns one of these consts so a caller driving the loop from their
// own event loop (rather than letting Result block a goroutine) can decide what
// to do next without reading provider internals:
//
//   - PollRunning - not terminal yet; sleep NextInterval() and poll again.
//   - PollDone    - terminal and successful; call Result() for the value.
//   - PollExpired - terminal via the 24h expiry; a DISTINCT state, never a
//     silent timeout, so the caller can tell "the queue was slow" from "the
//     batch failed".
//   - PollFailed  - terminal but not successful (failed / cancelled).
//
// Expired and Failed both fall back the same way inside Result; they are kept
// separate here because the caller - and #180's measurement - must be able to
// tell them apart.
type PollState string

const (
	PollRunning PollState = "running"
	PollDone    PollState = "done"
	PollExpired PollState = "expired"
	PollFailed  PollState = "failed"
)

// Terminal batch statuses across the providers we have seen. A job in one of
// these is not going to change again, so waiting longer is pointless. Mirrors
// the Python status set: completed / failed / expired / cancelled, plus
// OpenAI's "finalizing"-then-"completed" and Anthropic's "ended".
var terminalStatuses = map[string]bool{
	"completed": true, "complete": true, "succeeded": true, "success": true,
	"failed": true, "error": true, "errored": true,
	"expired": true, "cancelled": true, "canceled": true, "ended": true,
}

// The 24h expiry is a TERMINAL state, not "keep waiting" - and it is a distinct
// one. Counting an expired job as completed pollutes the accuracy number;
// counting it as a plain failure loses the "queue was slow" signal. So we name
// it separately (both here for the poll loop and in #180's split).
var expiredStatuses = map[string]bool{"expired": true}

var successStatuses = map[string]bool{
	"completed": true, "complete": true, "succeeded": true, "success": true,
	"ended": true,
}

// statuser is the duck-typed shape of a provider handle that exposes its status
// through a Status() string method (as opposed to a "status" JSON field). A Go
// batch object of any concrete type satisfies the default hooks by implementing
// this one method - the closest Go gets to Python's attribute duck-typing.
type statuser interface{ Status() string }

// statusOf reads the lower-cased status string off a duck-typed handle, or "".
// Two shapes are supported with no wiring, mirroring the OpenAI/Anthropic batch
// objects: a map[string]any carrying a "status" key (a decoded-JSON handle), or
// any value implementing Status() string (a typed provider object). A provider
// whose handle looks different passes its own Poll/Succeeded/Expired funcs to
// Batch(...). Never touches the payload - only the one status field.
func statusOf(handle any) string {
	if m, ok := handle.(map[string]any); ok {
		if s, ok := m["status"].(string); ok {
			return strings.ToLower(s)
		}
		return ""
	}
	if s, ok := handle.(statuser); ok {
		return strings.ToLower(s.Status())
	}
	return ""
}

// defaultPoll: is this batch finished? Duck-typed against the common status
// shape. "Finished" means a terminal status; anything else means keep waiting.
func defaultPoll(handle any) bool { return terminalStatuses[statusOf(handle)] }

// defaultSucceeded: did the batch finish SUCCESSFULLY (as opposed to
// failed/expired)? Only a real success returns the batch result; a failed or
// expired batch falls through to the deadline fallback the same as a timeout.
func defaultSucceeded(handle any) bool { return successStatuses[statusOf(handle)] }

// defaultExpired: did the batch reach the 24h expiry? Kept separate from
// defaultSucceeded so an expiry is a distinct terminal state the caller and the
// measurement can see - never silently a timeout.
func defaultExpired(handle any) bool { return expiredStatuses[statusOf(handle)] }

// defaultResultOf: what the caller gets back for a completed batch - the handle
// itself. We do not download or parse the batch output; that is the caller's
// data and their provider SDK's job. Override with ResultOf if you want
// something else.
func defaultResultOf(handle any) any { return handle }

// canceller is the duck-typed shape of a provider handle that carries its own
// Cancel() method. defaultCancel calls it if present; otherwise a no-op.
type canceller interface{ Cancel() }

// defaultCancel: best-effort cancel of a running batch. The deadline guard has
// already decided to fall back, so a cancel that fails to land only wastes
// provider spend on a batch nobody will read - it must never take down the
// caller's job. Pass Cancel= for a provider whose cancel lives elsewhere.
func defaultCancel(handle any) {
	if c, ok := handle.(canceller); ok {
		c.Cancel()
	}
}

// JobOpts configure a Batch job. The zero value is a job with no deadline, the
// default poll cadence, p50 seeding on, and the duck-typed default hooks.
type JobOpts struct {
	// Deadline is how long to wait before falling back - "15m", "6h", a bare
	// number of seconds, or "" for no guard. Same duration language as
	// ShouldBatch's MaxWait.
	Deadline string
	// OnDeadline is a zero-argument callable run when the deadline fires, whose
	// result becomes the job's result. Required only if a deadline can actually
	// fire.
	OnDeadline func() any
	// Provider is the outcome measurement's provider field. Defaults to
	// "openai".
	Provider string

	// Duck-typed hooks, all optional - the defaults read a map[string]any
	// handle's "status" key. Override for a provider whose handle looks
	// different.
	Poll      func(handle any) bool // is the batch terminal?
	Cancel    func(handle any)      // best-effort cancel
	ResultOf  func(handle any) any  // what a completed batch returns
	Succeeded func(handle any) bool // did it succeed (vs failed/expired)?
	Expired   func(handle any) bool // did it hit the 24h expiry?

	// Poll cadence (#179), all optional with sane defaults.
	PollBase    float64 // first interval when no p50 is known
	PollFloor   float64 // rate-limit floor
	PollCeiling float64 // backoff ceiling
	PollBackoff float64 // multiplier each miss
	// PollJitter is the full-jitter fraction (0..1). It is a *float64 so the
	// zero VALUE (0.0, a fixed schedule) is distinguishable from UNSET: leave it
	// nil for the package default (0.5), pass FloatP(0) to force a fixed
	// schedule, as the deterministic tests do.
	PollJitter   *float64
	PollInterval float64 // #178 alias: sets a fixed cadence (see below)
	// UseP50Cadence seeds the first interval from the model's measured p50.
	// Defaults to true; the sentinel below lets the zero value mean "on".
	UseP50Cadence    *bool
	DisableP50Cadence bool // force p50 seeding off regardless of UseP50Cadence

	// Injectable seams for deterministic tests; real time/random otherwise.
	// Clock returns seconds (monotonic), Sleep sleeps that many seconds, Rng
	// returns a float in [0,1).
	Clock func() float64
	Sleep func(seconds float64)
	Rng   func() float64
}

// BatchJob is one high-level batch job: deadline guard (#178), poll loop
// (#179), partial completion (#180). Created by Batch. Result() blocks, polling
// with backoff and jitter until the batch is terminal or the deadline fires.
// For an async / worker context that does not want a blocked goroutine,
// PollOnce() drives the same state machine one step at a time.
//
// Goroutine-safe: every field a background reporter or a concurrent caller can
// touch is guarded by mu, so the client is clean under -race.
type BatchJob struct {
	bw         *Batchwatch
	model      string
	provider   string
	onDeadline func() any
	deadlineS  any // float64 seconds, or nil for no guard

	poll      func(handle any) bool
	cancel    func(handle any)
	resultOf  func(handle any) any
	succeeded func(handle any) bool
	expired   func(handle any) bool

	pollFloor     float64
	pollCeiling   float64
	pollBase      float64
	pollBackoff   float64
	pollJitter    float64
	useP50Cadence bool

	clock func() float64
	sleep func(float64)
	rng   func() float64

	mu           sync.Mutex
	handle       any
	submittedAt  float64
	haveSubmit   bool
	result       any
	fellBack     bool
	expiredFlag  bool
	resolved     bool
	interval     float64
	haveInterval bool
	pollCount    int
	retries      map[string]*BatchJob
	submitErr    *BatchJobError // set by a double-Submit, surfaced by Result/PollOnce
}

// Batch creates a high-level batch job: deadline guard (#178) + poll loop
// (#179) + partial completion (#180).
//
// The epic's promise: we take the callable, never the payload. You give us the
// two callables - the batch-create and the synchronous fallback - and we run
// them, watch the deadline, poll the batch, and hand back a result. We never
// see or construct the provider payload, exactly as with Track().
//
// If the batch finishes before Deadline you get its result. If the deadline
// arrives first we cancel the batch (best-effort), run OnDeadline and return
// that instead - so the caller's job always gets an answer, on time. Every
// fallback is reported down the existing #101 accuracy path (acted_verdict=false
// on a completion) so the server can score the prediction; nothing new is sent.
func (bw *Batchwatch) Batch(model string, opts JobOpts) *BatchJob {
	provider := opts.Provider
	if provider == "" {
		provider = "openai"
	}

	// PollInterval is #178's name for the (then-fixed) poll cadence. #179
	// renamed it to PollBase (the FIRST interval before backoff) and split out
	// an explicit PollFloor (the rate-limit guard). We honour the old name as an
	// alias so #178's two-callable usage keeps working: when only PollInterval
	// is given, a small value is also taken as the floor so a deadline-guard
	// test still polls as fast as it asked, not clamped up to the 5s default.
	base := opts.PollBase
	if base == 0 {
		if opts.PollInterval != 0 {
			base = opts.PollInterval
		} else {
			base = pollBaseS
		}
	}
	floor := opts.PollFloor
	if floor == 0 {
		if opts.PollInterval != 0 {
			floor = opts.PollInterval
			if pollFloorS < floor {
				floor = pollFloorS
			}
		} else {
			floor = pollFloorS
		}
	}
	ceiling := opts.PollCeiling
	if ceiling == 0 {
		ceiling = pollCeilingS
	}
	backoff := opts.PollBackoff
	if backoff == 0 {
		backoff = pollBackoff
	}
	// Jitter defaults to the package default (0.5) when UNSET (nil). The zero
	// value (0.0, a fixed schedule) is a legitimate choice, distinguished from
	// unset by the *float64: the deterministic tests pass FloatP(0), production
	// leaves it nil and gets 0.5.
	jitter := pollJitter
	if opts.PollJitter != nil {
		jitter = *opts.PollJitter
	}

	// Seams: real time/random unless the caller injects a fake.
	clock := opts.Clock
	if clock == nil {
		clock = monotonicSeconds
	}
	sleep := opts.Sleep
	if sleep == nil {
		sleep = sleepSeconds
	}
	rng := opts.Rng
	if rng == nil {
		rng = rand.Float64
	}

	// Duck-typed hooks default to the map[string]any "status" readers.
	poll := opts.Poll
	if poll == nil {
		poll = defaultPoll
	}
	cancel := opts.Cancel
	if cancel == nil {
		cancel = defaultCancel
	}
	resultOf := opts.ResultOf
	if resultOf == nil {
		resultOf = defaultResultOf
	}
	succeeded := opts.Succeeded
	if succeeded == nil {
		succeeded = defaultSucceeded
	}
	expired := opts.Expired
	if expired == nil {
		expired = defaultExpired
	}

	// p50 seeding is on by default; DisableP50Cadence or UseP50Cadence=false
	// turns it off.
	useP50 := true
	if opts.UseP50Cadence != nil {
		useP50 = *opts.UseP50Cadence
	}
	if opts.DisableP50Cadence {
		useP50 = false
	}

	j := &BatchJob{
		bw:         bw,
		model:      model,
		provider:   provider,
		onDeadline: opts.OnDeadline,
		deadlineS:  seconds(opts.Deadline),
		poll:       poll,
		cancel:     cancel,
		resultOf:   resultOf,
		succeeded:  succeeded,
		expired:    expired,
		// Floor and ceiling are the two guard rails; base is stored raw because
		// EVERY interval that reaches a sleep goes through clamp(), the ONE
		// place the floor and ceiling are applied (P7: one canonical site, so
		// the rate-limit floor cannot be half-removed).
		pollFloor:     maxF(0.001, floor),
		pollBase:      maxF(0.0, base),
		pollBackoff:   maxF(1.0, backoff),
		pollJitter:    minF(1.0, maxF(0.0, jitter)),
		useP50Cadence: useP50,
		clock:         clock,
		sleep:         sleep,
		rng:           rng,
	}
	j.pollCeiling = maxF(j.pollFloor, ceiling)
	return j
}

// --------------------------------------------------------------- lifecycle

// Submit runs the caller's batch-create callable and remembers the handle.
//
// create is a zero-argument callable that returns the provider's batch object -
// typically func() any { return client.Batches.Create(...) }. We call it, store
// what it returns, and start the deadline clock. We never inspect the payload it
// built; the handle is opaque to us except for the questions the poll/result
// hooks ask of it.
//
// A second Submit is a loud misuse: it does not clobber the first handle. To
// keep Submit ergonomic (it returns the handle for chaining) the double-submit
// guard records an error that the next Result/PollOnce surfaces, rather than
// returning an error here.
func (j *BatchJob) Submit(create func() any) any {
	j.mu.Lock()
	if j.haveSubmit {
		// A double submit is a misuse we must not paper over. Record it so the
		// next Result/PollOnce returns the error, and hand back the existing
		// handle rather than clobbering it.
		existing := j.handle
		j.submitErr = &BatchJobError{Msg: "this job was already submitted - create a new bw.Batch(...) for a second batch"}
		j.mu.Unlock()
		return existing
	}
	// Reserve the slot before running create() so a concurrent second Submit
	// sees haveSubmit=true and takes the misuse branch above rather than racing.
	j.haveSubmit = true
	j.mu.Unlock()

	// create() runs OUTSIDE the lock: it is the caller's own code and may be
	// slow, and holding mu across it would serialise unrelated jobs. Its result
	// is the only thing we store.
	handle := create()

	j.mu.Lock()
	j.handle = handle
	j.submittedAt = j.clock()
	j.mu.Unlock()
	return handle
}

// Result blocks until the batch finishes, or the deadline fires.
//
// Returns the batch result if it completed in time, otherwise the result of
// OnDeadline(). Idempotent: a second call returns the same result without
// re-waiting or re-reporting. Returns a non-nil error (*BatchJobError) if called
// before Submit, on a double-submit, or if the deadline fired with no
// OnDeadline to fall back to.
func (j *BatchJob) Result() (any, error) {
	j.mu.Lock()
	if j.submitErr != nil {
		err := j.submitErr
		j.mu.Unlock()
		return nil, err
	}
	if j.resolved {
		res := j.result
		j.mu.Unlock()
		return res, nil
	}
	if !j.haveSubmit {
		j.mu.Unlock()
		return nil, &BatchJobError{Msg: "Result() before Submit() - call job.Submit(func() any { return client.Batches.Create(...) }) first"}
	}
	j.mu.Unlock()

	completedInTime := j.wait()

	j.mu.Lock()
	succeeded := completedInTime && j.succeeded(j.handle)
	if succeeded {
		j.result = j.resultOf(j.handle)
		j.mu.Unlock()
		j.reportOutcome(false)
		j.mu.Lock()
		j.resolved = true
		res := j.result
		j.mu.Unlock()
		return res, nil
	}
	j.mu.Unlock()

	res, err := j.fallback(!completedInTime)
	if err != nil {
		return nil, err
	}
	j.mu.Lock()
	j.result = res
	j.resolved = true
	j.mu.Unlock()
	return res, nil
}

// --------------------------------------------------------- the poll loop
//
// #179 owns the wait. The contract Result() leans on is unchanged from #178:
//
//	wait() -> true  if the batch reached a terminal status before the deadline
//	                (Result then asks succeeded/expired what to do with it)
//	          false if the deadline arrived first
//	side:  it must NOT cancel, report, or fall back. Deciding what a false means
//	       is Result()'s job, so the waiting strategy stays independent of the
//	       deadline-guard policy.

// wait polls the batch until it is terminal or the deadline passes (#179).
//
// Exponential backoff with full jitter, floored so we never poll faster than
// the rate-limit floor and ceilinged so the interval does not run away. The
// first interval is seeded from the model's measured p50 when we have one, and
// from the fixed base when we do not - and reading the p50 fails open, so an
// unreachable batchwatch just means the fixed schedule.
//
// With no deadline set we wait indefinitely for a terminal status; the backoff
// ceiling bounds the request rate. With a deadline we return false the moment
// it passes so a long poll interval never overshoots the caller's promise.
func (j *BatchJob) wait() bool {
	seed := j.seedInterval()
	j.mu.Lock()
	j.interval = seed
	j.haveInterval = true
	j.mu.Unlock()

	for {
		state := j.pollStateLocked()
		if state != PollRunning {
			return true
		}
		if j.pastDeadline() {
			return false
		}
		j.sleep(j.sleepFor())
		j.mu.Lock()
		j.interval = j.advanceInterval(j.interval)
		j.mu.Unlock()
	}
}

// PollOnce takes one non-blocking step of the poll loop and reports the state.
//
// The non-blocking variant (card #179): an async or worker context can drive
// the wait itself instead of handing us a goroutine. Call it, read the returned
// PollState, and - if it is PollRunning - sleep NextInterval() (which we have
// already advanced) before the next call. Result() is still the way to get the
// value once a step returns a terminal state; this only reports where the batch
// is.
//
// Unlike Result this never sleeps and never falls back. Returns a non-nil error
// (*BatchJobError) if called before Submit or after a double-submit.
func (j *BatchJob) PollOnce() (PollState, error) {
	j.mu.Lock()
	if j.submitErr != nil {
		err := j.submitErr
		j.mu.Unlock()
		return PollFailed, err
	}
	if !j.haveSubmit {
		j.mu.Unlock()
		return PollFailed, &BatchJobError{Msg: "PollOnce() before Submit() - call job.Submit(func() any { return client.Batches.Create(...) }) first"}
	}
	j.mu.Unlock()

	j.ensureSeeded()

	state := j.pollStateLocked()
	if state == PollRunning {
		j.mu.Lock()
		j.interval = j.advanceInterval(j.interval)
		j.mu.Unlock()
	}
	return state, nil
}

// NextInterval is the seconds to sleep before the next PollOnce, jitter
// applied. Already includes the rate-limit floor and the jitter, so an async
// driver can sleep exactly this and match the blocking loop's cadence.
func (j *BatchJob) NextInterval() float64 {
	j.ensureSeeded()
	return j.sleepFor()
}

// ensureSeeded lazily seeds the first interval, doing the p50 network read
// outside the lock. Idempotent: only the first call (that finds haveInterval
// false) does the read and stores the seed.
func (j *BatchJob) ensureSeeded() {
	j.mu.Lock()
	already := j.haveInterval
	j.mu.Unlock()
	if already {
		return
	}
	seed := j.seedInterval()
	j.mu.Lock()
	if !j.haveInterval {
		j.interval = seed
		j.haveInterval = true
	}
	j.mu.Unlock()
}

// PollCount is how many times we have asked the batch whether it is done. This
// is the number that gets someone rate-limited (card #179 DoD 2), exposed for a
// caller - and a test - to assert a bound on.
func (j *BatchJob) PollCount() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.pollCount
}

// Expired is true once the batch was seen to reach the 24h expiry. A distinct
// terminal state, never folded into a timeout (card #179 DoD 4).
func (j *BatchJob) Expired() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.expiredFlag
}

// FellBack is true once the deadline guard has fired and the fallback was used.
func (j *BatchJob) FellBack() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.fellBack
}

// pollStateLocked asks the batch its state ONCE and classifies it, counting the
// poll. It takes mu itself around the shared-state writes.
func (j *BatchJob) pollStateLocked() PollState {
	j.mu.Lock()
	j.pollCount++
	handle := j.handle
	poll := j.poll
	expiredFn := j.expired
	succeededFn := j.succeeded
	j.mu.Unlock()

	if !poll(handle) {
		return PollRunning
	}
	if expiredFn(handle) {
		j.mu.Lock()
		j.expiredFlag = true
		j.mu.Unlock()
		return PollExpired
	}
	if succeededFn(handle) {
		return PollDone
	}
	return PollFailed
}

// ---------------------------------------------------- cadence + backoff
//
// The cadence helpers assume mu is held by the caller when they read/write
// j.interval fields, EXCEPT sleepFor/pastDeadline which take mu themselves
// because wait() calls them without the lock.

// seedInterval is the first poll interval: p50-informed when we can, fixed
// otherwise. Reads only immutable cadence fields and does the p50 network read
// itself, so it must NOT be called while holding mu.
func (j *BatchJob) seedInterval() float64 {
	base := j.pollBase
	if j.useP50Cadence {
		if p50, ok := j.measuredP50(); ok && p50 > 0 {
			base = p50 * pollP50Fraction
		}
	}
	return j.clamp(base)
}

// advanceInterval is exponential backoff, clamped to the ceiling. Caller holds
// mu (it only reads immutable cadence fields).
func (j *BatchJob) advanceInterval(interval float64) float64 {
	return j.clamp(interval * j.pollBackoff)
}

// clamp is the ONE place the floor and ceiling are applied.
func (j *BatchJob) clamp(interval float64) float64 {
	return maxF(j.pollFloor, minF(j.pollCeiling, interval))
}

// measuredP50 is the model's measured p50 queue time in seconds, or (0, false).
//
// Reuses the client's existing read of /v1/wait (WaitNow) - no new route, no new
// payload field. Fails open by construction: WaitNow already swallows every
// error and returns nil when it cannot answer. A false means "poll on the fixed
// schedule", never "stop polling".
func (j *BatchJob) measuredP50() (float64, bool) {
	info := j.bw.WaitNow(context.Background(), j.model, j.provider, "batch")
	if info == nil {
		return 0, false
	}
	for _, key := range []string{"p50_s", "observed_wait_s", "planning_wait_s"} {
		if v, ok := info[key].(float64); ok {
			return v, true
		}
	}
	return 0, false
}

// pastDeadline reports whether the deadline has passed. Takes mu.
func (j *BatchJob) pastDeadline() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	d, ok := j.deadlineS.(float64)
	if !ok {
		return false
	}
	return (j.clock() - j.submittedAt) >= d
}

// sleepFor computes the jittered sleep before the next poll, clamped to the
// deadline. Full jitter: the actual sleep is drawn uniformly from
// [max(floor, (1-jitter)*interval), interval]. interval is already floored (it
// comes from clamp()), and we floor the window bottom too, so jitter can spread
// a fleet that all submitted at once without any client ever dipping under the
// rate-limit floor. Then we clamp to the deadline so a coarse interval never
// overshoots the guard. Takes mu.
func (j *BatchJob) sleepFor() float64 {
	j.mu.Lock()
	interval := j.interval
	if !j.haveInterval {
		interval = j.clamp(j.pollBase)
	}
	floor := j.pollFloor
	jitter := j.pollJitter
	clock := j.clock
	submittedAt := j.submittedAt
	deadlineS := j.deadlineS
	rng := j.rng
	j.mu.Unlock()

	low := maxF(floor, interval*(1.0-jitter))
	delay := low + (interval-low)*rng()
	d, ok := deadlineS.(float64)
	if !ok {
		return delay
	}
	remaining := d - (clock() - submittedAt)
	return maxF(0.0, minF(delay, remaining))
}

// ------------------------------------------------------------- fallback

// fallback cancels the batch, runs the sync fallback, and reports the outcome.
// Reached when the batch missed its deadline OR finished in a non-success
// terminal state (failed / expired). Either way the caller still needs an
// answer, so we run OnDeadline and return its result.
func (j *BatchJob) fallback(timedOut bool) (any, error) {
	j.mu.Lock()
	j.fellBack = true
	handle := j.handle
	cancel := j.cancel
	onDeadline := j.onDeadline
	expiredFlag := j.expiredFlag
	j.mu.Unlock()

	// Best-effort cancel first, so we are not paying for a batch nobody will
	// read. A panic from a broken provider cancel is swallowed - the fallback
	// matters more.
	func() {
		defer func() { _ = recover() }()
		cancel(handle)
	}()

	if onDeadline == nil {
		return nil, &BatchJobError{Msg: "the batch " + whyFallback(timedOut, expiredFlag) +
			" but no OnDeadline fallback was given - pass OnDeadline: func() any { return client.Chat.Completions.Create(...) } to bw.Batch(...)"}
	}

	// Report BEFORE running the fallback: the outcome is already known (the
	// batch would have missed), and the report goes out on a background
	// goroutine, so it costs the caller's own call nothing.
	j.reportOutcome(true)
	return onDeadline(), nil
}

// reportOutcome records the prediction outcome down the existing #101 accuracy
// path. A deadline fallback IS the server's run_sync case: "batching would have
// missed, so running synchronously was the right call". #101 already carries
// exactly that - acted_verdict=false plus the deadline_s - attached to a
// completion measurement. A batch that completed in time is the run_batch hit
// (acted_verdict=true). Reporting both sides keeps the accuracy number honest.
//
// Failing to report must never affect the caller's job: this rides the same
// background goroutine and fail-open contract as Track().
func (j *BatchJob) reportOutcome(fellBack bool) {
	j.mu.Lock()
	model := j.model
	provider := j.provider
	deadlineS := j.deadlineS
	j.mu.Unlock()
	j.bw.recordJobOutcome(model, provider, !fellBack, deadlineS)
}

// recordJobOutcome reports a deadline-guard outcome down the existing #101 path.
//
// The deadline guard is a ShouldBatch-style prediction carried out: when it
// falls back, the outcome is the server's run_sync case. #101 already carries a
// completion measurement bearing acted_verdict and deadline_s, which the server
// judges against its own measured duration. So we seed the same per-model advice
// slot ShouldBatch writes (percentiles nil, never invented - rule #30) and emit
// a completion through the SAME Track path - no second reporter, no new route.
func (bw *Batchwatch) recordJobOutcome(model, provider string, actedVerdict bool, deadlineS any) {
	bw.adviceMu.Lock()
	if bw.adviceByModel == nil {
		bw.adviceByModel = map[string]*modelAdvice{}
	}
	bw.adviceByModel[model] = &modelAdvice{
		actedVerdict: actedVerdict,
		deadlineS:    deadlineS,
		quotedP50S:   nil,
		quotedP90S:   nil,
	}
	bw.adviceMu.Unlock()

	t := bw.Track(model, TrackOpts{Provider: provider, Mode: "batch"})
	t.Done(DoneOpts{})
}

// ------------------------------------------------- partial completion (#180)

// BatchResult is the split of a batch into landed / failed / expired (#180).
//
// A real batch is three sets, not one: requests that landed, requests that
// failed per-request, and requests still outstanding when the 24h expiry hit.
// Reporting only "completed" loses the last two, which is exactly where silent
// data loss lives. This object carries the three sets, their counts, and the
// per-request ids, and - because provider ordering is not guaranteed - is built
// by mapping on custom_id, never by index.
type BatchResult struct {
	Job         *BatchJob
	LandedIDs   []string
	FailedIDs   []string
	ExpiredIDs  []string
	resultsByID map[string]any
}

// Landed is the count of requests that landed.
func (r *BatchResult) Landed() int { return len(r.LandedIDs) }

// Failed is the count of requests that failed per-request.
func (r *BatchResult) Failed() int { return len(r.FailedIDs) }

// ExpiredCount is the count of requests outstanding at the 24h expiry.
func (r *BatchResult) ExpiredCount() int { return len(r.ExpiredIDs) }

// Total is the count of all submitted requests the split accounts for.
func (r *BatchResult) Total() int { return r.Landed() + r.Failed() + r.ExpiredCount() }

// Complete is true only when every submitted request landed. No silent success:
// a job with anything failed or outstanding at expiry is NOT complete (card
// #180 DoD 5). This is the property a caller checks before treating the batch as
// done.
func (r *BatchResult) Complete() bool {
	return r.Total() > 0 && r.Failed() == 0 && r.ExpiredCount() == 0
}

// ResultFor is the caller's own landed result for one custom_id, or nil. The
// map-back the naive zip gets wrong: a lookup by id, so out-of-order provider
// results still reach the right caller object.
func (r *BatchResult) ResultFor(customID string) any {
	if r.resultsByID == nil {
		return nil
	}
	return r.resultsByID[customID]
}

// Split separates the batch into landed / failed / expired, mapped by
// custom_id.
//
// results is the per-request outcomes the caller downloaded from THEIR provider
// (we never fetch content). Each item is a map carrying a "custom_id" and either
// a success or an error - the shape the OpenAI/Anthropic batch output lines
// already have. customIDs is the full set the caller SUBMITTED; any id in it
// that has no result line is expired (outstanding at the 24h cutoff). Mapping is
// by custom_id, never by index: provider result ordering is not guaranteed, and
// a zip-by-index is wrong in a way that shows up as mislabelled data.
//
// Pass nil for both and we read the whole-batch terminal status off the handle
// instead - a whole-batch expiry becomes an all-expired result, a whole-batch
// failure an all-failed one.
func (j *BatchJob) Split(results []any, customIDs []string) *BatchResult {
	return batchResultFrom(j, results, customIDs)
}

// Markers for the coarse whole-batch split and an unmappable result line. Kept
// distinct from any real caller custom_id.
const (
	wholeBatchMarker = "__batchwatch_whole_batch__"
	unmappedMarker   = "__batchwatch_unmapped__"
)

// batchResultFrom builds the split from per-request outcomes, or from the handle
// status when both are nil.
func batchResultFrom(job *BatchJob, results []any, customIDs []string) *BatchResult {
	if results == nil && customIDs == nil {
		return batchResultFromHandle(job)
	}

	seen := map[string]any{}
	var landed, failed []string
	for _, item := range results {
		cid, ok := customIDOf(item)
		if !ok {
			// A line we cannot map is not silently dropped into "landed" - that
			// would be the zip-by-index mistake in another guise. It counts as
			// failed so the caller sees the reconciliation gap.
			failed = append(failed, unmappedMarker)
			continue
		}
		seen[cid] = item
		if isError(item) {
			failed = append(failed, cid)
		} else {
			landed = append(landed, cid)
		}
	}

	// Anything submitted but never returned is outstanding at expiry.
	var submitted []string
	if customIDs != nil {
		submitted = customIDs
	} else {
		for cid := range seen {
			submitted = append(submitted, cid)
		}
	}
	var expired []string
	for _, cid := range submitted {
		if _, ok := seen[cid]; !ok {
			expired = append(expired, cid)
		}
	}

	resultsByID := map[string]any{}
	landedReal := make([]string, 0, len(landed))
	for _, cid := range landed {
		if cid == unmappedMarker {
			continue
		}
		landedReal = append(landedReal, cid)
		resultsByID[cid] = seen[cid]
	}

	return &BatchResult{
		Job:         job,
		LandedIDs:   landedReal,
		FailedIDs:   failed,
		ExpiredIDs:  expired,
		resultsByID: resultsByID,
	}
}

// batchResultFromHandle is the coarse split from the whole-batch terminal
// status: an expired handle is all-expired, a non-success terminal handle
// all-failed, a success all-landed. There are no ids to list at this
// granularity, so the sets carry a single whole-batch marker each.
func batchResultFromHandle(job *BatchJob) *BatchResult {
	job.mu.Lock()
	handle := job.handle
	succeededFn := job.succeeded
	expiredFlag := job.expiredFlag
	job.mu.Unlock()

	if defaultExpired(handle) || expiredFlag {
		return &BatchResult{Job: job, LandedIDs: nil, FailedIDs: nil, ExpiredIDs: []string{wholeBatchMarker}}
	}
	if succeededFn(handle) {
		return &BatchResult{Job: job, LandedIDs: []string{wholeBatchMarker}, FailedIDs: nil, ExpiredIDs: nil}
	}
	return &BatchResult{Job: job, LandedIDs: nil, FailedIDs: []string{wholeBatchMarker}, ExpiredIDs: nil}
}

// RetryFailed resubmits ONLY the failed subset, once, with an idempotency key.
//
// resubmit is a callable the caller hands us - resubmit(failedIDs) - that
// recreates a batch over just those ids. Same epic rule: we take the callable,
// never the payload. We call it with the list of failed custom_ids and remember
// the handle it returns as a fresh child job.
//
// Idempotent by construction: calling it twice submits ONE retry. Duplicating a
// 20,000-request job is an expensive failure, so the key is the sorted set of
// failed ids - a pure function of WHAT is being retried, not of when. A second
// call with the same failure set returns the same child without resubmitting; a
// genuinely different failure set is a different retry and does submit.
//
// Returns the child *BatchJob, or nil when there is nothing to retry (an empty
// failure set is a no-op, not an empty batch).
func (j *BatchJob) RetryFailed(resubmit func(failedIDs []string) any, result *BatchResult) *BatchJob {
	res := result
	if res == nil {
		res = j.Split(nil, nil)
	}
	failedIDs := append([]string{}, res.FailedIDs...)
	sort.Strings(failedIDs)
	if len(failedIDs) == 0 {
		return nil
	}
	key := strings.Join(failedIDs, "\x00")

	j.mu.Lock()
	if j.retries == nil {
		j.retries = map[string]*BatchJob{}
	}
	if existing, ok := j.retries[key]; ok {
		j.mu.Unlock()
		return existing
	}
	model := j.model
	provider := j.provider
	onDeadline := j.onDeadline
	j.mu.Unlock()

	child := j.bw.Batch(model, JobOpts{Deadline: "", OnDeadline: onDeadline, Provider: provider})
	child.Submit(func() any { return resubmit(append([]string{}, failedIDs...)) })

	j.mu.Lock()
	// Re-check under the lock in case a concurrent RetryFailed raced us; the
	// first writer wins and we discard our child (it was only Submit()-ed, no
	// network yet beyond the caller's own resubmit, which is idempotent by the
	// key contract the caller owns).
	if j.retries == nil {
		j.retries = map[string]*BatchJob{}
	}
	if existing, ok := j.retries[key]; ok {
		j.mu.Unlock()
		return existing
	}
	j.retries[key] = child
	j.mu.Unlock()
	return child
}

// ----------------------------------------------------------- duck-typed helpers

// customIDOf reads the custom_id of a provider result line, or ("", false).
// Reads item["custom_id"] - the field OpenAI and Anthropic both round-trip on a
// batch line. Nothing else is read; we never touch the request or response body.
func customIDOf(item any) (string, bool) {
	if m, ok := item.(map[string]any); ok {
		if cid, ok := m["custom_id"].(string); ok {
			return cid, true
		}
	}
	return "", false
}

// isError reports whether a per-request line failed. A batch output line carries
// a non-null "error" on failure, or a "response" with a non-2xx "status_code".
// We read only those envelope fields - never the body.
func isError(item any) bool {
	m, ok := item.(map[string]any)
	if !ok {
		return false
	}
	if e := m["error"]; e != nil {
		return true
	}
	if resp, ok := m["response"].(map[string]any); ok {
		if code, ok := numAsFloat(resp["status_code"]); ok {
			return !(code >= 200 && code < 300)
		}
	}
	return false
}

// numAsFloat reads a JSON number (float64) or a Go int as a float64.
func numAsFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	}
	return 0, false
}

func whyFallback(timedOut, expired bool) string {
	if timedOut {
		return "missed its deadline"
	}
	if expired {
		return "expired (24h)"
	}
	return "did not succeed"
}

// ----------------------------------------------------------- small numeric utils

// FloatP returns a pointer to f. Use it for the optional cadence knobs whose
// zero value is meaningful - notably JobOpts.PollJitter, where FloatP(0) forces
// a fixed schedule and a nil leaves the 0.5 default.
func FloatP(f float64) *float64 { return &f }

func maxF(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func minF(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}

// monotonicSeconds is the production clock seam: a monotonic reading in seconds.
func monotonicSeconds() float64 {
	return float64(time.Now().UnixNano()) / float64(time.Second)
}

// sleepSeconds is the production sleep seam.
func sleepSeconds(seconds float64) {
	if seconds <= 0 {
		return
	}
	time.Sleep(time.Duration(seconds * float64(time.Second)))
}
