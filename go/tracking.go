package batchwatch

import (
	"context"
	"sync"
	"time"
)

// idWait is how long the finish waits for the start call's id to land. Only
// the background goroutine waits - the caller is long gone.
const idWait = 3 * time.Second

// Tracking is the handle for one measurement in flight. Returned by Track().
//
// A Tracking is safe to Done() from any goroutine; Done() is idempotent.
type Tracking struct {
	bw          *Batchwatch
	payload     map[string]any
	inputTokens *int
	t0          time.Time

	mu       sync.Mutex
	id       string
	idReady  chan struct{} // closed once the start call resolves
	finished bool
}

func newTracking(bw *Batchwatch, model string, opts TrackOpts) *Tracking {
	provider := opts.Provider
	if provider == "" {
		provider = "openai"
	}
	mode := opts.Mode
	if mode == "" {
		mode = "batch"
	}
	requests := 1
	if opts.Requests != nil {
		requests = *opts.Requests
	}
	var endpoint any
	if opts.Endpoint != "" {
		endpoint = opts.Endpoint
	} else {
		endpoint = nil
	}

	t := &Tracking{
		bw: bw,
		payload: map[string]any{
			"provider": provider,
			"model":    model,
			"mode":     mode,
			"requests": requests,
			"endpoint": endpoint,
		},
		inputTokens: opts.InputTokens,
		t0:          time.Now(),
		idReady:     make(chan struct{}),
	}

	if !bw.Enabled {
		close(t.idReady) // nothing to wait for
		return t
	}

	t.start()
	return t
}

func (t *Tracking) start() {
	// Build the start body now, on the caller's goroutine, so the timestamp
	// is the real submission time.
	body := Scrub(t.merge(map[string]any{
		"input_tokens": intOrNil(t.inputTokens),
		"started_at":   iso(t.t0),
	}))

	idem := idemStart(body)
	t.bw.background(func() {
		defer close(t.idReady)
		r, err := t.bw.call(context.Background(), "/v1/calls", "POST", body, 0, idem)
		if err != nil {
			t.bw.onError(err)
			return
		}
		if r != nil {
			if id, ok := r["id"].(string); ok {
				t.mu.Lock()
				t.id = id
				t.mu.Unlock()
			}
			t.bw.maybeDrainSpool(context.Background())
		}
	})
}

// Started updates the token count when it is only known after submission.
func (t *Tracking) Started(inputTokens int) {
	t.mu.Lock()
	t.inputTokens = &inputTokens
	t.mu.Unlock()
}

// DoneOpts close a measurement. OutputTokens is a *int: leave it nil when you
// do not know it and it is sent as null, never 0.
type DoneOpts struct {
	// OutputTokens stays null when nil. It is never defaulted to zero: zero
	// is a measurement, absence is not, and the server prices them
	// differently on purpose. Use Int(0) to send an explicit zero.
	OutputTokens *int
	// Status defaults to "completed". Others: failed, expired, cancelled,
	// abandoned.
	Status string
	// TTFBMs is sent only when non-nil.
	TTFBMs *int
}

// Done closes the measurement. Safe to call more than once; only the first
// call does anything.
func (t *Tracking) Done(opts DoneOpts) {
	t.mu.Lock()
	if t.finished {
		t.mu.Unlock()
		return
	}
	t.finished = true
	inputTokens := t.inputTokens
	t.mu.Unlock()

	end := time.Now()
	status := opts.Status
	if status == "" {
		status = "completed"
	}
	// nil, not 0: if the caller omitted the number the server must see
	// absence. Zero is a measured number and means something entirely
	// different.
	outputTokens := opts.OutputTokens

	// Verdict-accuracy (#101): the latest advice for THIS model, attached to
	// the completion. No advice -> empty map -> the fields are dropped.
	model, _ := t.payload["model"].(string)
	adviceFields := outcomeFields(t.bw.latestAdvice(model))

	t.bw.background(func() {
		// Wait briefly for the id from the start call.
		select {
		case <-t.idReady:
		case <-time.After(idWait):
		}
		t.mu.Lock()
		id := t.id
		t.mu.Unlock()

		fullExtra := map[string]any{
			"input_tokens":  intOrNil(inputTokens),
			"output_tokens": intOrNil(outputTokens),
			"status":        status,
			"started_at":    iso(t.t0),
			"ended_at":      iso(end),
			"ttfb_ms":       intOrNil(opts.TTFBMs),
		}
		for k, v := range adviceFields {
			fullExtra[k] = v
		}
		full := Scrub(t.merge(fullExtra))

		if id != "" {
			patchBody := map[string]any{
				"status":        status,
				"output_tokens": intOrNil(outputTokens),
				"ttfb_ms":       intOrNil(opts.TTFBMs),
				"ended_at":      iso(end),
			}
			for k, v := range adviceFields {
				patchBody[k] = v
			}
			patch := Scrub(patchBody)
			// No idempotency key: PATCH /v1/calls/{id} is not one of the
			// server's idempotent write routes (the id already addresses the
			// row). A key here would imply protection the route does not give.
			_, err := t.bw.call(context.Background(), "/v1/calls/"+id, "PATCH", patch, 0, "")
			if err == nil {
				return
			}
			// The server already has the start. A spooled resubmission can
			// therefore give a duplicate if the PATCH arrived anyway - chosen
			// deliberately: a duplicate can be seen in the dataset, a lost
			// measurement cannot.
			t.bw.onError(err)
			t.bw.spoolMeasurement(full)
			return
		}

		// The start call never landed. Send the whole measurement at once.
		// The key is derived from the measurement, so a later spool replay of
		// this record carries the SAME key and is deduped (#30).
		_, err := t.bw.call(context.Background(), "/v1/calls/complete", "POST", full, 0, idemComplete([]Record{full}))
		if err != nil {
			t.bw.onError(err)
			t.bw.spoolMeasurement(full)
		}
	})
}

// Failed records the job as not completed. An unfinished wait is not a wait.
func (t *Tracking) Failed(status string) {
	if status == "" {
		status = "failed"
	}
	t.Done(DoneOpts{Status: status})
}

// merge returns a copy of the base body with extra keys folded in. The caller
// still passes the result through Scrub.
func (t *Tracking) merge(extra map[string]any) map[string]any {
	out := make(map[string]any, len(t.payload)+len(extra))
	for k, v := range t.payload {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

// intOrNil turns a *int into a value the JSON encoder writes as either the
// number or a literal null. A nil *int becomes JSON null; Int(0) stays 0. The
// whole point of the token-pointer discipline lives here.
func intOrNil(p *int) any {
	if p == nil {
		return nil
	}
	return *p
}

var (
	shared   *Batchwatch
	sharedMu sync.Mutex
)

// Track is a shortcut using a shared default client, for getting started
// fast.
func Track(model string, opts TrackOpts) *Tracking {
	sharedMu.Lock()
	if shared == nil {
		shared = New(Options{})
	}
	bw := shared
	sharedMu.Unlock()
	return bw.Track(model, opts)
}
