package batchwatch

// Reading your own contributions and key status.
//
// Both routes are per-key: they carry the caller's Bearer token, and without a
// key there is nothing to read. So - like a subscription would, and unlike the
// measurement path - they do NOT fail open. The measurement path swallows every
// error so a broken batchwatch never touches the caller's job; but a read with
// no key is not a transient failure to hide, it is a request that can never be
// answered. A silent empty answer would be misread as "no contributions", so we
// return a clear error instead (BatchwatchAuthError) rather than pretend.
//
// The response shapes are the server's rows, returned VERBATIM. Nothing is
// renamed: MyCalls hands back {"label","count","next","calls":[...],"note"} and
// KeyStatus hands back {"label","tier","contributing",...,"quota":{...}} exactly
// as the server sent them - the same as every other decoded reply in this
// client, a map[string]any.

import (
	"context"
	"net/url"
	"strconv"
)

// BatchwatchAuthError is returned when an action REQUIRES a key and none is set.
//
// The measurement path fails open - with no key it degrades silently, because a
// missing telemetry call must never stand in the way of the caller's job. But
// reading your own calls or key status is an explicit request against a per-key
// route: here a silent empty answer would be a lie - the caller would read it as
// "nothing there", when the truth is "we could not even ask". So we say it out
// loud instead.
type BatchwatchAuthError struct {
	// Action is the method that needed a key (e.g. "MyCalls").
	Action string
}

func (e *BatchwatchAuthError) Error() string {
	return "batchwatch: " + e.Action + " requires a key - set Token or $BATCHWATCH_TOKEN"
}

// requireKey returns a BatchwatchAuthError if there is no token, else nil. The
// read routes are per-key - without one there is no key whose rows to return.
func (bw *Batchwatch) requireKey(action string) error {
	if bw.Token == "" {
		return &BatchwatchAuthError{Action: action}
	}
	return nil
}

// MyCalls returns the measurements THIS key has contributed. Requires a key.
//
// GET /v1/calls/mine returns everything the service holds that came from your
// key - the only readback there is: there is no route to a single call by id,
// and none to anyone else's rows. Use it to confirm a measurement landed after
// Track()/Done() or FlushSpool().
//
// The server's row comes back VERBATIM: {"label","count","next",
// "calls":[...],"note"}. next is a ready-made relative URL for the following
// page (nil on the last), keyed on started_server so a walk cannot skip a row
// that arrives mid-walk. Nothing is renamed.
//
// after takes unix seconds and returns only rows whose started_server is
// strictly greater; limit is clamped server-side to 1-1000 (default 500). Both
// are optional: 0 means "unset" and is omitted from the query string, so a
// first-page call sends no query at all.
//
// Like a subscription, this does NOT fail open: with no key it returns a
// *BatchwatchAuthError and makes no network call, rather than an empty answer a
// caller would misread as "no contributions".
func (bw *Batchwatch) MyCalls(ctx context.Context, after, limit int64) (map[string]any, error) {
	if err := bw.requireKey("MyCalls"); err != nil {
		return nil, err
	}
	q := url.Values{}
	if after != 0 {
		q.Set("after", strconv.FormatInt(after, 10))
	}
	if limit != 0 {
		q.Set("limit", strconv.FormatInt(limit, 10))
	}
	path := "/v1/calls/mine"
	if qs := q.Encode(); qs != "" {
		path += "?" + qs
	}
	return bw.call(ctx, path, "GET", nil, 0, "")
}

// KeyStatus returns THIS key's tier, contribution status and quota. Requires a
// key.
//
// GET /v1/keys/current returns the row VERBATIM: {"label","tier","contributing",
// "recent_measurements","required","window_days","delayed_by_s","live",
// "quota":{"calls_used","calls_limit","calls_left","window"}}. tier is the
// effective tier derived from your measurements; quota reports the calls window
// for the gated routes. Nothing is renamed.
//
// Like MyCalls, this does NOT fail open: with no key there is no key to
// describe, so it returns a *BatchwatchAuthError and makes no network call.
func (bw *Batchwatch) KeyStatus(ctx context.Context) (map[string]any, error) {
	if err := bw.requireKey("KeyStatus"); err != nil {
		return nil, err
	}
	return bw.call(ctx, "/v1/keys/current", "GET", nil, 0, "")
}
