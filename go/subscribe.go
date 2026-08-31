package batchwatch

// Subscribing to outcome alerts from the client.
//
// The server route is per-key: all three calls carry the caller's Bearer token,
// and without a key there is no one to bind the subscription to. So - like the
// read-own routes, and unlike the measurement path - these methods do NOT fail
// open: they return a clear *BatchwatchAuthError rather than a silent no-op a
// user who thinks he subscribed would misread as success.
//
// The response shapes are the server's rows, returned VERBATIM: Subscribe hands
// back the created row (with a plaintext secret ONLY when the server made it up
// itself, shown once), Subscriptions unwraps {"subscriptions": [...]} into the
// list itself, and Unsubscribe hands back {"id", "revoked"} - exactly as the
// server sent them, a map[string]any, nothing renamed.

import (
	"context"
	"strconv"
)

// SubscribeOpts configure a subscription. The zero value is a webhook/slack
// subscription over all providers, all models, all severities. Every optional
// field is omitted from the request body when empty, exactly like the Python
// client's None-skipping: a field that is not set is not sent.
type SubscribeOpts struct {
	// Secret applies only to a webhook. Leave it empty and the server makes one
	// itself and returns the plaintext ONCE in the "secret" field of the reply -
	// read it there and configure your receiver, it never comes again.
	Secret string
	// Providers is a comma-string ("openai,anthropic") or empty for all.
	Providers string
	// Models is a comma-string or empty for all.
	Models string
	// MinSeverity is "degraded" or "severe", or empty for all.
	MinSeverity string
}

// Subscribe subscribes to outcome alerts for THIS key and returns the row.
//
// channel is "webhook" or "slack", target an https-URL. Requires a key.
//
// Unlike the measurement path this does NOT fail open: subscribing is an
// explicit action against a per-key route, so without a key it returns a
// *BatchwatchAuthError and makes no network call rather than silently pretend.
func (bw *Batchwatch) Subscribe(ctx context.Context, channel, target string, opts SubscribeOpts) (map[string]any, error) {
	if err := bw.requireKey("Subscribe"); err != nil {
		return nil, err
	}
	body := map[string]any{"channel": channel, "target": target}
	// Only fields the caller actually set land in the body - an empty string is
	// "unset" and is dropped, never sent, matching the Python None-skip.
	if opts.Secret != "" {
		body["secret"] = opts.Secret
	}
	if opts.Providers != "" {
		body["providers"] = opts.Providers
	}
	if opts.Models != "" {
		body["models"] = opts.Models
	}
	if opts.MinSeverity != "" {
		body["min_severity"] = opts.MinSeverity
	}
	return bw.call(ctx, "/v1/subscriptions", "POST", body, 0, "")
}

// Subscriptions returns THIS key's active subscriptions as a list. Requires a
// key. Never carries the secret.
//
// GET /v1/subscriptions answers {"subscriptions": [...]}; this method unwraps
// the envelope and hands back the list itself, each row verbatim. An empty or
// absent list comes back as an empty slice, never nil-vs-present confusion.
//
// Like Subscribe this does NOT fail open: without a key it returns a
// *BatchwatchAuthError and makes no network call.
func (bw *Batchwatch) Subscriptions(ctx context.Context) ([]map[string]any, error) {
	if err := bw.requireKey("Subscriptions"); err != nil {
		return nil, err
	}
	r, err := bw.call(ctx, "/v1/subscriptions", "GET", nil, 0, "")
	if err != nil {
		return nil, err
	}
	out := []map[string]any{}
	if r == nil {
		return out, nil
	}
	list, ok := r["subscriptions"].([]any)
	if !ok {
		return out, nil
	}
	for _, item := range list {
		if row, ok := item.(map[string]any); ok {
			out = append(out, row)
		}
	}
	return out, nil
}

// Unsubscribe revokes one of your OWN subscriptions by numeric id and returns
// the response ({"id", "revoked"}). Requires a key.
//
// Like Subscribe this does NOT fail open: without a key it returns a
// *BatchwatchAuthError and makes no network call.
func (bw *Batchwatch) Unsubscribe(ctx context.Context, id int64) (map[string]any, error) {
	if err := bw.requireKey("Unsubscribe"); err != nil {
		return nil, err
	}
	return bw.call(ctx, "/v1/subscriptions/"+strconv.FormatInt(id, 10), "DELETE", nil, 0, "")
}
