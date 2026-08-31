package batchwatch

// Subscribing to outcome alerts from the client.
//
// The server route is per-key: all three calls carry the caller's Bearer token,
// and without a key there is no one to bind the subscription to. That is why
// THESE methods do NOT fail open like the measurement path - they return a clear
// *BatchwatchAuthError, so a user who thinks he subscribed is not left silently
// without one.
//
// The response shapes are taken verbatim from the documented contract on
// /v1/subscriptions: POST returns the created row (with a plaintext secret ONLY
// when the server made it up itself), GET wraps the list in
// {"subscriptions": [...]}, DELETE answers {id, revoked}.

import (
	"context"
	"errors"
	"testing"
	"time"
)

const generatedSecret = "whsec_the_server_made_this_one_up_once"

func TestSubscribePostsThePathAndBodyAndReturnsTheRow(t *testing.T) {
	s := startFakeServer(t)
	s.replies["/v1/subscriptions"] = map[string]any{
		"id": 5, "channel": "webhook", "target": "https://example.com/hook",
		"providers": []any{"openai"}, "models": nil, "min_severity": "severe",
		"created_at": 111, "has_secret": true,
		"secret":      generatedSecret,
		"secret_note": "stored encrypted; shown only here and never again",
	}
	bw := New(Options{BaseURL: s.URL, Token: "tk_test", Timeout: 2 * time.Second, SpoolDisabled: true})

	r, err := bw.Subscribe(context.Background(), "webhook", "https://example.com/hook",
		SubscribeOpts{Providers: "openai", MinSeverity: "severe"})
	if err != nil {
		t.Fatalf("Subscribe returned an error: %v", err)
	}
	// We got the row back - including the one-time secret the server generated.
	if r["id"] != 5.0 {
		t.Fatalf("id = %v, want 5", r["id"])
	}
	if r["secret"] != generatedSecret {
		t.Fatalf("secret = %v, want the generated secret", r["secret"])
	}

	calls := s.callsTo("/v1/subscriptions", "POST")
	if len(calls) != 1 {
		t.Fatalf("expected exactly one POST /v1/subscriptions, got %d", len(calls))
	}
	if calls[0].Path != "/v1/subscriptions" {
		t.Fatalf("path = %q, want /v1/subscriptions", calls[0].Path)
	}
	if auth := calls[0].Headers.Get("authorization"); auth != "Bearer tk_test" {
		t.Fatalf("authorization = %q, want Bearer tk_test", auth)
	}
	// The body is built ONLY from the fields that are set.
	body, ok := calls[0].Body.(map[string]any)
	if !ok {
		t.Fatalf("body was %T, not an object", calls[0].Body)
	}
	want := map[string]any{
		"channel": "webhook", "target": "https://example.com/hook",
		"providers": "openai", "min_severity": "severe",
	}
	if len(body) != len(want) {
		t.Fatalf("body has %d keys, want %d: %v", len(body), len(want), body)
	}
	for k, v := range want {
		if body[k] != v {
			t.Fatalf("body[%q] = %v, want %v", k, body[k], v)
		}
	}
	if _, ok := body["secret"]; ok {
		t.Fatal("unset secret was sent")
	}
	if _, ok := body["models"]; ok {
		t.Fatal("unset models was sent")
	}
}

func TestSubscribeSlackWithoutSecret(t *testing.T) {
	s := startFakeServer(t)
	s.replies["/v1/subscriptions"] = map[string]any{
		"id": 6, "channel": "slack", "target": "https://hooks.slack.com/x",
		"providers": nil, "models": nil, "min_severity": nil,
		"created_at": 222, "has_secret": false,
	}
	bw := New(Options{BaseURL: s.URL, Token: "tk_test", Timeout: 2 * time.Second, SpoolDisabled: true})

	r, err := bw.Subscribe(context.Background(), "slack", "https://hooks.slack.com/x", SubscribeOpts{})
	if err != nil {
		t.Fatalf("Subscribe returned an error: %v", err)
	}
	if r["channel"] != "slack" {
		t.Fatalf("channel = %v, want slack", r["channel"])
	}
	if r["has_secret"] != false {
		t.Fatalf("has_secret = %v, want false", r["has_secret"])
	}

	// Slack never gets a secret - and we do not send the field either.
	body := s.callsTo("/v1/subscriptions", "POST").last().Body.(map[string]any)
	if len(body) != 2 || body["channel"] != "slack" || body["target"] != "https://hooks.slack.com/x" {
		t.Fatalf("body = %v, want just channel+target", body)
	}
}

func TestSubscriptionsGetsTheList(t *testing.T) {
	s := startFakeServer(t)
	s.replies["/v1/subscriptions"] = map[string]any{"subscriptions": []any{
		map[string]any{"id": 1, "channel": "webhook", "target": "https://a.example/h",
			"has_secret": true},
		map[string]any{"id": 2, "channel": "slack", "target": "https://hooks.slack.com/y",
			"providers": []any{"openai"}, "min_severity": "degraded", "has_secret": false},
	}}
	bw := New(Options{BaseURL: s.URL, Token: "tk_test", Timeout: 2 * time.Second, SpoolDisabled: true})

	subs, err := bw.Subscriptions(context.Background())
	if err != nil {
		t.Fatalf("Subscriptions returned an error: %v", err)
	}
	// The method unwraps {"subscriptions": [...]} and returns the list itself.
	if len(subs) != 2 {
		t.Fatalf("got %d subscriptions, want 2", len(subs))
	}
	if subs[0]["id"] != 1.0 || subs[1]["id"] != 2.0 {
		t.Fatalf("ids = %v, %v, want 1, 2", subs[0]["id"], subs[1]["id"])
	}

	calls := s.callsTo("/v1/subscriptions", "GET")
	if len(calls) != 1 {
		t.Fatalf("expected exactly one GET /v1/subscriptions, got %d", len(calls))
	}
	if auth := calls[0].Headers.Get("authorization"); auth != "Bearer tk_test" {
		t.Fatalf("authorization = %q, want Bearer tk_test", auth)
	}
}

func TestSubscriptionsEmptyListWhenNoneExist(t *testing.T) {
	s := startFakeServer(t)
	s.replies["/v1/subscriptions"] = map[string]any{"subscriptions": []any{}}
	bw := New(Options{BaseURL: s.URL, Token: "tk_test", Timeout: 2 * time.Second, SpoolDisabled: true})

	subs, err := bw.Subscriptions(context.Background())
	if err != nil {
		t.Fatalf("Subscriptions returned an error: %v", err)
	}
	if len(subs) != 0 {
		t.Fatalf("got %d subscriptions, want 0", len(subs))
	}
}

func TestUnsubscribeDeletesByID(t *testing.T) {
	s := startFakeServer(t)
	s.replies["/v1/subscriptions/7"] = map[string]any{"id": 7, "revoked": true}
	bw := New(Options{BaseURL: s.URL, Token: "tk_test", Timeout: 2 * time.Second, SpoolDisabled: true})

	r, err := bw.Unsubscribe(context.Background(), 7)
	if err != nil {
		t.Fatalf("Unsubscribe returned an error: %v", err)
	}
	if r["id"] != 7.0 || r["revoked"] != true {
		t.Fatalf("response = %v, want {id:7, revoked:true}", r)
	}

	calls := s.callsTo("/v1/subscriptions/7", "DELETE")
	if len(calls) != 1 {
		t.Fatalf("expected exactly one DELETE, got %d", len(calls))
	}
	if calls[0].Path != "/v1/subscriptions/7" {
		t.Fatalf("path = %q, want /v1/subscriptions/7", calls[0].Path)
	}
	if auth := calls[0].Headers.Get("authorization"); auth != "Bearer tk_test" {
		t.Fatalf("authorization = %q, want Bearer tk_test", auth)
	}
}

func TestSubscribeWithoutATokenErrorsAndDoesNotCall(t *testing.T) {
	// No silent no-op: without a key the subscription is a lie, so we say it.
	s := startFakeServer(t)
	bw := New(Options{BaseURL: s.URL, Timeout: 2 * time.Second, SpoolDisabled: true}) // no token
	if bw.Token != "" {
		t.Fatalf("expected no token, got %q", bw.Token)
	}

	var authErr *BatchwatchAuthError
	if _, err := bw.Subscribe(context.Background(), "webhook", "https://example.com/hook", SubscribeOpts{}); !errors.As(err, &authErr) {
		t.Fatalf("Subscribe without a token = %v, want *BatchwatchAuthError", err)
	}
	if _, err := bw.Subscriptions(context.Background()); !errors.As(err, &authErr) {
		t.Fatalf("Subscriptions without a token = %v, want *BatchwatchAuthError", err)
	}
	if _, err := bw.Unsubscribe(context.Background(), 7); !errors.As(err, &authErr) {
		t.Fatalf("Unsubscribe without a token = %v, want *BatchwatchAuthError", err)
	}

	// And we never reached the network - the error fell before the call.
	if got := s.allCalls(); len(got) != 0 {
		t.Fatalf("expected no network calls, got %d", len(got))
	}
}
