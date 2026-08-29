// batchwatch client for Go.
//
// Two rules shape this file.
//
// It never fails upwards. If batchwatch is down, slow or broken, the caller's
// batch job must not notice. Every submission happens on a background
// goroutine with a short timeout, and every error is swallowed and handed to
// an optional debug callback. The only error that ever leaves this package is
// the caller's own.
//
// It never sends content. Prompts, responses, system prompts, tool calls,
// file names - none of it. The payload is built from a fixed allowlist of
// fields: provider, model, mode, endpoint, request count, token counts and
// timestamps. There is no field to put text in, by construction.
//
//	bw := batchwatch.New(batchwatch.Options{Token: "tk_..."})
//
//	// 1) before you submit: does this belong in the queue?
//	if bw.ShouldBatch(ctx, "gpt-5.6-sol", batchwatch.Advice{MaxWait: "15m"}) {
//	    job := client.Batches.Create(...)
//	}
//
//	// 2) measure it
//	t := bw.Track("gpt-5.6-sol", batchwatch.TrackOpts{InputTokens: batchwatch.Int(9720)})
//	// ... wait for the job ...
//	t.Done(batchwatch.DoneOpts{OutputTokens: batchwatch.Int(4519)})
//
// Standard library only - no dependencies.
package batchwatch

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Version of the client, sent in the user-agent.
const Version = "0.2.1"

// spoolInterval is the most often we try to drain the spool ourselves.
const spoolInterval = 60 * time.Second

// AllowedFields are the only keys that may leave the machine. Everything else
// does not exist in the body. The test no_content_test.go pins this list.
//
// This is the Go twin of Scrub; the same seven-plus-source allowlist as the
// Python and TypeScript clients.
//
// The last four (acted_verdict, deadline_s, quoted_p50_s, quoted_p90_s) are the
// verdict-accuracy measurement (#101): the advice we ourselves gave, attached
// to the later completion so the SERVER can compare its measured duration to
// what we quoted. All numbers and a decision we made - no new PII.
var AllowedFields = map[string]bool{
	"provider": true, "model": true, "mode": true, "endpoint": true,
	"requests": true, "input_tokens": true, "output_tokens": true,
	"started_at": true, "ended_at": true, "status": true,
	"ttfb_ms": true, "source": true,
	"acted_verdict": true, "deadline_s": true,
	"quoted_p50_s": true, "quoted_p90_s": true,
}

// modelAdvice is the advice we gave for one model, kept for the later
// completion (#101).
type modelAdvice struct {
	actedVerdict bool
	deadlineS    any // float64 seconds, or nil if we could not parse maxWait
	quotedP50S   any // float64, or nil if the server did not quote it
	quotedP90S   any
}

// seconds translates a maxWait into seconds, or nil if we cannot read it.
//
// The caller usually writes "15m", "1h", "30s" or "2d" - the same language
// /v1/should-i-batch itself accepts. A bare number is read as seconds. If we
// cannot read it we send nothing rather than a guess (rule #30).
func seconds(maxWait string) any {
	s := strings.ToLower(strings.TrimSpace(maxWait))
	if s == "" {
		return nil
	}
	factor := map[byte]float64{'s': 1, 'm': 60, 'h': 3600, 'd': 86400}
	numPart := s
	mult := 1.0
	if m, ok := factor[s[len(s)-1]]; ok {
		numPart = s[:len(s)-1]
		mult = m
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(numPart), 64)
	if err != nil {
		return nil
	}
	return f * mult
}

// numOrNil reads a numeric field from a server response as a float64, or nil if
// it is absent or not a number - so a missing percentile is omitted, never a
// fabricated zero (rule #30).
func numOrNil(v any) any {
	if f, ok := v.(float64); ok {
		return f
	}
	return nil
}

// outcomeFields returns the fields from a stored advice that may be attached to
// a completion (#101). Only non-nil values are included: a missing percentile
// or deadline is DROPPED - we never invent a zero (rule #30). With no advice
// the result is empty, so nothing is attached.
func outcomeFields(r *modelAdvice) map[string]any {
	out := map[string]any{}
	if r == nil {
		return out
	}
	out["acted_verdict"] = r.actedVerdict
	if r.deadlineS != nil {
		out["deadline_s"] = r.deadlineS
	}
	if r.quotedP50S != nil {
		out["quoted_p50_s"] = r.quotedP50S
	}
	if r.quotedP90S != nil {
		out["quoted_p90_s"] = r.quotedP90S
	}
	return out
}

// Int returns a pointer to i. Use it for token counts: a nil *int means
// "unknown" and is sent as null; Int(0) sends 0, because zero is a
// measurement and absence is not.
func Int(i int) *int { return &i }

// Scrub drops everything that is not on the allowlist.
//
// This is the last stop before the network. Even though no public method
// accepts free text, THIS function is the place to point at when someone asks
// how we know a prompt cannot escape.
func Scrub(body map[string]any) map[string]any {
	out := make(map[string]any, len(body))
	for k, v := range body {
		if AllowedFields[k] {
			out[k] = v
		}
	}
	return out
}

// Options configure a Batchwatch client. The zero value is usable; every
// field falls back to an environment variable or a sensible default.
type Options struct {
	// Token is the API key. Falls back to $BATCHWATCH_TOKEN. Optional for
	// measuring, required for replaying a spool.
	Token string
	// BaseURL defaults to $BATCHWATCH_URL or https://batchwatch.dev.
	BaseURL string
	// Timeout is the per-HTTP-call deadline. Defaults to $BATCHWATCH_TIMEOUT
	// seconds or 2s.
	Timeout time.Duration
	// Enabled=false turns every network call into a no-op. The zero value of
	// Options leaves this false, so use New(), which defaults it to true;
	// set DisableEnabled to force it off explicitly.
	Enabled *bool
	// Spool is the spool file path. Empty string uses the default location
	// ($BATCHWATCH_SPOOL or a temp file); set SpoolDisabled to turn it off.
	Spool string
	// SpoolDisabled turns spooling off regardless of Spool.
	SpoolDisabled bool
	// OnError is called on every swallowed error. Wire it to your logger at
	// debug level; nothing is printed otherwise.
	OnError func(error)
	// HTTPClient lets you inject a custom client (proxies, transport). The
	// per-call timeout is applied via context regardless.
	HTTPClient *http.Client
}

// Batchwatch is the client. Every submission is non-blocking and fails open.
type Batchwatch struct {
	Token   string
	Base    string
	Timeout time.Duration
	Enabled bool
	Spool   *Spool

	onError func(error)
	http    *http.Client

	wg        sync.WaitGroup
	spoolMu   sync.Mutex
	spoolLast time.Time
	spoolBusy bool

	// adviceMu guards adviceByModel, the last advice per model (#101). When
	// ShouldBatch answers we record here what we recommended plus the quoted
	// percentiles, so the NEXT completion of the same model can attach them.
	// The correlation is a documented approximation: last-advice-per-model,
	// not per-job.
	adviceMu      sync.Mutex
	adviceByModel map[string]*modelAdvice
}

func envDefault(name, fallback string) string {
	if v, ok := os.LookupEnv(name); ok && v != "" {
		return v
	}
	return fallback
}

func defaultSpoolPath() string {
	if v, ok := os.LookupEnv("BATCHWATCH_SPOOL"); ok {
		return v // an empty string turns spooling off (handled by caller)
	}
	// filepath.Join, never a hardcoded "/", so the path is correct on
	// Windows (Andreas develops on Windows; CI is Linux).
	return filepath.Join(os.TempDir(), "batchwatch-spool.jsonl")
}

// New builds a client. Enabled defaults to true.
func New(opts Options) *Batchwatch {
	token := opts.Token
	if token == "" {
		token = os.Getenv("BATCHWATCH_TOKEN")
	}
	base := opts.BaseURL
	if base == "" {
		base = envDefault("BATCHWATCH_URL", "https://batchwatch.dev")
	}
	base = strings.TrimRight(base, "/")

	timeout := opts.Timeout
	if timeout == 0 {
		secs := 2.0
		if v := os.Getenv("BATCHWATCH_TIMEOUT"); v != "" {
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				secs = f
			}
		}
		timeout = time.Duration(secs * float64(time.Second))
	}

	enabled := true
	if opts.Enabled != nil {
		enabled = *opts.Enabled
	}

	onError := opts.OnError
	if onError == nil {
		onError = func(error) {}
	}

	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{}
	}

	bw := &Batchwatch{
		Token:   token,
		Base:    base,
		Timeout: timeout,
		Enabled: enabled,
		onError: onError,
		http:    httpClient,
	}

	// Work out the spool path.
	var spoolPath string
	if opts.SpoolDisabled {
		spoolPath = ""
	} else if opts.Spool != "" {
		spoolPath = opts.Spool
	} else if !opts.SpoolDisabled && opts.Spool == "" {
		// Only reach for the default when the caller did not explicitly pass
		// an empty Spool AND disable. An empty Options{} gets the default;
		// pass SpoolDisabled to turn it off.
		spoolPath = defaultSpoolPath()
	}

	// Without a token, /v1/calls/complete cannot accept anything, so a spool
	// file could never be sent. We do not write one - a file that can never
	// be sent is a disk leak, not data safety.
	if spoolPath != "" && token != "" {
		bw.Spool = NewSpool(spoolPath)
		bw.Spool.OnError = onError
	}

	return bw
}

// --------------------------------------------------------------------- core

// call makes one HTTP call. It returns an error on failure - only the public
// methods swallow.
//
// idem is an optional Idempotency-Key. On the write routes (/v1/calls and
// /v1/calls/complete) it lets the server dedup a resend: the same body plus
// the same key writes the measurement once, however many times a
// die-and-reflush sends it (#30). The key is derived from the record (see
// idemStart / idemComplete), so the replay carries byte-for-byte the same key
// as the first attempt. Empty means no header.
func (bw *Batchwatch) call(ctx context.Context, path, method string, body any, timeout time.Duration, idem string) (map[string]any, error) {
	if timeout <= 0 {
		timeout = bw.Timeout
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var reader io.Reader
	hasBody := body != nil
	if hasBody {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reader = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(cctx, method, bw.Base+path, reader)
	if err != nil {
		return nil, err
	}
	req.Header.Set("user-agent", "batchwatch-go/"+Version)
	if hasBody {
		req.Header.Set("content-type", "application/json")
	}
	if bw.Token != "" {
		req.Header.Set("authorization", "Bearer "+bw.Token)
	}
	if idem != "" {
		req.Header.Set("idempotency-key", idem)
	}

	resp, err := bw.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &HTTPError{Status: resp.StatusCode, Body: string(raw)}
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, nil
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// HTTPError is a non-2xx response. It never reaches the caller of a public
// method - only the debug OnError callback.
type HTTPError struct {
	Status int
	Body   string
}

func (e *HTTPError) Error() string {
	return "batchwatch " + strconv.Itoa(e.Status)
}

// background runs fn on a goroutine. Errors are swallowed - this must never
// take the caller's own call down with it.
func (bw *Batchwatch) background(fn func()) {
	if !bw.Enabled {
		return
	}
	bw.wg.Add(1)
	go func() {
		defer bw.wg.Done()
		fn()
	}()
}

// Flush waits for outstanding submissions. Call it before the process exits.
func (bw *Batchwatch) Flush() {
	bw.wg.Wait()
}

// ----------------------------------------------------------------- decision

// WaitNow reports what the queue is doing right now, or nil if we cannot say.
func (bw *Batchwatch) WaitNow(ctx context.Context, model string, provider, mode string) map[string]any {
	if provider == "" {
		provider = "openai"
	}
	if mode == "" {
		mode = "batch"
	}
	q := url.Values{}
	q.Set("provider", provider)
	q.Set("model", model)
	q.Set("mode", mode)
	r, err := bw.call(ctx, "/v1/wait?"+q.Encode(), "GET", nil, 0, "")
	if err != nil {
		bw.onError(err)
		return nil
	}
	if r == nil {
		return nil
	}
	if r["verdict"] == "insufficient_data" {
		return nil
	}
	return r
}

// Advice is the query for ShouldBatch / Advice. Zero-valued fields are
// omitted from the request; use Int() for the token pointers so that
// "unknown" (nil) is distinguishable from an explicit value.
type Advice struct {
	MaxWait  string
	Provider string
	Risk     string
	// InputTokens, OutputTokens and MaxTokens are omitted when nil. Output
	// tokens are almost always UNKNOWN before the model answers - leave it
	// nil. Sending 0 would make the server price the saving on zero output,
	// which is systematically too low.
	InputTokens  *int
	OutputTokens *int
	MaxTokens    *int
	// Fallback is returned by ShouldBatch when we cannot answer. Default
	// false = "run it synchronously".
	Fallback bool
}

// AdviceResult asks the whole verdict. Returns nil if we cannot answer.
//
// OutputTokens is usually UNKNOWN at this point - the model decides them. It
// is left out unless you pass it. Sending zero would make the server compute
// the saving on zero output, and output costs five to six times as much as
// input: the answer would be systematically too low, with nobody able to see
// it. If you know a ceiling, pass MaxTokens.
func (bw *Batchwatch) AdviceResult(ctx context.Context, model string, a Advice) map[string]any {
	provider := a.Provider
	if provider == "" {
		provider = "openai"
	}
	risk := a.Risk
	if risk == "" {
		risk = "p90"
	}
	q := url.Values{}
	q.Set("provider", provider)
	q.Set("model", model)
	q.Set("risk", risk)
	if a.InputTokens != nil {
		q.Set("input_tokens", strconv.Itoa(*a.InputTokens))
	}
	if a.OutputTokens != nil {
		q.Set("output_tokens", strconv.Itoa(*a.OutputTokens))
	}
	if a.MaxTokens != nil {
		q.Set("max_tokens", strconv.Itoa(*a.MaxTokens))
	}
	if a.MaxWait != "" {
		q.Set("max_wait", a.MaxWait)
	}
	r, err := bw.call(ctx, "/v1/should-i-batch?"+q.Encode(), "GET", nil, 0, "")
	if err != nil {
		bw.onError(err)
		return nil
	}
	return r
}

// ShouldBatch answers true/false. On any doubt you get a.Fallback back.
//
// We never guess on the caller's behalf. The default (Fallback=false) is "run
// it synchronously", which is the safe way to be wrong: a synchronous call
// merely costs more, while an unexpected eight-hour queue can take down a
// product.
func (bw *Batchwatch) ShouldBatch(ctx context.Context, model string, a Advice) bool {
	r := bw.AdviceResult(ctx, model, a)
	if r == nil {
		return a.Fallback
	}
	var batch bool
	switch r["verdict"] {
	case "run_batch":
		batch = true
	case "run_sync", "batch_at":
		batch = false
	default:
		batch = a.Fallback
	}
	bw.recordAdvice(model, batch, a.MaxWait, r)
	return batch
}

// recordAdvice records the advice we just gave for THIS model (#101). Only
// numbers and our own decision land here - no caller data. The quoted
// percentiles come from the server response; if one is missing we store nil and
// simply do not attach it (rule #30: no invented zero).
func (bw *Batchwatch) recordAdvice(model string, actedVerdict bool, maxWait string, resp map[string]any) {
	r := &modelAdvice{
		actedVerdict: actedVerdict,
		deadlineS:    seconds(maxWait),
		quotedP50S:   numOrNil(resp["p50_s"]),
		quotedP90S:   numOrNil(resp["p90_s"]),
	}
	bw.adviceMu.Lock()
	if bw.adviceByModel == nil {
		bw.adviceByModel = map[string]*modelAdvice{}
	}
	bw.adviceByModel[model] = r
	bw.adviceMu.Unlock()
}

// latestAdvice returns the most recent advice for a model, or nil. The
// approximation is last-advice-per-model: the newest ShouldBatch attaches to
// the next completion of the same model.
func (bw *Batchwatch) latestAdvice(model string) *modelAdvice {
	bw.adviceMu.Lock()
	defer bw.adviceMu.Unlock()
	return bw.adviceByModel[model]
}

// --------------------------------------------------------------- measurement

// TrackOpts configure a measurement. InputTokens is a *int so an unknown
// count stays null on the wire.
type TrackOpts struct {
	Provider    string
	Mode        string
	Requests    *int
	InputTokens *int
	Endpoint    string
}

// Track measures one call. It returns immediately - the submission is in
// flight on a background goroutine. Close it with Done().
func (bw *Batchwatch) Track(model string, opts TrackOpts) *Tracking {
	return newTracking(bw, model, opts)
}

// Measure runs fn and closes the measurement for you, as failed if fn returns
// an error - and the error is returned untouched.
func (bw *Batchwatch) Measure(model string, opts TrackOpts, fn func(*Tracking) error) error {
	t := bw.Track(model, opts)
	if err := fn(t); err != nil {
		t.Done(DoneOpts{Status: "failed"})
		return err
	}
	t.Done(DoneOpts{})
	return nil
}

// --------------------------------------------------------------------- spool

// FlushSpool sends everything waiting on disk. Returns the number accepted.
//
// Never returns an error. Records the server rejects as invalid are dropped -
// they will never become valid.
func (bw *Batchwatch) FlushSpool(ctx context.Context, timeout time.Duration) int {
	if bw.Spool == nil || !bw.Enabled {
		return 0
	}
	recs := bw.Spool.Take()
	if len(recs) == 0 {
		return 0
	}
	if timeout <= 0 {
		timeout = bw.Timeout
		if 10*time.Second > timeout {
			timeout = 10 * time.Second
		}
	}
	sent := 0
	rest := recs
	for len(rest) > 0 {
		n := MaxBatch
		if n > len(rest) {
			n = len(rest)
		}
		group := rest[:n]
		rest = rest[n:]
		// The key is derived from the group itself: a reflush after a crash
		// re-chunks the records identically (the spool preserves order), so
		// the same request carries the same key and the server dedups the
		// double-write (#30).
		r, err := bw.call(ctx, "/v1/calls/complete", "POST", group, timeout, idemComplete(group))
		if err != nil {
			bw.onError(err)
			// The failed group stays with the rest.
			keep := append(append([]Record{}, group...), rest...)
			bw.Spool.Keep(keep)
			return sent
		}
		if r != nil {
			if acc, ok := r["accepted"].(float64); ok {
				sent += int(acc)
			}
		}
	}
	bw.Spool.Keep(nil)
	return sent
}

// maybeDrainSpool is called AFTER a successful call - so we know the network
// is up right now, and we avoid hammering a server that is not answering
// anyway. At most once a minute.
func (bw *Batchwatch) maybeDrainSpool(ctx context.Context) {
	if bw.Spool == nil {
		return
	}
	bw.spoolMu.Lock()
	if bw.spoolBusy {
		bw.spoolMu.Unlock()
		return
	}
	now := time.Now()
	if !bw.spoolLast.IsZero() && now.Sub(bw.spoolLast) < spoolInterval {
		bw.spoolMu.Unlock()
		return
	}
	bw.spoolLast = now
	bw.spoolBusy = true
	bw.spoolMu.Unlock()

	defer func() {
		bw.spoolMu.Lock()
		bw.spoolBusy = false
		bw.spoolMu.Unlock()
	}()
	bw.FlushSpool(ctx, 0)
}

// spoolMeasurement stores a FINISHED measurement that could not be delivered.
func (bw *Batchwatch) spoolMeasurement(body map[string]any) {
	if bw.Spool != nil {
		bw.Spool.Append(body)
	}
}

func iso(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05Z")
}

// ---------------------------------------------------------------- idempotency
//
// The die-and-reflush problem: the process dies with a completed measurement
// on disk, restarts and replays it. If the first attempt already reached the
// server, the replay must NOT count the same job twice - a duplicate row drags
// the percentiles (the whole product) toward the slow tail, because the slow
// calls are exactly the ones that time out and get resent.
//
// The fix is an Idempotency-Key the server dedups on. The rule that makes it
// work: the key is DERIVED FROM THE RECORD, deterministically, so the replay
// reconstructs byte-for-byte the same key as the first attempt. A fresh key at
// send time (a UUID per call) would give the replay a DIFFERENT key, the server
// would see two different keys, and nothing would dedup. The key is a pure
// function of the measurement content - the record IS its own persisted key
// material, carried on the spooled line without a schema change.
//
// The scheme mirrors backfill.py's send(): a readable, namespaced string built
// from the identifying fields, printable ASCII with no control chars, so the
// server's key contract (non-empty, <=255 chars, no control chars) holds.

// str returns a body field as a string, or "" if it is absent/not a string.
func str(m map[string]any, k string) string {
	if v, ok := m[k].(string); ok {
		return v
	}
	return ""
}

// contentHash is a short, stable content hash of a record. Hex SHA-256 (first
// 16 bytes) of the record's canonical JSON. json.Marshal writes map keys in
// sorted order, so the same record hashes to the same value every time, on
// every run, and a replay reconstructs it exactly - and it is exactly the byte
// sequence the client puts on the wire. Printable ASCII, no control chars, well
// within the server's 255-char key limit.
func contentHash(body map[string]any) string {
	canonical, err := json.Marshal(body)
	if err != nil {
		// json.Marshal only fails on unserialisable values, which the allowlist
		// never admits; fall back to a stable rendering rather than panicking.
		canonical = []byte(str(body, "provider") + str(body, "model") + str(body, "started_at"))
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:16])
}

// idemStart is the per-record key for POST /v1/calls (the start call). It keeps
// the readable provider/model prefix for logs, then a content hash of the full
// start body. started_at is second-resolution, so two DISTINCT measurements of
// the same provider+model within one second would otherwise share a key - and
// the server refuses a reused key that carries a different body (409
// body_differs), silently dropping the second measurement. Hashing the whole
// body keeps distinct measurements apart; an identical body (a retry or a
// die-and-reflush replay) still hashes the same and dedups, so #30 holds. This
// key is only ever computed live at the start POST, never reconstructed from a
// spool line, so idemComplete's cross-client spool-replay format is untouched.
func idemStart(body map[string]any) string {
	return "bw-start-" + str(body, "provider") + "-" + str(body, "model") +
		"-" + contentHash(body)
}

// idemComplete is the per-request key for POST /v1/calls/complete. Derived from
// the chunk being sent, exactly like backfill.py: a single record is a chunk of
// one. A reflush of the SAME records re-chunks them identically, so the same
// request carries the same key.
func idemComplete(group []Record) string {
	if len(group) == 0 {
		return ""
	}
	first, last := group[0], group[len(group)-1]
	return "bw-complete-" + str(first, "provider") + "-" + str(first, "started_at") +
		"-" + strconv.Itoa(len(group)) + "-" + str(last, "ended_at")
}
