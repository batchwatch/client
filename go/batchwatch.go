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
const Version = "0.1.0"

// spoolInterval is the most often we try to drain the spool ourselves.
const spoolInterval = 60 * time.Second

// TilladteFelter (allowed fields) are the only keys that may leave the
// machine. Everything else does not exist in the body. The test
// no_content_test.go pins this list.
//
// This is the Go twin of _rens / rens; the same seven-plus-source allowlist as
// the Python and TypeScript clients.
//
// The last four (acted_verdict, deadline_s, quoted_p50_s, quoted_p90_s) are the
// verdict-accuracy measurement (#101): the advice we ourselves gave, attached
// to the later completion so the SERVER can compare its measured duration to
// what we quoted. All numbers and a decision we made - no new PII.
var TilladteFelter = map[string]bool{
	"provider": true, "model": true, "mode": true, "endpoint": true,
	"requests": true, "input_tokens": true, "output_tokens": true,
	"started_at": true, "ended_at": true, "status": true,
	"ttfb_ms": true, "source": true,
	"acted_verdict": true, "deadline_s": true,
	"quoted_p50_s": true, "quoted_p90_s": true,
}

// raad (advice) is the advice we gave for one model, kept for the later
// completion (#101).
type raad struct {
	actedVerdict bool
	deadlineS    any // float64 seconds, or nil if we could not parse maxWait
	quotedP50S   any // float64, or nil if the server did not quote it
	quotedP90S   any
}

// sekunder translates a maxWait into seconds, or nil if we cannot read it.
//
// The caller usually writes "15m", "1h", "30s" or "2d" - the same language
// /v1/should-i-batch itself accepts. A bare number is read as seconds. If we
// cannot read it we send nothing rather than a guess (rule #30).
func sekunder(maxWait string) any {
	s := strings.ToLower(strings.TrimSpace(maxWait))
	if s == "" {
		return nil
	}
	faktor := map[byte]float64{'s': 1, 'm': 60, 'h': 3600, 'd': 86400}
	tal := s
	mult := 1.0
	if m, ok := faktor[s[len(s)-1]]; ok {
		tal = s[:len(s)-1]
		mult = m
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(tal), 64)
	if err != nil {
		return nil
	}
	return f * mult
}

// tal reads a numeric field from a server response as a float64, or nil if it
// is absent or not a number - so a missing percentile is omitted, never a
// fabricated zero (rule #30).
func tal(v any) any {
	if f, ok := v.(float64); ok {
		return f
	}
	return nil
}

// udfaldsfelter returns the fields from a stored advice that may be attached to
// a completion (#101). Only non-nil values are included: a missing percentile
// or deadline is DROPPED - we never invent a zero (rule #30). With no advice
// the result is empty, so nothing is attached.
func udfaldsfelter(r *raad) map[string]any {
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

// Rens (scrub) drops everything that is not on the allowlist.
//
// This is the last stop before the network. Even though no public method
// accepts free text, THIS function is the place to point at when someone asks
// how we know a prompt cannot escape.
func Rens(krop map[string]any) map[string]any {
	out := make(map[string]any, len(krop))
	for k, v := range krop {
		if TilladteFelter[k] {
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

	// raadMu guards raadene, the last advice per model (#101). When
	// ShouldBatch answers we record here what we recommended plus the quoted
	// percentiles, so the NEXT completion of the same model can attach them.
	// The correlation is a documented approximation: last-advice-per-model,
	// not per-job.
	raadMu  sync.Mutex
	raadene map[string]*raad
}

func envDefault(name, fallback string) string {
	if v, ok := os.LookupEnv(name); ok && v != "" {
		return v
	}
	return fallback
}

func standardSpool() string {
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
		spoolPath = standardSpool()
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

// -------------------------------------------------------------------- kerne

// call makes one HTTP call. It returns an error on failure - only the public
// methods swallow.
func (bw *Batchwatch) call(ctx context.Context, path, method string, body any, timeout time.Duration) (map[string]any, error) {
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

// ---------------------------------------------------------------- beslutning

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
	r, err := bw.call(ctx, "/v1/wait?"+q.Encode(), "GET", nil, 0)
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
	r, err := bw.call(ctx, "/v1/should-i-batch?"+q.Encode(), "GET", nil, 0)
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
	var svar bool
	switch r["verdict"] {
	case "run_batch":
		svar = true
	case "run_sync", "batch_at":
		svar = false
	default:
		svar = a.Fallback
	}
	bw.huskRaad(model, svar, a.MaxWait, r)
	return svar
}

// huskRaad records the advice we just gave for THIS model (#101). Only numbers
// and our own decision land here - no caller data. The quoted percentiles come
// from the server response; if one is missing we store nil and simply do not
// attach it (rule #30: no invented zero).
func (bw *Batchwatch) huskRaad(model string, actedVerdict bool, maxWait string, svar map[string]any) {
	r := &raad{
		actedVerdict: actedVerdict,
		deadlineS:    sekunder(maxWait),
		quotedP50S:   tal(svar["p50_s"]),
		quotedP90S:   tal(svar["p90_s"]),
	}
	bw.raadMu.Lock()
	if bw.raadene == nil {
		bw.raadene = map[string]*raad{}
	}
	bw.raadene[model] = r
	bw.raadMu.Unlock()
}

// hentRaad returns the most recent advice for a model, or nil. The
// approximation is last-advice-per-model: the newest ShouldBatch attaches to
// the next completion of the same model.
func (bw *Batchwatch) hentRaad(model string) *raad {
	bw.raadMu.Lock()
	defer bw.raadMu.Unlock()
	return bw.raadene[model]
}

// ------------------------------------------------------------------- maaling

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
		r, err := bw.call(ctx, "/v1/calls/complete", "POST", group, timeout)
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
func (bw *Batchwatch) spoolMeasurement(krop map[string]any) {
	if bw.Spool != nil {
		bw.Spool.Append(krop)
	}
}

func iso(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05Z")
}
