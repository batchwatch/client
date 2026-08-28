package batchwatch

// Shared test scaffolding.
//
// The tests run against a REAL HTTP server on loopback rather than a stubbed
// http.Client. It is the network behaviour that must be proven, so the
// network is in the test.
//
// Everything binds to port 0 - an ephemeral port picked by the OS - so a
// fixed port cannot make the tests flaky for reasons that have nothing to do
// with batchwatch.

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// captured is one request the fake server saw.
type captured struct {
	Method  string
	Path    string
	Headers http.Header
	Body    any
	Raw     string
}

// fakeServer is a loopback HTTP server that records every request and answers
// with a stubbed body. Configure replies/status to override the default
// replies.
type fakeServer struct {
	srv     *httptest.Server
	URL     string
	mu      sync.Mutex
	calls   []captured
	replies map[string]any // prefix -> body
	status  map[string]int // prefix -> status
}

func startFakeServer(t *testing.T) *fakeServer {
	t.Helper()
	fs := &fakeServer{
		replies: map[string]any{},
		status:  map[string]int{},
	}
	fs.srv = httptest.NewServer(http.HandlerFunc(fs.handle))
	fs.URL = fs.srv.URL
	t.Cleanup(fs.srv.Close)
	return fs
}

func (fs *fakeServer) handle(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	var body any
	if len(strings.TrimSpace(string(raw))) > 0 {
		_ = json.Unmarshal(raw, &body)
	}

	fs.mu.Lock()
	fs.calls = append(fs.calls, captured{
		Method:  r.Method,
		Path:    r.URL.RequestURI(),
		Headers: r.Header.Clone(),
		Body:    body,
		Raw:     string(raw),
	})
	// Copy the override maps under the lock so the response decision does not
	// race with a test that is still configuring the server.
	replies := make(map[string]any, len(fs.replies))
	for k, v := range fs.replies {
		replies[k] = v
	}
	status := make(map[string]int, len(fs.status))
	for k, v := range fs.status {
		status[k] = v
	}
	fs.mu.Unlock()

	path := r.URL.Path
	respBody, code := replyFor(replies, status, path, r.Method, body)
	data, _ := json.Marshal(respBody)
	w.Header().Set("content-type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(data)
}

func replyFor(replies map[string]any, status map[string]int, path, method string, body any) (any, int) {
	for prefix, reply := range replies {
		if strings.HasPrefix(path, prefix) {
			code := 200
			if c, ok := status[prefix]; ok {
				code = c
			}
			return reply, code
		}
	}
	if strings.HasPrefix(path, "/v1/calls/complete") {
		n := 1
		if arr, ok := body.([]any); ok {
			n = len(arr)
		}
		return map[string]any{"accepted": n, "rejected": 0, "ids": []any{}, "errors": []any{}}, 201
	}
	if path == "/v1/calls" && method == "POST" {
		return map[string]any{"id": "c_test0000000000000001", "recorded_at": 0}, 201
	}
	if strings.HasPrefix(path, "/v1/calls/") {
		parts := strings.Split(path, "/")
		return map[string]any{"id": parts[len(parts)-1], "duration_s": 1, "status": "completed"}, 200
	}
	return map[string]any{"verdict": "run_batch"}, 200
}

// capturedSlice is a slice of captured requests with a couple of convenience
// methods.
type capturedSlice []captured

// last returns the most recent request, or a zero captured if empty.
func (cs capturedSlice) last() captured {
	if len(cs) == 0 {
		return captured{}
	}
	return cs[len(cs)-1]
}

// callsTo returns every request whose path starts with prefix (and matches
// method, if non-empty).
func (fs *fakeServer) callsTo(prefix, method string) capturedSlice {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	var out capturedSlice
	for _, c := range fs.calls {
		if strings.HasPrefix(c.Path, prefix) && (method == "" || c.Method == method) {
			out = append(out, c)
		}
	}
	return out
}

func (fs *fakeServer) allCalls() []captured {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return append([]captured{}, fs.calls...)
}

// everythingWeReceived is every path, header and raw body joined into one
// string, for a coarse "did the secret leak" scan.
func (fs *fakeServer) everythingWeReceived() string {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	var b strings.Builder
	for _, c := range fs.calls {
		b.WriteString(c.Path)
		b.WriteByte('\n')
		for k, v := range c.Headers {
			b.WriteString(k)
			b.WriteString(": ")
			b.WriteString(strings.Join(v, ","))
			b.WriteByte('\n')
		}
		b.WriteString(c.Raw)
		b.WriteByte('\n')
	}
	return b.String()
}

// blackHole listens but never answers. It proves the timeout holds. A closed
// port gives connection refused immediately and so tests only the error
// handling, not the timeout.
type blackHole struct {
	URL      string
	listener net.Listener
	conns    []net.Conn
	mu       sync.Mutex
	closed   bool
}

func startBlackHole(t *testing.T) *blackHole {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("black hole listen: %v", err)
	}
	bh := &blackHole{URL: "http://" + ln.Addr().String(), listener: ln}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			bh.mu.Lock()
			if bh.closed {
				bh.mu.Unlock()
				c.Close()
				return
			}
			bh.conns = append(bh.conns, c) // never a reply - just hold it
			bh.mu.Unlock()
		}
	}()
	t.Cleanup(bh.close)
	return bh
}

func (bh *blackHole) close() {
	bh.mu.Lock()
	if bh.closed {
		bh.mu.Unlock()
		return
	}
	bh.closed = true
	conns := bh.conns
	bh.mu.Unlock()
	for _, c := range conns {
		c.Close()
	}
	bh.listener.Close()
}

// closedPort returns the URL of a port nobody listens on: immediate
// connection refused.
func closedPort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("closed port listen: %v", err)
	}
	addr := ln.Addr().String()
	ln.Close() // close it right away so nothing is listening
	return "http://" + addr
}

// tempSpool returns a fresh spool path inside a per-test temp directory. It
// uses filepath.Join so the path is correct on Windows as well as Linux.
func tempSpool(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "spool.jsonl")
}

// lines reads a JSONL file back into records. Missing file = no records.
func lines(t *testing.T, path string) []map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("read spool %s: %v", path, err)
	}
	var out []map[string]any
	for _, ln := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(ln) == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(ln), &rec); err != nil {
			t.Fatalf("bad spool line %q: %v", ln, err)
		}
		out = append(out, rec)
	}
	return out
}

// waitFor spins until cond() is true or the deadline passes. Used to wait for
// a background goroutine's side effect that Flush() does not cover (e.g. a
// self-drain kicked off inside another background call).
func waitFor(cond func() bool, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return cond()
}

func boolPtr(b bool) *bool { return &b }
