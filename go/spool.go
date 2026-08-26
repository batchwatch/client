// Package batchwatch is the Go client for batchwatch.dev.
//
// This file is the on-disk spool for measurements that could not be
// delivered.
//
// A measurement is worth the most precisely when the network is misbehaving,
// so that is the worst possible moment to drop one. Undeliverable *completed*
// measurements are appended to a JSONL file and replayed later through
// POST /v1/calls/complete.
//
// One JSON object per line, in exactly the shape /v1/calls/complete accepts -
// the same format the Python, TypeScript and .NET clients use, so a file
// written by one can be flushed by another.
//
// Replay requires an API key: /v1/calls/complete takes the caller's own
// timestamps and is closed to anonymous callers for that reason. A client
// without a token therefore does not spool at all - a file nobody can ever
// send is just a disk leak (see the Batchwatch constructor).
//
// Threads (goroutines) are handled by a mutex; separate processes sharing one
// spool file are not. Give each process its own BATCHWATCH_SPOOL if that
// matters.
package batchwatch

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// MaxBatch is the server's ceiling on one POST /v1/calls/complete.
const MaxBatch = 500

// MaxBytes caps the spool file. If batchwatch is down for a week, a busy
// pipeline must not fill the user's disk. Past the cap the measurement is
// dropped - his machine is not our storage.
const MaxBytes int64 = 5 * 1024 * 1024

// Record is one measurement, in the shape /v1/calls/complete accepts. Using
// json.RawMessage-free maps keeps the format byte-identical to the other
// clients, which write plain JSON objects.
type Record = map[string]any

// Spool is an append-only JSONL file of completed measurements awaiting
// delivery. Every method is safe under concurrent goroutines and none of them
// ever returns the caller an error that would matter: failing to spool must
// not be worse than the network failure that caused it.
type Spool struct {
	// Path is the spool file. Pending is Path + ".pending".
	Path    string
	Pending string
	// MaxBytes is the file-size ceiling. Defaults to the package MaxBytes.
	MaxBytes int64
	// OnError fires on every swallowed error. Wire it to your logger at
	// debug level; nothing is printed otherwise.
	OnError func(error)

	// The measurements arrive from background goroutines, one per finished
	// call. Without the lock two concurrent finishes lose one of themselves:
	// "seek to end, write" is not atomic, and O_APPEND is not atomic on
	// Windows either. Seen in a test with three at once: two lines survived.
	mu sync.Mutex
}

// NewSpool makes a spool backed by path, with the default size cap.
func NewSpool(path string) *Spool {
	return &Spool{
		Path:     path,
		Pending:  path + ".pending",
		MaxBytes: MaxBytes,
		OnError:  func(error) {},
	}
}

func (s *Spool) onError(err error) {
	if err != nil && s.OnError != nil {
		s.OnError(err)
	}
}

// Append stores one completed measurement. Returns true if it was stored.
//
// Never returns an error to the caller: failing to spool must not be worse
// than the network failure that caused the spooling.
func (s *Spool) Append(record Record) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	ok, err := s.writeOne(record)
	if err != nil {
		s.onError(err)
		return false
	}
	return ok
}

func (s *Spool) writeOne(record Record) (bool, error) {
	if fi, err := os.Stat(s.Path); err == nil && fi.Size() >= s.MaxBytes {
		// Spool is full - the measurement is dropped. His machine is not
		// our storage.
		return false, nil
	}
	dir := filepath.Dir(s.Path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return false, err
		}
	}

	line, err := json.Marshal(record)
	if err != nil {
		return false, err
	}

	// O_APPEND|O_CREATE|O_WRONLY plus a single Write of the whole line. If
	// the file ends mid-line after a crash, the next measurement must not be
	// glued onto it - otherwise we lose not just the half line but the whole
	// one too. We read the last byte and prepend a newline if it is missing.
	f, err := os.OpenFile(s.Path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return false, err
	}
	defer f.Close()

	size, err := f.Seek(0, os.SEEK_END)
	if err != nil {
		return false, err
	}
	var prefix []byte
	if size > 0 {
		b := make([]byte, 1)
		if _, err := f.ReadAt(b, size-1); err == nil && b[0] != '\n' {
			prefix = []byte{'\n'}
		}
	}
	// ONE Write. If it is split, another writer could slip its line in
	// between the two halves. (The mutex already serialises writers within a
	// process; the single Write also protects the on-disk shape.)
	out := append(append(prefix, line...), '\n')
	if _, err := f.Write(out); err != nil {
		return false, err
	}
	return true, nil
}

// Take moves everything spooled into the pending file and returns it.
//
// An empty slice means there is nothing to send - including when the spool
// could not be read at all.
func (s *Spool) Take() []Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	recs, err := s.take()
	if err != nil {
		s.onError(err)
		return nil
	}
	return recs
}

func (s *Spool) take() ([]Record, error) {
	pending, err := s.read(s.Pending)
	if err != nil {
		return nil, err
	}
	main, err := s.read(s.Path)
	if err != nil {
		return nil, err
	}
	recs := append(pending, main...)
	if len(recs) == 0 {
		return nil, nil
	}
	// The order is deliberate: write pending BEFORE removing the source. A
	// crash in between must give duplicates, not loss - a duplicate can be
	// seen and filtered, a lost measurement does not exist.
	if err := s.write(s.Pending, recs); err != nil {
		return nil, err
	}
	if _, err := os.Stat(s.Path); err == nil {
		if err := os.Remove(s.Path); err != nil {
			return nil, err
		}
	}
	return recs, nil
}

// Keep puts records back after a partial or failed flush.
func (s *Spool) Keep(remaining []Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var err error
	if len(remaining) > 0 {
		err = s.write(s.Pending, remaining)
	} else if _, statErr := os.Stat(s.Pending); statErr == nil {
		err = os.Remove(s.Pending)
	}
	if err != nil {
		s.onError(err)
	}
}

// Size is the number of records waiting on disk. Best effort, never fails.
func (s *Spool) Size() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	pending, err := s.read(s.Pending)
	if err != nil {
		s.onError(err)
		return 0
	}
	main, err := s.read(s.Path)
	if err != nil {
		s.onError(err)
		return 0
	}
	return len(pending) + len(main)
}

func (s *Spool) read(path string) ([]Record, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()

	var out []Record
	sc := bufio.NewScanner(f)
	// A spooled line can be large (many fields); raise the token cap well
	// above the default 64 KiB so a fat measurement is not silently split.
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var rec Record
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			// A half-written line after a crash. Skip it rather than losing
			// the rest of the file.
			continue
		}
		out = append(out, rec)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Spool) write(path string, recs []Record) error {
	var b strings.Builder
	for _, r := range recs {
		line, err := json.Marshal(r)
		if err != nil {
			return err
		}
		b.Write(line)
		b.WriteByte('\n')
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}
