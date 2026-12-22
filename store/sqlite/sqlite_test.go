package sqlite_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/syedshariq-a/durable/store"
	"github.com/syedshariq-a/durable/store/sqlite"
)

type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func open(t *testing.T) (*sqlite.Store, *clock) {
	t.Helper()
	c := &clock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	// The name has characters that mean something in a URL.
	s, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "a b?c%20#.db"), sqlite.WithClock(c.Now))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, c
}

func create(t *testing.T, s *sqlite.Store, id string) {
	t.Helper()
	if err := s.CreateRun(t.Context(), store.Run{ID: id, Workflow: "wf", Input: []byte(`1`)}); err != nil {
		t.Fatal(err)
	}
}

func claim(t *testing.T, s *sqlite.Store, worker string) *store.Run {
	t.Helper()
	r, err := s.Claim(t.Context(), worker, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func mustClaim(t *testing.T, s *sqlite.Store, worker string) *store.Run {
	t.Helper()
	r := claim(t, s, worker)
	if r == nil {
		t.Fatal("nothing to claim")
	}
	return r
}

func TestClaimAndLeaseExpiry(t *testing.T) {
	t.Parallel()
	s, c := open(t)
	if r := claim(t, s, "a"); r != nil {
		t.Fatalf("claimed %+v from an empty store", r)
	}
	create(t, s, "r1")
	r := mustClaim(t, s, "a")
	if r.ID != "r1" || r.Epoch != 1 || r.Worker != "a" || r.Status != store.StatusRunning ||
		!r.LeaseUntil.Equal(c.Now().Add(time.Minute)) {
		t.Errorf("claimed run: %+v", r)
	}
	c.advance(time.Minute - time.Microsecond)
	if r := claim(t, s, "b"); r != nil {
		t.Fatalf("claimed %+v while a's lease was good", r)
	}
	if err := s.Heartbeat(t.Context(), "r1", 1, time.Minute); err != nil {
		t.Fatal(err)
	}
	c.advance(time.Minute - time.Microsecond)
	if r := claim(t, s, "b"); r != nil {
		t.Fatalf("claimed %+v though a had renewed its lease", r)
	}
	c.advance(time.Microsecond)
	if r := mustClaim(t, s, "b"); r.Epoch != 2 || r.Worker != "b" {
		t.Errorf("claimed run: %+v", r)
	}
}

func TestStaleEpochCannotWrite(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, c := open(t)
	create(t, s, "r1")
	old := mustClaim(t, s, "a")
	c.advance(time.Hour)
	mustClaim(t, s, "b")

	for name, write := range map[string]func() error{
		"append": func() error {
			return s.Append(ctx, "r1", old.Epoch, store.Entry{Seq: 1, Kind: store.KindStep, Name: "x"})
		},
		"heartbeat":  func() error { return s.Heartbeat(ctx, "r1", old.Epoch, time.Hour) },
		"set status": func() error { return s.SetStatus(ctx, "r1", old.Epoch, store.StatusCompleted, nil, "") },
	} {
		if err := write(); !errors.Is(err, store.ErrStaleEpoch) {
			t.Errorf("%s: got %v, want ErrStaleEpoch", name, err)
		}
	}
	if entries, err := s.Load(ctx, "r1"); err != nil || len(entries) != 0 {
		t.Errorf("journal: %+v, %v; want it empty", entries, err)
	}
	if r, err := s.GetRun(ctx, "r1"); err != nil || r.Worker != "b" || r.Status != store.StatusRunning {
		t.Errorf("run: %+v, %v", r, err)
	}
}

func TestSeqTaken(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, c := open(t)
	create(t, s, "r1")
	r := mustClaim(t, s, "a")
	first := store.Entry{
		Seq: 1, Kind: store.KindStep, Name: "first", InputHash: []byte{1}, Output: []byte("out"),
		Error: "err", CompletedAt: c.Now(),
	}
	if err := s.Append(ctx, "r1", r.Epoch, first); err != nil {
		t.Fatal(err)
	}
	err := s.Append(ctx, "r1", r.Epoch, store.Entry{Seq: 1, Kind: store.KindStep, Name: "second"})
	if !errors.Is(err, store.ErrSeqTaken) {
		t.Errorf("got %v, want ErrSeqTaken", err)
	}
	entries, err := s.Load(ctx, "r1")
	if err != nil || len(entries) != 1 {
		t.Fatalf("journal: %+v, %v", entries, err)
	}
	if e := entries[0]; e.Name != "first" || string(e.Output) != "out" || e.Error != "err" ||
		!bytes.Equal(e.InputHash, []byte{1}) || e.Epoch != 1 || !e.CompletedAt.Equal(c.Now()) {
		t.Errorf("entry: %+v", e)
	}
}

func TestEndedRunsAreNotClaimed(t *testing.T) {
	t.Parallel()
	s, c := open(t)
	for _, status := range []store.Status{store.StatusCompleted, store.StatusFailed, store.StatusCancelled} {
		create(t, s, string(status))
		r := mustClaim(t, s, "a")
		if err := s.SetStatus(t.Context(), r.ID, r.Epoch, status, nil, ""); err != nil {
			t.Fatal(err)
		}
	}
	c.advance(time.Hour)
	if r := claim(t, s, "b"); r != nil {
		t.Errorf("claimed %+v", r)
	}
}

func TestConcurrentClaims(t *testing.T) {
	t.Parallel()
	s, _ := open(t)
	const runs = 20
	for i := range runs {
		create(t, s, string(rune('a'+i)))
	}
	var (
		mu  sync.Mutex
		got = map[string]int{}
		wg  sync.WaitGroup
	)
	for range 8 {
		wg.Go(func() {
			for {
				r, err := s.Claim(context.Background(), "w", time.Minute)
				if err != nil {
					t.Error(err)
				}
				if r == nil {
					return
				}
				mu.Lock()
				got[r.ID]++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(got) != runs {
		t.Errorf("%d runs claimed, want %d", len(got), runs)
	}
	for id, n := range got {
		if n != 1 {
			t.Errorf("run %s claimed %d times", id, n)
		}
	}
}

func TestReopenKeepsData(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "durable.db")
	for range 2 {
		s, err := sqlite.Open(t.Context(), path)
		if err != nil {
			t.Fatal(err)
		}
		create(t, s, "r1")
		if _, err := s.GetRun(t.Context(), "r1"); err != nil {
			t.Error(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSignalsAndBlobs(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _ := open(t)
	if err := s.PutSignal(ctx, "nope", "go", nil); !errors.Is(err, store.ErrRunNotFound) {
		t.Errorf("signal to a missing run: %v", err)
	}
	create(t, s, "r1")
	for range 2 {
		if err := s.PutSignal(ctx, "r1", "go", []byte("x")); err != nil {
			t.Error(err)
		}
	}
	for _, data := range [][]byte{nil, bytes.Repeat([]byte("x"), 1<<20)} {
		for range 2 { // Saving the same data again is fine.
			hash, err := s.PutBlob(ctx, data)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := s.GetBlob(ctx, hash); err != nil || !bytes.Equal(got, data) {
				t.Errorf("got %d bytes, %v; want %d", len(got), err, len(data))
			}
		}
	}
	if _, err := s.GetBlob(ctx, []byte("missing")); err == nil {
		t.Error("no error for a missing blob")
	}
}

func TestOpenLeavesOtherDatabasesAlone(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "other.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.ExecContext(t.Context(), "CREATE TABLE theirs (x)"); err != nil {
		t.Fatal(err)
	}
	if s, err := sqlite.Open(t.Context(), path); err == nil {
		_ = s.Close()
		t.Error("opened a database that belongs to another program")
	}
	var tables int
	if err := db.QueryRowContext(t.Context(), "SELECT count(*) FROM sqlite_schema").Scan(&tables); err != nil || tables != 1 {
		t.Errorf("it now has %d tables, %v", tables, err)
	}
}
