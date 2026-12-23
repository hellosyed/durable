package durable_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/syedshariq-a/durable"
	"github.com/syedshariq-a/durable/store"
)

// readingStore notes the seqs of the entries that are read from it.
type readingStore struct {
	durable.Store

	mu   sync.Mutex
	seqs []int64
}

func (s *readingStore) Load(ctx context.Context, runID string, after int64) ([]store.Entry, error) {
	entries, err := s.Store.Load(ctx, runID, after)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range entries {
		s.seqs = append(s.seqs, e.Seq)
	}
	return entries, err
}

type sumState struct{ Next, Sum int }

func TestSnapshotShortensReplay(t *testing.T) {
	t.Parallel()
	onEachStore(t, func(t *testing.T, open func() durable.Store) {
		t.Helper()
		var mu sync.Mutex
		ran := map[int]int{}
		// Adds 1 to 10, with a snapshot after each third number and a wait after 8.
		wf := func(ctx durable.Context, _ string) (int, error) {
			s, _, err := durable.LatestSnapshot[sumState](ctx)
			if err != nil {
				return 0, err
			}
			for s.Next < 10 {
				n, err := durable.Step(ctx, "number", func(context.Context) (int, error) {
					mu.Lock()
					defer mu.Unlock()
					ran[s.Next+1]++
					return s.Next + 1, nil
				})
				if err != nil {
					return 0, err
				}
				s.Sum += n
				s.Next++
				if n%3 == 0 {
					if err := durable.Snapshot(ctx, s); err != nil {
						return 0, err
					}
				}
				if n == 8 {
					if _, err := durable.Await[any](ctx, "go"); err != nil {
						return 0, err
					}
				}
			}
			return s.Sum, nil
		}
		s := open()
		first := newEngine(t, s)
		durable.Register(first, "wf", wf)
		if err := durable.Start(t.Context(), first, "wf", "r1", "in"); err != nil {
			t.Fatal(err)
		}
		stop := work(t, first)
		waitForStatus(t, s, store.StatusWaiting)
		stop()

		// Seqs 4 and 8 are snapshots, 9 and 10 the steps after the second.
		reading := &readingStore{Store: open()}
		second := newEngine(t, reading)
		durable.Register(second, "wf", wf)
		if err := durable.Signal(t.Context(), second, "r1", "go", nil); err != nil {
			t.Fatal(err)
		}
		stop = work(t, second)
		if out, err := result[int](t, second); err != nil || out != 55 {
			t.Errorf("got %d, %v; want 55", out, err)
		}
		stop()
		if len(reading.seqs) != 2 || reading.seqs[0] != 9 || reading.seqs[1] != 10 {
			t.Errorf("read the entries %v, want 9 and 10", reading.seqs)
		}
		for n := range 10 {
			if ran[n+1] != 1 {
				t.Errorf("step %d ran %d times", n+1, ran[n+1])
			}
		}
		entries, err := s.Load(t.Context(), "r1", 0)
		if err != nil {
			t.Fatal(err)
		}
		for i, e := range entries {
			if e.Seq != int64(i+1) {
				t.Errorf("entry %d has seq %d", i+1, e.Seq)
			}
		}
	})
}

// Workflows that don't ask for the snapshot replay everything, and one that
// differs is noticed.
func TestSnapshotOnReplay(t *testing.T) {
	t.Parallel()
	wf := func(state int) durable.Workflow[string, int] {
		return func(ctx durable.Context, _ string) (int, error) {
			if err := durable.Snapshot(ctx, state); err != nil {
				return 0, err
			}
			return durable.Await[int](ctx, "go")
		}
	}
	for _, tc := range []struct {
		name  string
		after int
		fails bool
	}{{"same", 1, false}, {"changed", 2, true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := openStore(t)
			first := newEngine(t, s)
			durable.Register(first, "wf", wf(1))
			if err := durable.Start(t.Context(), first, "wf", "r1", "in"); err != nil {
				t.Fatal(err)
			}
			stop := work(t, first)
			waitForStatus(t, s, store.StatusWaiting)
			stop()
			second := newEngine(t, s)
			durable.Register(second, "wf", wf(tc.after))
			if err := durable.Signal(t.Context(), second, "r1", "go", 7); err != nil {
				t.Fatal(err)
			}
			work(t, second)
			out, err := result[int](t, second)
			var mismatch *durable.NonDeterminismError
			if errors.As(err, &mismatch) != tc.fails || (!tc.fails && out != 7) {
				t.Errorf("got %d, %v", out, err)
			}
		})
	}
}

func TestLatestSnapshotComesFirst(t *testing.T) {
	t.Parallel()
	_, err := runOnce(t, openStore(t), func(ctx durable.Context, _ string) (int, error) {
		durable.Now(ctx)
		_, _, err := durable.LatestSnapshot[int](ctx)
		return 0, err
	})
	if err == nil || !strings.Contains(err.Error(), "must come before") {
		t.Errorf("got %v", err)
	}
}

// A workflow without calls does not match a journal that has some.
func TestWorkflowThatLostItsCalls(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	journaled(t, s, step(1, "a", "1"))
	_, err := runOnce(t, s, func(durable.Context, string) (int, error) { return 0, nil })
	var mismatch *durable.NonDeterminismError
	if !errors.As(err, &mismatch) || mismatch.Seq != 1 {
		t.Errorf("got %v, want a NonDeterminismError at seq 1", err)
	}
}

func TestLargeOutputInBlobs(t *testing.T) {
	t.Parallel()
	onEachStore(t, func(t *testing.T, open func() durable.Store) {
		t.Helper()
		want := make([]byte, 1<<20)
		for i := range want {
			want[i] = byte(i * i >> 3)
		}
		ran := 0
		wf := func(ctx durable.Context, _ string) (bool, error) {
			got, err := durable.Step(ctx, "large", func(context.Context) ([]byte, error) { ran++; return want, nil })
			if err != nil {
				return false, err
			}
			if _, err := durable.Step(ctx, "small", func(context.Context) (int, error) { return 1, nil }); err != nil {
				return false, err
			}
			signal, err := durable.Await[[]byte](ctx, "go")
			return bytes.Equal(got, want) && bytes.Equal(signal, want), err
		}
		s := open()
		for range 2 {
			e := newEngine(t, s)
			durable.Register(e, "wf", wf)
			if err := durable.Start(t.Context(), e, "wf", "r1", "in"); err != nil {
				t.Fatal(err)
			}
			stop := work(t, e)
			if ran == 0 {
				waitForStatus(t, s, store.StatusWaiting)
				stop()
				if err := durable.Signal(t.Context(), e, "r1", "go", want); err != nil {
					t.Fatal(err)
				}
				continue
			}
			if out, err := result[bool](t, e); err != nil || !out {
				t.Errorf("the replayed output is the same: %v, %v", out, err)
			}
		}
		if ran != 1 {
			t.Errorf("the step ran %d times, want 1", ran)
		}
		entries, err := s.Load(t.Context(), "r1", 0)
		if err != nil || len(entries) != 3 {
			t.Fatalf("journal: %d entries, %v", len(entries), err)
		}
		for i, large := range []bool{true, false, true} {
			if e := entries[i]; (e.BlobHash != nil) != large || (e.Output == nil) != large {
				t.Errorf("%s: %d bytes in the journal, blob %x", e.Name, len(e.Output), e.BlobHash)
			}
		}
	})
}

func TestIdempotencyKeyStable(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	var mu sync.Mutex
	keys := map[string][]string{}
	note := func(ctx context.Context, step string) int {
		mu.Lock()
		defer mu.Unlock()
		keys[step] = append(keys[step], durable.IdempotencyKey(ctx))
		return len(keys[step])
	}
	stuck := make(chan struct{})
	wf := func(ctx durable.Context, _ string) (string, error) {
		other := durable.Go(ctx, "other", func(ctx context.Context) (int, error) { return note(ctx, "other"), nil })
		if _, err := other.Wait(ctx); err != nil {
			return "", err
		}
		_, err := durable.Step(ctx, "charge", func(ctx context.Context) (int, error) {
			switch note(ctx, "charge") {
			case 1:
				return 0, errors.New("try again")
			case 2: // The worker stops here, and the next one runs the step again.
				close(stuck)
				<-ctx.Done()
				return 0, ctx.Err()
			}
			return 0, nil
		})
		return "outside: " + durable.IdempotencyKey(ctx), err
	}
	first := newEngine(t, s)
	durable.Register(first, "wf", wf)
	if err := durable.Start(t.Context(), first, "wf", "r1", "in"); err != nil {
		t.Fatal(err)
	}
	stop := work(t, first)
	<-stuck
	stop()
	second := newEngine(t, s)
	durable.Register(second, "wf", wf)
	work(t, second)
	if out, err := result[string](t, second); err != nil || out != "outside: " {
		t.Errorf("got %q, %v", out, err)
	}
	if got := strings.Join(keys["charge"], " "); got != "r1/2 r1/2 r1/2" {
		t.Errorf("keys of the three attempts: %s", got)
	}
	if got := strings.Join(keys["other"], " "); got != "r1/1" {
		t.Errorf("key of the other step: %s", got)
	}
}

// A gap before a snapshot would never be filled, because later attempts begin
// after it.
func TestSnapshotWaitsForSteps(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	finished := make(chan struct{})
	out, err := runOnce(t, s, func(ctx durable.Context, _ string) (bool, error) {
		durable.Go(ctx, "slow", func(context.Context) (int, error) {
			time.Sleep(50 * time.Millisecond)
			close(finished)
			return 1, nil
		})
		if err := durable.Snapshot(ctx, "state"); err != nil {
			return false, err
		}
		select {
		case <-finished:
			return true, nil
		default:
			return false, nil
		}
	})
	if err != nil || !out {
		t.Errorf("the step had finished: %v, %v", out, err)
	}
}
