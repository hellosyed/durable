package durable

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/syedshariq-a/durable/store"
	"github.com/syedshariq-a/durable/store/sqlite"
)

// An op is one part of a random workflow.
type op struct {
	kind string // step, fail, batch, now, sleep, await or snapshot
	size int    // of a batch
}

// crashingStore stops working after a number of writes, as if the process had
// died there: from then on, nothing the worker does reaches the store. The last
// write may still arrive, with the worker dying before it hears of it.
type crashingStore struct {
	store.Store

	mu      sync.Mutex
	left    int // writes until the crash; negative means never
	arrives bool
	crashed bool
}

var errCrash = errors.New("the process has died")

func (s *crashingStore) write(do func() error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.crashed {
		return errCrash
	}
	if s.left == 0 {
		s.crashed = true
		if s.arrives {
			_ = do()
		}
		return errCrash
	}
	s.left--
	return do()
}

func (s *crashingStore) Append(ctx context.Context, id string, epoch int64, e store.Entry) error {
	return s.write(func() error { return s.Store.Append(ctx, id, epoch, e) })
}

func (s *crashingStore) Suspend(ctx context.Context, id string, epoch int64, w store.Wait) error {
	return s.write(func() error { return s.Store.Suspend(ctx, id, epoch, w) })
}

func (s *crashingStore) SetStatus(ctx context.Context, id string, epoch int64, st store.Status, out []byte, msg string) error {
	return s.write(func() error { return s.Store.SetStatus(ctx, id, epoch, st, out, msg) })
}

type manualClock struct{ now time.Time } // Only changed while no worker runs.

func (c *manualClock) Now() time.Time { return c.now }

// Any workflow gives the same output however often it crashes, makes no
// journaled step twice, and leaves a journal without gaps.
func TestRandomWorkflowsSurviveCrashes(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	rapid.Check(t, func(t *rapid.T) {
		program := rapid.SliceOfN(rapid.Custom(func(t *rapid.T) op {
			return op{
				kind: rapid.SampledFrom([]string{"step", "fail", "batch", "now", "sleep", "await", "snapshot"}).Draw(t, "kind"),
				size: rapid.IntRange(1, 4).Draw(t, "size"),
			}
		}), 1, 8).Draw(t, "program")

		clock := &manualClock{time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
		path := filepath.Join(dir, "db")
		for _, suffix := range []string{"", "-wal", "-shm"} {
			_ = os.Remove(path + suffix)
		}
		db, err := sqlite.Open(context.Background(), path, sqlite.WithClock(clock.Now))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		w := &programRun{t: t, db: db, program: program}

		for attempt := 0; ; attempt++ {
			if attempt > 200 {
				t.Fatal("the run does not end")
			}
			crash := &crashingStore{Store: db, left: -1}
			if attempt < 20 { // After that, let it finish.
				crash.left = rapid.IntRange(-1, 5).Draw(t, "writes until the crash")
				crash.arrives = rapid.Bool().Draw(t, "last write arrives")
			}
			w.loadJournal()
			e := New(crash, WithClock(clock), WithLease(time.Hour), WithLogger(slog.New(slog.DiscardHandler)))
			Register(e, "wf", w.workflow)
			if attempt == 0 {
				if err := Start(context.Background(), e, "wf", "r1", 0); err != nil {
					t.Fatal(err)
				}
			}
			r, err := e.claim(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if r != nil {
				e.execute(context.Background(), r, time.Now())
			}
			if r, err = db.GetRun(context.Background(), "r1"); err != nil {
				t.Fatal(err)
			}
			switch r.Status {
			case store.StatusCompleted:
				w.check(e)
				return
			case store.StatusRunning: // It crashed. Let the lease run out.
				clock.now = clock.now.Add(time.Hour)
			case store.StatusWaiting:
				if r.WaitSignal == "" {
					clock.now = r.WakeAt
				} else if err := Signal(context.Background(), e, "r1", r.WaitSignal, r.WaitSignal); err != nil {
					t.Fatal(err)
				}
			case store.StatusPending, store.StatusFailed, store.StatusCancelled:
				t.Fatalf("the run is %s: %s", r.Status, r.Error)
			}
		}
	})
}

type programRun struct {
	t       *rapid.T
	db      store.Store
	program []op
	saved   map[string]bool // the steps that were in the journal before this attempt

	mu    sync.Mutex
	again []string // steps that ran though they were in the journal
}

func (w *programRun) loadJournal() []store.Entry {
	entries, err := w.db.Load(context.Background(), "r1", 0)
	if err != nil {
		w.t.Fatal(err)
	}
	w.saved = map[string]bool{}
	for _, e := range entries {
		w.saved[e.Name] = true
	}
	return entries
}

func (w *programRun) step(name string, fails bool) (string, func(context.Context) (string, error), StepOption) {
	return name, func(context.Context) (string, error) {
		if w.saved[name] {
			w.mu.Lock()
			defer w.mu.Unlock()
			w.again = append(w.again, name)
		}
		if fails {
			return "", errors.New("no")
		}
		return "result of " + name, nil
	}, WithRetry(RetryPolicy{MaxAttempts: 1})
}

type programState struct {
	Next int
	Out  []string
	Last time.Time
}

func (w *programRun) workflow(ctx Context, _ int) ([]string, error) {
	s, _, err := LatestSnapshot[programState](ctx)
	if err != nil {
		return nil, err
	}
	out, last := s.Out, s.Last
	add := func(s string, err error) {
		if err != nil {
			s = err.Error()
		}
		out = append(out, s)
	}
	for i := s.Next; i < len(w.program); i++ {
		o := w.program[i]
		name := fmt.Sprintf("%s %d", o.kind, i)
		switch o.kind {
		case "step", "fail":
			n, fn, opt := w.step(name, o.kind == "fail")
			add(Step(ctx, n, fn, opt))
		case "batch":
			var futures []Future[string]
			for j := range o.size {
				n, fn, opt := w.step(fmt.Sprintf("%s.%d", name, j), j == 2)
				futures = append(futures, Go(ctx, n, fn, opt))
			}
			for _, f := range futures {
				add(f.Wait(ctx))
			}
		case "now":
			now := Now(ctx)
			add(fmt.Sprint("time goes on: ", !now.Before(last)), nil)
			last = now
		case "sleep":
			add("slept", Sleep(ctx, time.Duration(o.size)*time.Minute))
		case "await":
			add(Await[string](ctx, name))
		case "snapshot":
			if err := Snapshot(ctx, programState{Next: i + 1, Out: out, Last: last}); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// check compares the output with what the program should give, worked out without
// the engine.
func (w *programRun) check(e *Engine) {
	var want []string
	seq := 0
	step := func(name string, fails bool) {
		seq++
		if fails {
			want = append(want, (&StepError{Name: name, Seq: int64(seq), Attempts: 1, Message: "no"}).Error())
			return
		}
		want = append(want, "result of "+name)
	}
	for i, o := range w.program {
		name := fmt.Sprintf("%s %d", o.kind, i)
		switch o.kind {
		case "step", "fail":
			step(name, o.kind == "fail")
		case "batch":
			for j := range o.size {
				step(fmt.Sprintf("%s.%d", name, j), j == 2)
			}
		case "snapshot":
			seq++
		default:
			seq++
			want = append(want, map[string]string{"now": "time goes on: true", "sleep": "slept", "await": name}[o.kind])
		}
	}
	got, err := Result[[]string](context.Background(), e, "r1")
	if err != nil || fmt.Sprint(got) != fmt.Sprint(want) {
		w.t.Errorf("got  %q, %v\nwant %q", got, err, want)
	}
	entries := w.loadJournal()
	if len(entries) != seq {
		w.t.Errorf("%d journal entries, want %d", len(entries), seq)
	}
	for i, entry := range entries {
		if entry.Seq != int64(i+1) {
			w.t.Errorf("entry %d has seq %d", i, entry.Seq)
		}
	}
	if len(w.again) > 0 {
		w.t.Errorf("ran again: %q", w.again)
	}
}
