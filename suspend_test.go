package durable_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syedshariq-a/durable"
	"github.com/syedshariq-a/durable/store"
	"github.com/syedshariq-a/durable/store/sqlite"
)

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock() *testClock {
	return &testClock{now: time.Date(2026, 1, 1, 0, 0, 0, 123456789, time.UTC)}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func clockedStore(t *testing.T, c *testClock) *sqlite.Store {
	t.Helper()
	s, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "durable.db"), sqlite.WithClock(c.Now))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func waitForStatus(t *testing.T, s durable.Store, want store.Status) *store.Run {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(time.Millisecond) {
		r, err := s.GetRun(t.Context(), "r1")
		if err != nil {
			t.Fatal(err)
		}
		if r.Status == want {
			return r
		}
		if time.Now().After(deadline) {
			t.Fatalf("the run is %s, want %s", r.Status, want)
		}
	}
}

// counted returns a step function that counts its runs.
func counted(n *atomic.Int32) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { return int(n.Add(1)), nil }
}

func TestSleepSurvivesRestart(t *testing.T) {
	t.Parallel()
	clock := newTestClock()
	s := clockedStore(t, clock)
	var before, after atomic.Int32
	wf := func(ctx durable.Context, _ string) (time.Duration, error) {
		began := durable.Now(ctx)
		if _, err := durable.Step(ctx, "before", counted(&before)); err != nil {
			return 0, err
		}
		if err := durable.Sleep(ctx, time.Hour); err != nil {
			return 0, err
		}
		if _, err := durable.Step(ctx, "after", counted(&after)); err != nil {
			return 0, err
		}
		return durable.Now(ctx).Sub(began), nil
	}
	worker := func() (*durable.Engine, func()) {
		e := newEngine(t, s, durable.WithClock(clock))
		durable.Register(e, "wf", wf)
		return e, work(t, e)
	}

	first, stop := worker()
	if err := durable.Start(t.Context(), first, "wf", "r1", "in"); err != nil {
		t.Fatal(err)
	}
	r := waitForStatus(t, s, store.StatusWaiting)
	if r.Worker != "" || !r.WakeAt.Equal(clock.Now().Add(time.Hour).Truncate(time.Microsecond)) {
		t.Errorf("sleeping run: %+v", r)
	}
	stop()

	second, _ := worker()
	clock.advance(59 * time.Minute)
	time.Sleep(150 * time.Millisecond) // A few polls.
	if r := waitForStatus(t, s, store.StatusWaiting); r.Epoch != 1 {
		t.Errorf("the run was claimed too early: %+v", r)
	}
	clock.advance(time.Minute)
	// The run took an hour and not longer: the sleep did not start again.
	if out, err := result[time.Duration](t, second); err != nil || out != time.Hour {
		t.Errorf("got %v, %v", out, err)
	}
	if before.Load() != 1 || after.Load() != 1 {
		t.Errorf("steps ran %d and %d times, want once each", before.Load(), after.Load())
	}
}

// A crash between the journal entry and the suspension keeps the time to wake.
func TestSleepIsNotRestarted(t *testing.T) {
	t.Parallel()
	clock := newTestClock()
	s := clockedStore(t, clock)
	wake := clock.Now().Add(time.Minute).Truncate(time.Microsecond)
	journaled(t, s, store.Entry{Seq: 1, Kind: store.KindSleep, Name: "sleep", Output: []byte(`"` + wake.Format(time.RFC3339Nano) + `"`)})
	e := newEngine(t, s, durable.WithClock(clock))
	durable.Register(e, "wf", func(ctx durable.Context, _ string) (string, error) {
		return "woke", durable.Sleep(ctx, time.Hour)
	})
	work(t, e)
	if r := waitForStatus(t, s, store.StatusWaiting); !r.WakeAt.Equal(wake) {
		t.Errorf("wakes at %v, want %v", r.WakeAt, wake)
	}
	clock.advance(time.Minute)
	if out, err := result[string](t, e); err != nil || out != "woke" {
		t.Errorf("got %q, %v", out, err)
	}
}

// The store decides when a sleep is over. A worker whose clock is behind must
// not hand the run back over and over.
func TestSleepWithClocksThatDiffer(t *testing.T) {
	t.Parallel()
	ahead, behind := newTestClock(), newTestClock()
	s := clockedStore(t, ahead)
	e := newEngine(t, s, durable.WithClock(behind))
	durable.Register(e, "wf", func(ctx durable.Context, _ string) (string, error) {
		return "woke", durable.Sleep(ctx, time.Hour)
	})
	if err := durable.Start(t.Context(), e, "wf", "r1", "in"); err != nil {
		t.Fatal(err)
	}
	work(t, e)
	waitForStatus(t, s, store.StatusWaiting)
	ahead.advance(time.Hour)
	if out, err := result[string](t, e); err != nil || out != "woke" {
		t.Errorf("got %q, %v", out, err)
	}
	if r := waitForStatus(t, s, store.StatusCompleted); r.Epoch != 2 {
		t.Errorf("the run was claimed %d times, want 2", r.Epoch)
	}
}

func TestSleepOfNoTime(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	if out, err := runOnce(t, s, func(ctx durable.Context, _ string) (string, error) {
		return "ok", errors.Join(durable.Sleep(ctx, 0), durable.Sleep(ctx, -time.Hour))
	}); err != nil || out != "ok" {
		t.Errorf("got %q, %v", out, err)
	}
	if r := waitForStatus(t, s, store.StatusCompleted); r.Epoch != 1 {
		t.Errorf("the run was claimed %d times, want 1", r.Epoch)
	}
}

func TestAwaitSignalOtherWorker(t *testing.T) {
	t.Parallel()
	onEachStore(t, func(t *testing.T, open func() durable.Store) {
		t.Helper()
		var before atomic.Int32
		wf := func(ctx durable.Context, _ string) (string, error) {
			if _, err := durable.Step(ctx, "before", counted(&before)); err != nil {
				return "", err
			}
			first, err := durable.Await[string](ctx, "color")
			if err != nil {
				return "", err
			}
			again, err := durable.Await[string](ctx, "color")
			return first + again, err
		}
		s := open()
		first := newEngine(t, s)
		durable.Register(first, "wf", wf)
		if err := durable.Start(t.Context(), first, "wf", "r1", "in"); err != nil {
			t.Fatal(err)
		}
		stop := work(t, first)
		if r := waitForStatus(t, s, store.StatusWaiting); r.Worker != "" || r.WaitSignal != "color" {
			t.Errorf("waiting run: %+v", r)
		}
		stop()

		// Nobody has the run now.
		if err := durable.Signal(t.Context(), first, "r1", "color", "red"); err != nil {
			t.Fatal(err)
		}
		if err := durable.Signal(t.Context(), first, "r1", "color", "blue"); !errors.Is(err, durable.ErrSignalTaken) {
			t.Errorf("another payload: got %v, want ErrSignalTaken", err)
		}
		second := newEngine(t, open())
		durable.Register(second, "wf", wf)
		work(t, second)
		if out, err := result[string](t, second); err != nil || out != "redred" {
			t.Errorf("got %q, %v", out, err)
		}
		if before.Load() != 1 {
			t.Errorf("the step before the wait ran %d times, want 1", before.Load())
		}
	})
}

func TestSignalBeforeAwait(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	e := newEngine(t, s)
	durable.Register(e, "wf", func(ctx durable.Context, _ string) (int, error) { return durable.Await[int](ctx, "n") })
	if err := durable.Signal(t.Context(), e, "r1", "n", 7); !errors.Is(err, durable.ErrRunNotFound) {
		t.Errorf("missing run: got %v, want ErrRunNotFound", err)
	}
	if err := durable.Start(t.Context(), e, "wf", "r1", "in"); err != nil {
		t.Fatal(err)
	}
	if err := durable.Signal(t.Context(), e, "r1", "n", 7); err != nil {
		t.Fatal(err)
	}
	work(t, e)
	if out, err := result[int](t, e); err != nil || out != 7 {
		t.Errorf("got %d, %v", out, err)
	}
	if r := waitForStatus(t, s, store.StatusCompleted); r.Epoch != 1 {
		t.Errorf("the run was claimed %d times, want 1", r.Epoch)
	}
}

func TestSignalOfAnotherType(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	e := newEngine(t, s)
	durable.Register(e, "wf", func(ctx durable.Context, _ string) (string, error) {
		if _, err := durable.Await[int](ctx, "n"); err == nil {
			return "", errors.New("no error")
		}
		return "the workflow decides", nil
	})
	if err := durable.Start(t.Context(), e, "wf", "r1", "in"); err != nil {
		t.Fatal(err)
	}
	if err := durable.Signal(t.Context(), e, "r1", "n", "seven"); err != nil {
		t.Fatal(err)
	}
	work(t, e)
	if out, err := result[string](t, e); err != nil || out != "the workflow decides" {
		t.Errorf("got %q, %v", out, err)
	}
}

func TestSignalNames(t *testing.T) {
	t.Parallel()
	e := newEngine(t, openStore(t))
	for _, name := range []string{"", "a\x00b", "a\xffb"} {
		if err := durable.Signal(t.Context(), e, "r1", name, nil); err == nil || errors.Is(err, durable.ErrRunNotFound) {
			t.Errorf("signal %q: got %v", name, err)
		}
		_, err := runOnce(t, openStore(t), func(ctx durable.Context, _ string) (int, error) { return durable.Await[int](ctx, name) })
		if err == nil || !strings.Contains(err.Error(), "signal") {
			t.Errorf("await %q: got %v", name, err)
		}
	}
}

// Steps in progress are not cut off when the workflow has to wait.
func TestSuspensionWaitsForSteps(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	e := newEngine(t, s)
	var ran atomic.Int32
	durable.Register(e, "wf", func(ctx durable.Context, _ string) (string, error) {
		f := durable.Go(ctx, "slow", func(ctx context.Context) (string, error) {
			ran.Add(1)
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(100 * time.Millisecond):
				return "done", nil
			}
		})
		if _, err := durable.Await[any](ctx, "go"); err != nil {
			return "", err
		}
		return f.Wait(ctx)
	})
	if err := durable.Start(t.Context(), e, "wf", "r1", "in"); err != nil {
		t.Fatal(err)
	}
	work(t, e)
	waitForStatus(t, s, store.StatusWaiting)
	if entries, err := s.Load(t.Context(), "r1", 0); err != nil || len(entries) != 1 {
		t.Errorf("journal of the waiting run: %+v, %v", entries, err)
	}
	if err := durable.Signal(t.Context(), e, "r1", "go", nil); err != nil {
		t.Fatal(err)
	}
	if out, err := result[string](t, e); err != nil || out != "done" || ran.Load() != 1 {
		t.Errorf("got %q, %v after %d runs of the step", out, err, ran.Load())
	}
}

func TestCancelAtBoundary(t *testing.T) {
	t.Parallel()
	onEachStore(t, func(t *testing.T, open func() durable.Store) {
		t.Helper()
		// Long enough to be renewed in time on a busy machine. A worker that loses its
		// lease does interrupt the steps.
		const lease = 1500 * time.Millisecond
		s := open()
		e := newEngine(t, s, durable.WithLease(lease))
		started, finish, unwound := make(chan struct{}), make(chan struct{}), make(chan struct{})
		var interrupted, next atomic.Bool
		durable.Register(e, "wf", func(ctx durable.Context, _ string) (int, error) {
			defer close(unwound)
			f := durable.Go(ctx, "parallel", func(ctx context.Context) (int, error) {
				<-finish
				time.Sleep(50 * time.Millisecond) // The workflow is at its next call by now.
				interrupted.Store(ctx.Err() != nil)
				return 2, nil
			})
			_, _ = durable.Step(ctx, "current", func(ctx context.Context) (int, error) {
				close(started)
				<-finish
				if ctx.Err() != nil {
					interrupted.Store(true)
				}
				return 1, nil
			})
			_, _ = durable.Step(ctx, "next", func(context.Context) (int, error) { next.Store(true); return 0, nil })
			return f.Wait(ctx)
		})
		if err := durable.Start(t.Context(), e, "wf", "r1", "in"); err != nil {
			t.Fatal(err)
		}
		stop := work(t, e)
		<-started
		if err := durable.Cancel(t.Context(), e, "r1"); err != nil {
			t.Fatal(err)
		}
		if _, err := result[int](t, e); !errors.Is(err, durable.ErrCancelled) {
			t.Errorf("result: got %v, want ErrCancelled", err)
		}
		time.Sleep(lease * 5 / 4) // No heartbeat works now, but that must not interrupt the steps.
		close(finish)
		<-unwound
		stop()
		if interrupted.Load() || next.Load() {
			t.Errorf("steps in progress were interrupted: %v; the next step ran: %v", interrupted.Load(), next.Load())
		}
		entries, err := s.Load(t.Context(), "r1", 0)
		if err != nil || len(entries) != 2 {
			t.Errorf("journal: %+v, %v; want the two steps that were in progress", entries, err)
		}
		if r := waitForStatus(t, s, store.StatusCancelled); r.Epoch != 1 {
			t.Errorf("run: %+v", r)
		}
	})
}

// A run that is cancelled during its last step does not complete after all.
func TestCancelDuringLastStep(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	e := newEngine(t, s)
	started, finish := make(chan struct{}), make(chan struct{})
	durable.Register(e, "wf", func(ctx durable.Context, _ string) (int, error) {
		return durable.Step(ctx, "last", func(context.Context) (int, error) { close(started); <-finish; return 1, nil })
	})
	if err := durable.Start(t.Context(), e, "wf", "r1", "in"); err != nil {
		t.Fatal(err)
	}
	stop := work(t, e)
	<-started
	if err := durable.Cancel(t.Context(), e, "r1"); err != nil {
		t.Fatal(err)
	}
	close(finish)
	stop()
	if _, err := result[int](t, e); !errors.Is(err, durable.ErrCancelled) {
		t.Errorf("got %v, want ErrCancelled", err)
	}
}

// A run nobody works on is over as soon as it is cancelled.
func TestCancelWaitingRun(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	e := newEngine(t, s)
	durable.Register(e, "wf", func(ctx durable.Context, _ string) (int, error) { return durable.Await[int](ctx, "go") })
	if err := durable.Start(t.Context(), e, "wf", "r1", "in"); err != nil {
		t.Fatal(err)
	}
	work(t, e)
	waitForStatus(t, s, store.StatusWaiting)
	for range 2 {
		if err := durable.Cancel(t.Context(), e, "r1"); err != nil {
			t.Fatal(err)
		}
	}
	if err := durable.Signal(t.Context(), e, "r1", "go", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := result[int](t, e); !errors.Is(err, durable.ErrCancelled) {
		t.Errorf("got %v, want ErrCancelled", err)
	}
}
