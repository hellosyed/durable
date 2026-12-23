package durable_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syedshariq-a/durable"
	"github.com/syedshariq-a/durable/store"
	"github.com/syedshariq-a/durable/store/sqlite"
)

var once = durable.WithRetry(durable.RetryPolicy{MaxAttempts: 1})

func openStore(t *testing.T) *sqlite.Store {
	t.Helper()
	s, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "durable.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func newEngine(t *testing.T, s durable.Store, opts ...durable.Option) *durable.Engine {
	t.Helper()
	return durable.New(s, append([]durable.Option{durable.WithLogger(slog.New(slog.DiscardHandler))}, opts...)...)
}

// work runs a worker until the returned function or the end of the test stops it.
func work(t *testing.T, e *durable.Engine) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := e.Work(ctx); err != nil {
			t.Errorf("Work: %v", err)
		}
	}()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

func result[T any](t *testing.T, e *durable.Engine) (T, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	out, err := durable.Result[T](ctx, e, "r1")
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("the run did not end")
	}
	return out, err
}

// runOnce registers wf, starts it as r1 and works on it to the end.
func runOnce[T any](t *testing.T, s durable.Store, wf durable.Workflow[string, T]) (T, error) {
	t.Helper()
	e := newEngine(t, s)
	durable.Register(e, "wf", wf)
	if err := durable.Start(t.Context(), e, "wf", "r1", "in"); err != nil {
		t.Fatal(err)
	}
	defer work(t, e)()
	return result[T](t, e)
}

// journaled saves r1 as a run that was handed back with these entries.
func journaled(t *testing.T, s durable.Store, entries ...store.Entry) {
	t.Helper()
	ctx := t.Context()
	if err := s.CreateRun(ctx, store.Run{ID: "r1", Workflow: "wf", Input: []byte(`"in"`)}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Claim(ctx, claimant("earlier"), time.Minute)
	if err != nil || r == nil {
		t.Fatalf("claim: %v, %v", r, err)
	}
	for _, e := range entries {
		if err := s.Append(ctx, r.ID, r.Epoch, e); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SetStatus(ctx, r.ID, r.Epoch, store.StatusPending, nil, ""); err != nil {
		t.Fatal(err)
	}
}

func claimant(worker string) store.Claimant {
	return store.Claimant{Worker: worker, Workflows: []string{"wf"}}
}

func step(seq int64, name, output string) store.Entry {
	return store.Entry{Seq: seq, Kind: store.KindStep, Name: name, Output: []byte(output)}
}

func one(context.Context) (int, error) { return 1, nil }

func TestStartIdempotent(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	e := newEngine(t, s)
	var ran atomic.Int32
	durable.Register(e, "wf", func(ctx durable.Context, in string) (string, error) {
		return durable.Step(ctx, "count", func(context.Context) (string, error) {
			ran.Add(1)
			return in, nil
		})
	})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := durable.Start(t.Context(), e, "wf", "r1", "first"); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	stop := work(t, e)
	if out, err := result[string](t, e); err != nil || out != "first" {
		t.Fatalf("got %q, %v", out, err)
	}

	// Starting it again after it ended neither runs it nor changes it.
	if err := durable.Start(t.Context(), e, "wf", "r1", "second"); err != nil {
		t.Fatal(err)
	}
	stop()
	if r, err := s.Claim(t.Context(), claimant("w"), time.Minute); err != nil || r != nil {
		t.Errorf("there is still a run to claim: %+v, %v", r, err)
	}
	if out, err := result[string](t, e); err != nil || out != "first" {
		t.Errorf("got %q, %v", out, err)
	}
	if n := ran.Load(); n != 1 {
		t.Errorf("step ran %d times, want 1", n)
	}
}

func TestStartUnknownWorkflow(t *testing.T) {
	t.Parallel()
	e := newEngine(t, openStore(t))
	if err := durable.Start(t.Context(), e, "nope", "r1", 1); !errors.Is(err, durable.ErrUnknownWorkflow) {
		t.Errorf("got %v, want ErrUnknownWorkflow", err)
	}
	if _, err := durable.Result[int](t.Context(), e, "r1"); !errors.Is(err, durable.ErrRunNotFound) {
		t.Errorf("got %v, want ErrRunNotFound", err)
	}
}

func TestJournalContents(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	_, err := runOnce(t, s, func(ctx durable.Context, _ string) (int, error) {
		durable.Now(ctx)
		return durable.Step(ctx, "one", one, durable.WithInput("x"))
	})
	if err != nil {
		t.Fatal(err)
	}
	entries, err := s.Load(t.Context(), "r1", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("got %d entries, want 2", len(entries))
	}
	if e := entries[0]; e.Seq != 1 || e.Kind != store.KindNow {
		t.Errorf("first entry: %+v", e)
	}
	e := entries[1]
	if e.Seq != 2 || e.Kind != store.KindStep || e.Name != "one" || string(e.Output) != "1" ||
		len(e.InputHash) != 32 || e.Epoch != 1 || e.CompletedAt.IsZero() {
		t.Errorf("second entry: %+v", e)
	}
}

// A workflow has to see the same value on the first run as on a replay, even
// for a type that loses something in JSON.
func TestLiveResultMatchesReplay(t *testing.T) {
	t.Parallel()
	type lossy struct {
		Kept   string
		hidden string
	}
	out, err := runOnce(t, openStore(t), func(ctx durable.Context, _ string) (string, error) {
		v, err := durable.Step(ctx, "lossy", func(context.Context) (lossy, error) {
			return lossy{Kept: "kept", hidden: "hidden"}, nil
		})
		return v.Kept + v.hidden, err
	})
	if err != nil || out != "kept" {
		t.Errorf("got %q, %v; the first run saw a field that a replay would not", out, err)
	}
}

type fixedClock time.Time

func (c fixedClock) Now() time.Time { return time.Time(c) }

func TestNowIsReplayed(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	early := time.Date(2026, 1, 2, 3, 4, 5, 6789, time.FixedZone("east", 3600))
	var seen []time.Time
	wf := func(ctx durable.Context, _ string) (int, error) {
		seen = append(seen, durable.Now(ctx))
		return durable.Step(ctx, "wait", func(sctx context.Context) (int, error) {
			if len(seen) > 1 {
				return 0, nil
			}
			<-sctx.Done()
			return 0, sctx.Err()
		})
	}
	first := newEngine(t, s, durable.WithClock(fixedClock(early)))
	durable.Register(first, "wf", wf)
	if err := durable.Start(t.Context(), first, "wf", "r1", "in"); err != nil {
		t.Fatal(err)
	}
	stop := work(t, first)
	waitForEntries(t, s, 1)
	stop()

	second := newEngine(t, s, durable.WithClock(fixedClock(early.Add(time.Hour))))
	durable.Register(second, "wf", wf)
	stop = work(t, second)
	if _, err := result[int](t, second); err != nil {
		t.Fatal(err)
	}
	stop()
	if len(seen) != 2 || seen[0] != early.UTC() || seen[1] != early.UTC() {
		t.Errorf("Now returned %v, want %v twice", seen, early.UTC())
	}
}

func waitForEntries(t *testing.T, s durable.Store, n int) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		entries, err := s.Load(t.Context(), "r1", 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) >= n {
			return
		}
	}
	t.Fatalf("the journal never got %d entries", n)
}

// Stopping a worker is not the step's fault: nothing is journaled for the step,
// and the run is there for the next worker at once, long before the lease ends.
func TestShutdownIsNotAStepFailure(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	started := make(chan struct{}, 1)
	var stopped atomic.Bool
	wf := func(ctx durable.Context, _ string) (string, error) {
		// A workflow that ignores the error must not complete the run with it.
		out, _ := durable.Step(ctx, "slow", func(sctx context.Context) (string, error) {
			if stopped.Load() {
				return "done", nil
			}
			started <- struct{}{}
			<-sctx.Done()
			return "", sctx.Err()
		}, once)
		return out, nil
	}
	first := newEngine(t, s)
	durable.Register(first, "wf", wf)
	if err := durable.Start(t.Context(), first, "wf", "r1", "in"); err != nil {
		t.Fatal(err)
	}
	stop := work(t, first)
	<-started
	stopped.Store(true)
	stop()
	if r, err := s.GetRun(t.Context(), "r1"); err != nil || r.Status != store.StatusPending {
		t.Fatalf("run after shutdown: %+v, %v", r, err)
	}

	second := newEngine(t, s)
	durable.Register(second, "wf", wf)
	work(t, second)
	if out, err := result[string](t, second); err != nil || out != "done" {
		t.Errorf("got %q, %v", out, err)
	}
}

func TestStepRetries(t *testing.T) {
	t.Parallel()
	fast := durable.RetryPolicy{MaxAttempts: 3, InitialBackoff: time.Millisecond}
	for _, tc := range []struct {
		name     string
		opts     []durable.StepOption
		fn       func(ctx context.Context, attempt int) (any, error)
		attempts int
		err      string // empty if the step succeeds
	}{
		{
			name: "succeeds on the third attempt",
			fn: func(_ context.Context, n int) (any, error) {
				if n < 3 {
					return nil, errors.New("not yet")
				}
				return "ok", nil
			},
			attempts: 3,
		},
		{
			name:     "a panic is a failed attempt",
			fn:       func(context.Context, int) (any, error) { panic("boom") },
			attempts: 3, err: "panic: boom",
		},
		{
			name: "a timeout is a failed attempt",
			opts: []durable.StepOption{durable.WithTimeout(time.Millisecond)},
			fn: func(ctx context.Context, _ int) (any, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
			attempts: 3, err: "deadline exceeded",
		},
		{
			name:     "a result that has no JSON is not tried again",
			fn:       func(context.Context, int) (any, error) { return func() {}, nil },
			attempts: 1, err: "encode result",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			attempts := 0
			_, err := runOnce(t, openStore(t), func(ctx durable.Context, _ string) (any, error) {
				return durable.Step(ctx, "s", func(ctx context.Context) (any, error) {
					attempts++
					return tc.fn(ctx, attempts)
				}, append(tc.opts, durable.WithRetry(fast))...)
			})
			if attempts != tc.attempts {
				t.Errorf("%d attempts, want %d", attempts, tc.attempts)
			}
			if tc.err == "" {
				if err != nil {
					t.Error(err)
				}
				return
			}
			// The type survives the trip through the store to Result.
			se, ok := errors.AsType[*durable.StepError](err)
			if !ok {
				t.Fatalf("got %v, want a StepError", err)
			}
			if se.Name != "s" || se.Seq != 1 || se.Attempts != tc.attempts || !strings.Contains(se.Message, tc.err) {
				t.Errorf("got %+v", se)
			}
		})
	}
}

func TestReplayMismatch(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		journal       []store.Entry
		wf            durable.Workflow[string, int]
		seq           int64
		expected, got string
	}{
		{
			name:    "another kind of call",
			journal: []store.Entry{step(1, "one", "1")},
			wf: func(ctx durable.Context, _ string) (int, error) {
				durable.Now(ctx)
				return 0, nil
			},
			seq: 1, expected: `step "one"`, got: `now "now"`,
		},
		{
			name: "another input",
			journal: []store.Entry{{
				Seq: 1, Kind: store.KindStep, Name: "one", Output: []byte("1"), InputHash: []byte("old hash"),
			}},
			wf: func(ctx durable.Context, in string) (int, error) {
				return durable.Step(ctx, "one", one, durable.WithInput(in))
			},
			seq: 1, expected: `step "one" with input`, got: `step "one" with input`,
		},
		{
			name:    "fewer calls",
			journal: []store.Entry{step(1, "one", "1"), step(2, "two", "2"), step(3, "three", "3")},
			wf: func(ctx durable.Context, _ string) (int, error) {
				return durable.Step(ctx, "one", one)
			},
			seq: 2, expected: `step "two"`, got: "no more calls",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := openStore(t)
			journaled(t, s, tc.journal...)
			_, err := runOnce(t, s, tc.wf)
			nd, ok := errors.AsType[*durable.NonDeterminismError](err)
			if !ok {
				t.Fatalf("got %v, want a NonDeterminismError", err)
			}
			if nd.Seq != tc.seq || !strings.HasPrefix(nd.Expected, tc.expected) || !strings.HasPrefix(nd.Got, tc.got) {
				t.Errorf("got %+v", nd)
			}
		})
	}
}

// Workflow code that ignores errors, recovers panics and works in deferred
// functions still can't get past a mismatch.
func TestWorkflowCannotOutliveAMismatch(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	journaled(t, s, step(1, "old", "1"))
	var deferredRan, wentOn atomic.Bool
	_, err := runOnce(t, s, func(ctx durable.Context, _ string) (int, error) {
		defer func() {
			_ = recover()
			_, _ = durable.Step(ctx, "cleanup", func(context.Context) (int, error) {
				deferredRan.Store(true)
				return 0, nil
			})
		}()
		func() {
			defer func() { _ = recover() }()
			_, _ = durable.Step(ctx, "new", one)
		}()
		wentOn.Store(true)
		return 0, nil
	})
	if _, ok := errors.AsType[*durable.NonDeterminismError](err); !ok {
		t.Errorf("got %v, want a NonDeterminismError", err)
	}
	if wentOn.Load() || deferredRan.Load() {
		t.Errorf("after the mismatch: workflow went on %v, deferred step ran %v", wentOn.Load(), deferredRan.Load())
	}
}

func TestRunFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		wf   durable.Workflow[string, int]
		want string
	}{
		{"error", func(durable.Context, string) (int, error) { return 0, errors.New("no stock") }, "no stock"},
		{"panic", func(durable.Context, string) (int, error) { panic("boom") }, "workflow panicked: boom"},
		{"nested step", func(ctx durable.Context, _ string) (int, error) {
			return durable.Step(ctx, "outer", func(context.Context) (int, error) {
				return durable.Step(ctx, "inner", one)
			})
		}, `step "inner" was called inside step "outer"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := runOnce(t, openStore(t), tc.wf)
			if re, ok := errors.AsType[*durable.RunError](err); !ok || !strings.Contains(re.Message, tc.want) {
				t.Errorf("got %v, want a RunError with %q", err, tc.want)
			}
		})
	}
}

// When another worker takes the run over in the middle of a step, the first
// worker's result is thrown away and it changes nothing.
func TestLostLeaseWritesNothing(t *testing.T) {
	t.Parallel()
	s := pausedStore{openStore(t)}
	e := newEngine(t, s, durable.WithLease(10*time.Millisecond))
	var wentOn atomic.Bool
	claimed := make(chan *store.Run, 1)
	durable.Register(e, "wf", func(ctx durable.Context, _ string) (int, error) {
		n, err := durable.Step(ctx, "one", func(ctx context.Context) (int, error) {
			time.Sleep(20 * time.Millisecond)
			r, err := s.Claim(ctx, claimant("other"), time.Minute)
			claimed <- r
			return 1, err
		}, once)
		wentOn.Store(true)
		return n, err
	})
	if err := durable.Start(t.Context(), e, "wf", "r1", "in"); err != nil {
		t.Fatal(err)
	}
	stop := work(t, e)
	other := <-claimed
	stop()
	if other == nil {
		t.Fatal("the other worker did not get the run")
	}
	entries, err := s.Load(t.Context(), "r1", 0)
	if err != nil || len(entries) != 0 {
		t.Errorf("journal: %+v, %v; want it empty", entries, err)
	}
	r, err := s.GetRun(t.Context(), "r1")
	if err != nil || r.Status != store.StatusRunning || r.Worker != "other" || r.Epoch != other.Epoch {
		t.Errorf("run: %+v, %v; want it untouched", r, err)
	}
	if wentOn.Load() {
		t.Error("the workflow went on after losing the run")
	}
}

func TestCodeVersionIsRecorded(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	e := newEngine(t, s, durable.WithCodeVersion("abc123"))
	durable.Register(e, "wf", func(durable.Context, json.RawMessage) (int, error) { return 0, nil })
	if err := durable.Start(t.Context(), e, "wf", "r1", 1); err != nil {
		t.Fatal(err)
	}
	if r, err := s.GetRun(t.Context(), "r1"); err != nil || r.CodeVersion != "abc123" {
		t.Errorf("got %+v, %v", r, err)
	}
}

func TestGoSeqOrder(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	var finished []string
	out, err := runOnce(t, s, func(ctx durable.Context, _ string) (string, error) {
		// Each step waits until the journal has the one after it.
		var futures []durable.Future[string]
		for i, name := range []string{"a", "b", "c"} {
			futures = append(futures, durable.Go(ctx, name, func(context.Context) (string, error) {
				if i < 2 {
					waitForEntries(t, s, 2-i)
				}
				finished = append(finished, name) // The waiting puts these in order.
				return name, nil
			}))
		}
		var out strings.Builder
		for _, f := range futures {
			v, err := f.Wait(ctx)
			if err != nil {
				return "", err
			}
			out.WriteString(v)
		}
		return out.String(), nil
	})
	if err != nil || out != "abc" {
		t.Fatalf("got %q, %v", out, err)
	}
	if got := strings.Join(finished, ""); got != "cba" {
		t.Fatalf("finished in order %q, so this shows nothing", got)
	}
	entries, err := s.Load(t.Context(), "r1", 0)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"a", "b", "c"} {
		if entries[i].Name != want || entries[i].Seq != int64(i+1) {
			t.Errorf("entry %d is seq %d %q, want %q", i, entries[i].Seq, entries[i].Name, want)
		}
	}
}

// A crash in the middle of a batch leaves gaps, which only the steps they
// belong to may fill.
func TestGoFillsGaps(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	journaled(t, s, step(2, "s2", "20"), step(4, "s4", "40"))
	var mu sync.Mutex
	ran := map[int]int{}
	out, err := runOnce(t, s, func(ctx durable.Context, _ string) (int, error) {
		var futures []durable.Future[int]
		for i := 1; i <= 4; i++ {
			futures = append(futures, durable.Go(ctx, fmt.Sprintf("s%d", i), func(context.Context) (int, error) {
				mu.Lock()
				defer mu.Unlock()
				ran[i]++
				return i, nil
			}))
		}
		sum := 0
		for _, f := range futures {
			v, err := f.Wait(ctx)
			if err != nil {
				return 0, err
			}
			sum += v
		}
		return sum, nil
	})
	if err != nil || out != 1+20+3+40 {
		t.Errorf("got %d, %v", out, err)
	}
	if len(ran) != 2 || ran[1] != 1 || ran[3] != 1 {
		t.Errorf("steps that ran: %v, want 1 and 3 once", ran)
	}
}

func TestGoFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		fn   func(context.Context) (int, error)
		want string
	}{
		{"error", func(context.Context) (int, error) { return 0, errors.New("no stock") }, `step "s" (seq 1) failed after 1 attempt(s): no stock`},
		{"panic", func(context.Context) (int, error) { panic("boom") }, "panic: boom"},
		{"goexit", func(context.Context) (int, error) { runtime.Goexit(); return 0, nil }, `step "s" ended its goroutine without returning`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := runOnce(t, openStore(t), func(ctx durable.Context, _ string) (int, error) {
				return durable.Go(ctx, "s", tc.fn, once).Wait(ctx)
			})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("got %v, want %q", err, tc.want)
			}
		})
	}
}

// A run is not over while a step it started is still at work.
func TestRunWaitsForItsSteps(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	out, err := runOnce(t, s, func(ctx durable.Context, _ string) (string, error) {
		durable.Go(ctx, "forgotten", func(context.Context) (int, error) {
			time.Sleep(50 * time.Millisecond)
			return 1, nil
		})
		return "done", nil
	})
	if err != nil || out != "done" {
		t.Fatalf("got %q, %v", out, err)
	}
	if entries, err := s.Load(t.Context(), "r1", 0); err != nil || len(entries) != 1 {
		t.Errorf("journal when the run ended: %+v, %v", entries, err)
	}
}

// Stopping the worker in the middle of a batch keeps what is finished, and says
// nothing about the rest, even if the workflow never waited for it.
func TestShutdownMidBatch(t *testing.T) {
	t.Parallel()
	for _, waits := range []bool{true, false} {
		t.Run(fmt.Sprintf("waits=%v", waits), func(t *testing.T) {
			t.Parallel()
			s := openStore(t)
			e := newEngine(t, s)
			durable.Register(e, "wf", func(ctx durable.Context, _ string) (int, error) {
				durable.Go(ctx, "quick", one)
				slow := durable.Go(ctx, "slow", func(ctx context.Context) (int, error) {
					<-ctx.Done()
					return 0, ctx.Err()
				}, once)
				if waits {
					return slow.Wait(ctx)
				}
				return 0, nil
			})
			if err := durable.Start(t.Context(), e, "wf", "r1", "in"); err != nil {
				t.Fatal(err)
			}
			stop := work(t, e)
			waitForEntries(t, s, 1)
			stop()
			entries, err := s.Load(t.Context(), "r1", 0)
			if err != nil || len(entries) != 1 || entries[0].Name != "quick" {
				t.Errorf("journal: %+v, %v", entries, err)
			}
			if r, err := s.GetRun(t.Context(), "r1"); err != nil || r.Status != store.StatusPending {
				t.Errorf("run: %+v, %v", r, err)
			}
		})
	}
}

// When one step of a batch finds that the run belongs to another worker, the
// others are told to stop and the run is left alone.
func TestLostLeaseMidBatch(t *testing.T) {
	t.Parallel()
	s := pausedStore{openStore(t)}
	e := newEngine(t, s, durable.WithLease(10*time.Millisecond))
	claimed := make(chan *store.Run, 1)
	var wentOn atomic.Bool
	durable.Register(e, "wf", func(ctx durable.Context, _ string) (int, error) {
		sibling := durable.Go(ctx, "sibling", func(ctx context.Context) (int, error) {
			<-ctx.Done()
			return 0, ctx.Err()
		})
		durable.Go(ctx, "loses", func(ctx context.Context) (int, error) {
			time.Sleep(20 * time.Millisecond)
			r, err := s.Claim(ctx, claimant("other"), time.Minute)
			claimed <- r
			return 1, err
		}, once)
		n, err := sibling.Wait(ctx)
		wentOn.Store(true)
		return n, err
	})
	if err := durable.Start(t.Context(), e, "wf", "r1", "in"); err != nil {
		t.Fatal(err)
	}
	stop := work(t, e)
	other := <-claimed
	stop()
	if other == nil {
		t.Fatal("the other worker did not get the run")
	}
	if entries, err := s.Load(t.Context(), "r1", 0); err != nil || len(entries) != 0 {
		t.Errorf("journal: %+v, %v; want it empty", entries, err)
	}
	if r, err := s.GetRun(t.Context(), "r1"); err != nil || r.Status != store.StatusRunning || r.Worker != "other" {
		t.Errorf("run: %+v, %v; want it untouched", r, err)
	}
	if wentOn.Load() {
		t.Error("the workflow went on after losing the run")
	}
}

// brokenStore can't save the result of the step "unlucky".
type brokenStore struct{ durable.Store }

func (s brokenStore) Append(ctx context.Context, runID string, epoch int64, e store.Entry) error {
	if e.Name == "unlucky" {
		return errors.New("disk full")
	}
	return s.Store.Append(ctx, runID, epoch, e)
}

// A result that can't be saved stops the whole attempt, steps that are still
// running included. The run keeps its lease: it isn't handed back as it would be
// when a worker stops, or a broken store would have it tried without a pause.
func TestAppendFailureStopsTheBatch(t *testing.T) {
	t.Parallel()
	s := brokenStore{openStore(t)}
	e := newEngine(t, s)
	told := make(chan struct{})
	var wentOn atomic.Bool
	durable.Register(e, "wf", func(ctx durable.Context, _ string) (int, error) {
		sibling := durable.Go(ctx, "sibling", func(ctx context.Context) (int, error) {
			<-ctx.Done()
			close(told)
			return 0, ctx.Err()
		}, once)
		durable.Go(ctx, "unlucky", one)
		n, err := sibling.Wait(ctx)
		wentOn.Store(true)
		return n, err
	})
	if err := durable.Start(t.Context(), e, "wf", "r1", "in"); err != nil {
		t.Fatal(err)
	}
	stop := work(t, e)
	select {
	case <-told: // and not because the worker was stopped
	case <-time.After(10 * time.Second):
		t.Error("the other step was not told to stop")
	}
	stop()
	if r, err := s.GetRun(t.Context(), "r1"); err != nil || r.Status != store.StatusRunning {
		t.Errorf("run: %+v, %v; want it running", r, err)
	}
	if wentOn.Load() {
		t.Error("the workflow went on")
	}
}

// pausedStore renews no leases but says it did, which is how it looks to a
// worker whose process was paused and that has not noticed yet.
type pausedStore struct{ durable.Store }

func (pausedStore) Heartbeat(context.Context, string, int64, time.Duration) error { return nil }
