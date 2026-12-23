package durable_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syedshariq-a/durable"
	"github.com/syedshariq-a/durable/internal/pgtest"
	"github.com/syedshariq-a/durable/store"
	"github.com/syedshariq-a/durable/store/postgres"
	"github.com/syedshariq-a/durable/store/sqlite"
)

// onEachStore runs the test on every kind of store. open connects to the same
// database each time, as workers in different processes would.
func onEachStore(t *testing.T, test func(t *testing.T, open func() durable.Store)) {
	t.Helper()
	t.Run("sqlite", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "durable.db")
		test(t, func() durable.Store {
			s, err := sqlite.Open(t.Context(), path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			return s
		})
	})
	t.Run("postgres", func(t *testing.T) {
		t.Parallel()
		url := pgtest.New(t)
		test(t, func() durable.Store {
			s, err := postgres.Open(t.Context(), url)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			return s
		})
	})
}

// zombieStore is a pausedStore that also keeps the errors of its appends.
type zombieStore struct {
	pausedStore

	appends chan error
}

func (s zombieStore) Append(ctx context.Context, runID string, epoch int64, e store.Entry) error {
	err := s.pausedStore.Append(ctx, runID, epoch, e)
	s.appends <- err
	return err
}

// Worker A is paused in the middle of a step for longer than its lease. B takes
// the run over and finishes it. When A wakes up, it can't write anything.
func TestZombieWorker(t *testing.T) {
	t.Parallel()
	onEachStore(t, func(t *testing.T, open func() durable.Store) {
		t.Helper()
		paused, wake := make(chan struct{}), make(chan struct{})
		wf := func(worker string) durable.Workflow[string, string] {
			return func(ctx durable.Context, _ string) (string, error) {
				first, err := durable.Step(ctx, "first", func(context.Context) (string, error) { return worker, nil })
				if err != nil {
					return "", err
				}
				second, err := durable.Step(ctx, "second", func(context.Context) (string, error) {
					if worker == "a" {
						close(paused)
						<-wake
					}
					return worker, nil
				})
				return first + second, err
			}
		}
		aStore := zombieStore{pausedStore{open()}, make(chan error, 10)}
		a := newEngine(t, aStore, durable.WithWorkerID("a"), durable.WithLease(100*time.Millisecond))
		durable.Register(a, "wf", wf("a"))
		if err := durable.Start(t.Context(), a, "wf", "r1", "in"); err != nil {
			t.Fatal(err)
		}
		stopA := work(t, a)
		<-paused
		if err := <-aStore.appends; err != nil {
			t.Fatalf("a's first append: %v", err)
		}

		bStore := open()
		b := newEngine(t, bStore, durable.WithWorkerID("b"))
		durable.Register(b, "wf", wf("b"))
		work(t, b)
		if out, err := result[string](t, b); err != nil || out != "ab" {
			t.Fatalf("got %q, %v; want a's first step and b's second", out, err)
		}
		before, err := bStore.Load(t.Context(), "r1", 0)
		if err != nil {
			t.Fatal(err)
		}

		close(wake)
		if err := <-aStore.appends; !errors.Is(err, store.ErrStaleEpoch) {
			t.Errorf("a's append after it woke up: %v, want ErrStaleEpoch", err)
		}
		stopA()
		after, err := bStore.Load(t.Context(), "r1", 0)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := fmt.Sprintf("%+v", after), fmt.Sprintf("%+v", before); got != want || len(after) != 2 {
			t.Errorf("the journal changed\nfrom %s\nto   %s", want, got)
		}
		if out, err := result[string](t, b); err != nil || out != "ab" {
			t.Errorf("the result changed to %q, %v", out, err)
		}
	})
}

// countingStore counts how often each run is completed.
type countingStore struct {
	durable.Store

	mu        *sync.Mutex
	completed map[string]int
}

func (s countingStore) SetStatus(
	ctx context.Context, runID string, epoch int64, status store.Status, out []byte, errMsg string,
) error {
	err := s.Store.SetStatus(ctx, runID, epoch, status, out, errMsg)
	if err == nil && status == store.StatusCompleted {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.completed[runID]++
	}
	return err
}

func TestManyWorkersExactlyOnceCompletion(t *testing.T) {
	t.Parallel()
	onEachStore(t, func(t *testing.T, open func() durable.Store) {
		t.Helper()
		const workers, runs = 8, 200
		var (
			mu        sync.Mutex
			completed = map[string]int{}
			steps     = map[string]int{}
			engines   = make([]*durable.Engine, 0, workers)
		)
		for range workers {
			e := newEngine(t, countingStore{open(), &mu, completed})
			durable.Register(e, "wf", func(ctx durable.Context, n int) (int, error) {
				futures := make([]durable.Future[int], 0, 3)
				for i := range 3 {
					futures = append(futures, durable.Go(ctx, "add", func(context.Context) (int, error) {
						mu.Lock()
						defer mu.Unlock()
						steps[fmt.Sprintf("%s/%d", durable.RunID(ctx), i)]++
						return n + i, nil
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
			engines = append(engines, e)
		}
		for i := range runs {
			if err := durable.Start(t.Context(), engines[0], "wf", fmt.Sprintf("r%d", i), i); err != nil {
				t.Fatal(err)
			}
		}
		for _, e := range engines {
			work(t, e)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		for i := range runs {
			out, err := durable.Result[int](ctx, engines[i%workers], fmt.Sprintf("r%d", i))
			if err != nil || out != 3*i+3 {
				t.Fatalf("run %d: got %d, %v; want %d", i, out, err, 3*i+3)
			}
		}
		mu.Lock()
		defer mu.Unlock()
		for i := range runs {
			if n := completed[fmt.Sprintf("r%d", i)]; n != 1 {
				t.Errorf("run %d was completed %d times", i, n)
			}
			for j := range 3 {
				// No worker died, so no step had a reason to run again.
				if n := steps[fmt.Sprintf("r%d/%d", i, j)]; n != 1 {
					t.Errorf("step %d of run %d ran %d times", j, i, n)
				}
			}
		}
	})
}

// A step can take much longer than the lease, as long as its worker is alive.
// That includes a worker that has been told to stop and waits for the step.
func TestLeaseIsRenewed(t *testing.T) {
	t.Parallel()
	const lease = 500 * time.Millisecond
	s := openStore(t)
	var ran atomic.Int32
	started := make(chan struct{})
	wf := func(ctx durable.Context, _ string) (string, error) {
		return durable.Step(ctx, "long", func(context.Context) (string, error) {
			if ran.Add(1) == 1 {
				close(started)
			}
			time.Sleep(5 * lease)
			return "done", nil
		})
	}
	first, second := newEngine(t, s, durable.WithLease(lease)), newEngine(t, s, durable.WithLease(lease))
	durable.Register(first, "wf", wf)
	durable.Register(second, "wf", wf)
	if err := durable.Start(t.Context(), first, "wf", "r1", "in"); err != nil {
		t.Fatal(err)
	}
	stop := work(t, first)
	<-started
	work(t, second)
	time.Sleep(2 * lease)
	stop() // The step does not notice, and its result still counts.
	if out, err := result[string](t, second); err != nil || out != "done" {
		t.Errorf("got %q, %v", out, err)
	}
	if n := ran.Load(); n != 1 {
		t.Errorf("the step ran %d times, want 1", n)
	}
}

// failingHeartbeat is a store that fails to renew leases.
type failingHeartbeat struct {
	durable.Store

	err error
}

func (s failingHeartbeat) Heartbeat(context.Context, string, int64, time.Duration) error {
	return s.err
}

// A worker that has lost its lease, or can't renew it in time, tells the steps
// to stop at once instead of finding out at the next append.
func TestLosingTheLeaseStopsTheRun(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		err           error
		lease, within time.Duration
	}{
		// It hears of this at the first heartbeat, well before the lease is over.
		{"another worker has it", store.ErrStaleEpoch, 3 * time.Second, 2500 * time.Millisecond},
		{"store is down", errors.New("no connection"), 60 * time.Millisecond, 10 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := openStore(t)
			e := newEngine(t, failingHeartbeat{s, tc.err}, durable.WithLease(tc.lease))
			told := make(chan struct{}, 100) // The engine claims the run again and again.
			var wentOn atomic.Bool
			durable.Register(e, "wf", func(ctx durable.Context, _ string) (int, error) {
				_, _ = durable.Step(ctx, "long", func(ctx context.Context) (int, error) {
					<-ctx.Done()
					told <- struct{}{}
					return 0, ctx.Err()
				})
				wentOn.Store(true)
				return 0, nil
			})
			if err := durable.Start(t.Context(), e, "wf", "r1", "in"); err != nil {
				t.Fatal(err)
			}
			stop := work(t, e)
			select {
			case <-told:
			case <-time.After(tc.within):
				t.Error("the step was not told to stop")
			}
			stop()
			if entries, err := s.Load(t.Context(), "r1", 0); err != nil || len(entries) != 0 || wentOn.Load() {
				t.Errorf("journal: %+v, %v; workflow went on: %v", entries, err, wentOn.Load())
			}
		})
	}
}

// Workers leave runs alone that they have no code for, or other code.
func TestWorkersTakeOnlyWhatFits(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	answer := func(v string) durable.Workflow[string, string] {
		return func(durable.Context, string) (string, error) { return v, nil }
	}
	other := newEngine(t, s)
	durable.Register(other, "another", answer("wrong"))
	v2 := newEngine(t, s, durable.WithCodeVersion("v2"))
	durable.Register(v2, "wf", answer("v2"))
	v3 := newEngine(t, s, durable.WithCodeVersion("v3"), durable.WithCompatibleVersions("v1"))
	durable.Register(v3, "wf", answer("v3"))

	// Version v1 has begun the run.
	if err := durable.Start(t.Context(), v2, "wf", "r1", "in"); err != nil {
		t.Fatal(err)
	}
	c := claimant("v1")
	c.Version = "v1"
	r, err := s.Claim(t.Context(), c, time.Minute)
	if err != nil || r == nil {
		t.Fatalf("claim: %+v, %v", r, err)
	}
	if err := s.SetStatus(t.Context(), "r1", r.Epoch, store.StatusPending, nil, ""); err != nil {
		t.Fatal(err)
	}

	work(t, other)
	work(t, v2)
	time.Sleep(200 * time.Millisecond)
	if r, err := s.GetRun(t.Context(), "r1"); err != nil || r.Status != store.StatusPending || r.Epoch != 1 {
		t.Fatalf("run: %+v, %v; want it untouched", r, err)
	}
	work(t, v3)
	if out, err := result[string](t, v3); err != nil || out != "v3" {
		t.Errorf("got %q, %v", out, err)
	}
}
