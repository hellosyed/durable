package torture_test

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syedshariq-a/harness/agent"

	"github.com/syedshariq-a/durable/agentrun"
	"github.com/syedshariq-a/durable/failpoint"
	"github.com/syedshariq-a/durable/internal/crashtest"
	"github.com/syedshariq-a/durable/internal/torture"
	"github.com/syedshariq-a/durable/store"
	"github.com/syedshariq-a/durable/store/sqlite"
)

var (
	iterations = flag.Int("iterations", 200, "runs for TestTortureCI to put through crashes")
	seed       = flag.Uint64("seed", 1, "seed for TestTortureCI, or 0 for a random one")
)

var worker = crashtest.NewWorker("./agentworker")

func TestMain(m *testing.M) {
	code := m.Run()
	worker.Cleanup()
	os.Exit(code)
}

// uninterrupted returns the result of harness's own driver, as JSON.
func uninterrupted(t *testing.T) string {
	t.Helper()
	record := func(string) error { return nil }
	tools, err := torture.Tools(record, false)
	if err != nil {
		t.Fatal(err)
	}
	res, err := agent.Run(t.Context(), torture.Config, torture.Model{Record: record}, tools, torture.Prompt)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(agentrun.Result(*res))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// victim is one run and what its processes leave behind.
type victim struct{ db, calls string }

func newVictim(dir string) victim {
	return victim{db: filepath.Join(dir, "durable.db"), calls: filepath.Join(dir, "calls")}
}

func (v victim) run(ctx context.Context, fp string, killAfter time.Duration, args ...string) (crashtest.Exit, error) {
	return worker.Run(ctx, fp, killAfter, append([]string{"-db", v.db, "-calls", v.calls}, args...)...)
}

// recorded returns the calls that were really made, in order.
func (v victim) recorded() ([]string, error) {
	b, err := os.ReadFile(v.calls)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil // The process died before its first call.
	}
	return strings.Fields(string(b)), err
}

// journal returns the calls that have a journaled result.
func (v victim) journal(ctx context.Context) (calls []string, entries []store.Entry, err error) {
	s, err := sqlite.Open(ctx, v.db)
	if err != nil {
		return nil, nil, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	entries, err = s.Load(ctx, "r1", 0)
	turn := 0
	for _, e := range entries {
		switch {
		case e.Kind == store.KindSnapshot:
			calls = append(calls, "snapshot")
		case e.Name == "model":
			calls = append(calls, torture.ModelCall(turn))
			turn++
		default:
			calls = append(calls, e.Name)
		}
	}
	return calls, entries, err
}

func TestMidBatchCrash(t *testing.T) {
	t.Parallel()
	v := newVictim(t.TempDir())
	exit, err := v.run(t.Context(), failpoint.MidToolBatch+":4", 0, "-hold", "-lease=1s") // Two calls in the first turn, two in the second.
	if err != nil {
		t.Fatal(err)
	}
	if exit.Code != failpoint.ExitCode {
		t.Fatalf("exit code %d, want %d\n%s", exit.Code, failpoint.ExitCode, exit.Stderr)
	}
	before, err := v.recorded()
	if err != nil {
		t.Fatal(err)
	}

	exit, err = v.run(t.Context(), "", 0, "-lease=1s")
	if err != nil || exit.Code != 0 {
		t.Fatalf("exit code %d, %v\n%s", exit.Code, err, exit.Stderr)
	}
	after, err := v.recorded()
	if err != nil {
		t.Fatal(err)
	}
	again := slices.Clone(after[len(before):])[:3]
	slices.Sort(again)
	if want := []string{"tool:look:b3", "tool:look:b4", "tool:look:b5"}; !slices.Equal(again, want) {
		t.Errorf("first calls after the crash: %v, want %v", again, want)
	}
	for id, want := range map[string]int{"b1": 1, "b2": 1, "b3": 2, "b4": 2, "b5": 2} {
		n := 0
		for _, c := range after {
			if c == torture.ToolCall("look", id) {
				n++
			}
		}
		if n != want {
			t.Errorf("%s ran %d times, want %d", id, n, want)
		}
	}
	if got, want := strings.TrimSpace(exit.Stdout), uninterrupted(t); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

// TestTortureCI puts many runs through random crashes, half of them by SIGKILL
// at a random time and half at a random failpoint. The seed fixes the choices,
// but where a timer lands also depends on the machine.
func TestTortureCI(t *testing.T) {
	t.Parallel()
	seed := *seed
	if seed == 0 {
		seed = rand.Uint64()
	}
	want := uninterrupted(t)
	dir := t.TempDir()
	start := time.Now()

	var (
		next                  atomic.Int64
		total                 crashes
		mu                    sync.Mutex
		wg                    sync.WaitGroup
		iterations, processes = int64(*iterations), runtime.GOMAXPROCS(0)
	)
	for range processes {
		wg.Go(func() {
			for i := next.Add(1) - 1; i < iterations && !t.Failed(); i = next.Add(1) - 1 {
				c, err := torment(t.Context(), filepath.Join(dir, strconv.FormatInt(i, 10)), seed, uint64(i), want)
				if err != nil {
					t.Errorf("seed %d, iteration %d: %v", seed, i, err)
				}
				mu.Lock()
				total.timer += c.timer
				total.failpoint += c.failpoint
				total.rerun += c.rerun
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	summary := fmt.Sprintf("seed %d: %d runs, %d SIGKILLs and %d failpoint crashes, %d calls made again, %v",
		seed, iterations, total.timer, total.failpoint, total.rerun, time.Since(start).Round(time.Second))
	t.Log(summary)
	// Without this the test could pass because nothing ever crashed.
	if n := int(iterations); !t.Failed() && (total.timer < n/2 || total.failpoint < n/2) {
		t.Errorf("too few crashes to show anything: %s", summary)
	}
}

type crashes struct{ timer, failpoint, rerun int }

// torment crashes one run until it gets to its end.
func torment(ctx context.Context, dir string, seed, i uint64, want string) (c crashes, err error) {
	if err := os.Mkdir(dir, 0o700); err != nil {
		return c, err
	}
	v := newVictim(dir)
	random := rand.New(rand.NewPCG(seed, i))
	points := []string{failpoint.AfterClaim, failpoint.BeforeAppend, failpoint.AfterAppend, failpoint.MidToolBatch}
	for {
		_, statErr := os.Stat(v.db)
		var saved []string
		if statErr == nil {
			if saved, _, err = v.journal(ctx); err != nil {
				return c, err
			}
		}
		before, err := v.recorded()
		if err != nil {
			return c, err
		}

		var (
			fp   string
			kill time.Duration
		)
		switch {
		case c.timer+c.failpoint >= 20:
			// Enough. Crashes at the start could go on forever.
		case random.IntN(2) == 0:
			fp = fmt.Sprintf("%s:%d", points[random.IntN(len(points))], 1+random.IntN(6))
		default:
			kill = time.Duration(1+random.IntN(80)) * time.Millisecond
		}
		exit, err := v.run(ctx, fp, kill)
		if err != nil {
			return c, err
		}
		after, err := v.recorded()
		if err != nil {
			return c, err
		}
		for _, call := range after[len(before):] {
			if slices.Contains(saved, call) {
				return c, fmt.Errorf("%s ran again although its result was in the journal", call)
			}
		}

		if exit.Killed {
			if kill > 0 {
				c.timer++
			} else {
				c.failpoint++
			}
			continue
		}
		if exit.Code != 0 {
			return c, fmt.Errorf("exit code %d\n%s", exit.Code, exit.Stderr)
		}
		c.rerun = len(after) - len(slices.Compact(slices.Sorted(slices.Values(after))))
		if err := v.checkEnd(ctx, exit.Stdout, want, after); err != nil {
			return c, err
		}
		return c, os.RemoveAll(dir)
	}
}

func (v victim) checkEnd(ctx context.Context, got, want string, recorded []string) error {
	if got = strings.TrimSpace(got); got != want {
		return fmt.Errorf("the result differs from an uninterrupted run\ngot  %s\nwant %s", got, want)
	}
	calls, entries, err := v.journal(ctx)
	if err != nil {
		return err
	}
	if !slices.Contains(calls, "snapshot") {
		return errors.New("the run has no snapshot")
	}
	for i, e := range entries {
		if e.Seq != int64(i+1) {
			return fmt.Errorf("entry %d of the journal has seq %d", i+1, e.Seq)
		}
		// Unknown tools have a result, but there is nothing to call.
		if e.Kind == store.KindStep && !strings.HasPrefix(e.Name, "tool:missing:") && !slices.Contains(recorded, calls[i]) {
			return fmt.Errorf("%s has a result but never ran", calls[i])
		}
	}
	return nil
}
