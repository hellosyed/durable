package agentrun_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syedshariq-a/harness/agent"
	"github.com/syedshariq-a/harness/agent/core"
	"github.com/syedshariq-a/harness/provider"
	"github.com/syedshariq-a/harness/provider/fake"
	"github.com/syedshariq-a/harness/retry"
	"github.com/syedshariq-a/harness/tool"

	"github.com/syedshariq-a/durable"
	"github.com/syedshariq-a/durable/agentrun"
	"github.com/syedshariq-a/durable/store/sqlite"
)

const prompt = "do it"

var fastRetry = retry.Policy{MaxAttempts: 3, Base: time.Microsecond, Cap: time.Microsecond}

func openStore(t *testing.T) *sqlite.Store {
	t.Helper()
	s, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "durable.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// start registers the agent on a new engine and starts r1 and a worker.
func start(t *testing.T, s durable.Store, d agentrun.Deps, cfg core.Config) (e *durable.Engine, stop func()) {
	t.Helper()
	e = durable.New(s, durable.WithLogger(slog.New(slog.DiscardHandler)))
	durable.Register(e, "agent", agentrun.Workflow(d))
	if err := durable.Start(t.Context(), e, "agent", "r1", agentrun.Input{Config: cfg, Prompt: prompt}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); _ = e.Work(ctx) }()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return e, stop
}

func result(t *testing.T, e *durable.Engine) (*agentrun.Result, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	res, err := durable.Result[*agentrun.Result](ctx, e, "r1")
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("the run did not end")
	}
	return res, err
}

func toJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.MarshalIndent(v, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

type none struct{}

func newTools(t *testing.T) *tool.Registry {
	t.Helper()
	safe := tool.WithConcurrency(tool.Safe)
	var log strings.Builder // Only touched by Exclusive tools, so -race checks that they are.
	r, err := tool.NewRegistry(
		tool.New("read", "", func(context.Context, none) (string, error) { return "<contents>", nil }, safe),
		tool.New("write", "", func(context.Context, none) (string, error) {
			log.WriteString("w")
			time.Sleep(time.Millisecond)
			return log.String(), nil
		}),
		tool.New("fail", "", func(context.Context, none) (string, error) { return "", errors.New("disk full") }, safe),
		tool.New("panic", "", func(context.Context, none) (string, error) { panic("boom") }, safe),
		tool.New("slow", "", func(ctx context.Context, _ none) (string, error) {
			<-ctx.Done()
			return "", ctx.Err()
		}, safe, tool.WithTimeout(5*time.Millisecond)),
		tool.New("stuck", "", func(context.Context, none) (string, error) {
			time.Sleep(3 * time.Second)
			return "", nil
		}, safe, tool.WithTimeout(5*time.Millisecond)),
		tool.New("big", "", func(context.Context, none) (string, error) { return strings.Repeat("é", 200), nil }, safe),
		tool.New("binary", "", func(context.Context, none) (string, error) { return "a\xffb", nil }, safe),
	)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func calls(names ...string) fake.Turn {
	turn := fake.Turn{Usage: provider.Usage{Input: 100, Output: 10, CacheRead: 5}}
	for i, name := range names {
		turn.Parts = append(turn.Parts, provider.ToolCall{ID: fmt.Sprintf("%s%d", name, i), Name: name, Input: json.RawMessage(`{}`)})
	}
	return turn
}

func with(turn fake.Turn, change func(*fake.Turn)) fake.Turn {
	change(&turn)
	return turn
}

// The same script gives the same result, and shows the model the same requests,
// whether it runs durably or in harness's own driver.
func TestAgentMatchesInMemory(t *testing.T) {
	t.Parallel()
	const outputCap = 101 // in the middle of a character of big's output
	flaky := with(calls("read"), func(f *fake.Turn) { f.Err, f.ErrAt = provider.ErrRetryable, 2 })
	for _, tc := range []struct {
		name   string
		cfg    core.Config
		script []fake.Turn
		fails  bool
	}{
		{name: "answer only", script: []fake.Turn{fake.Say("hello")}},
		{name: "safe and exclusive tools", script: []fake.Turn{
			calls("write", "read", "write", "read", "write"), calls("read"), fake.Say("done"),
		}},
		{name: "tools that go wrong", script: []fake.Turn{
			calls("fail", "panic", "slow", "missing", "big", "binary"), fake.Say("done"),
		}},
		{name: "input that is not JSON", script: []fake.Turn{
			with(calls("read"), func(f *fake.Turn) {
				f.Parts = []provider.Part{
					provider.ToolCall{ID: "x", Name: "read", Input: json.RawMessage(`{"a`)},
					provider.ToolCall{ID: "y", Name: "read", Input: json.RawMessage(`{ "unknown": "<>" }`)},
				}
			}), fake.Say("done"),
		}},
		{name: "a tool that does not stop", script: []fake.Turn{calls("stuck", "write", "read"), fake.Say("done")}},
		{name: "a reply that is cut off", script: []fake.Turn{
			with(calls("read"), func(f *fake.Turn) { f.Stop = provider.StopMaxTokens }), fake.Say("done"),
		}},
		{name: "model calls that are repeated", script: []fake.Turn{flaky, flaky, calls("read"), flaky, fake.Say("done")}},
		{name: "retries used up", script: []fake.Turn{flaky, flaky, flaky}, fails: true},
		{name: "a model error", script: []fake.Turn{calls("read"), {Err: errors.New("bad request")}}, fails: true},
		{name: "turn limit", cfg: core.Config{MaxTurns: 2}, script: []fake.Turn{calls("read"), calls("read")}},
		{name: "token limit", cfg: core.Config{MaxOutputTokens: 15}, script: []fake.Turn{calls("read"), calls("read")}},
		{name: "tool call limit", cfg: core.Config{MaxToolCalls: 2}, script: []fake.Turn{calls("read"), calls("read", "read")}},
		{name: "compaction", cfg: core.Config{CompactAt: 50, KeepTurns: 1}, script: []fake.Turn{
			calls("big"), calls("read"), flaky, fake.Say("a summary"), calls("read"),
			with(fake.Say("a summary that is cut o"), func(f *fake.Turn) { f.Stop = provider.StopMaxTokens }), fake.Say("done"),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.cfg.Model, tc.cfg.System = "m", "s"

			memory := fake.New(tc.script...)
			ran, wantErr := agent.Run(t.Context(), tc.cfg, memory, newTools(t), prompt,
				agent.WithRetry(fastRetry), agent.WithOutputCap(outputCap))
			if errors.Is(wantErr, agent.ErrMaxTurns) || errors.Is(wantErr, agent.ErrBudget) {
				wantErr = nil // agentrun reports these in Reason.
			}
			if (wantErr != nil) != tc.fails {
				t.Fatalf("agent.Run: %v", wantErr)
			}

			model := fake.New(tc.script...)
			e, _ := start(t, openStore(t), agentrun.Deps{
				Provider: model, Tools: newTools(t), Retry: fastRetry, OutputCap: outputCap,
			}, tc.cfg)
			got, err := result(t, e)
			if (err != nil) != tc.fails {
				t.Fatalf("agentrun: %v, want failure %v", err, tc.fails)
			}
			if !tc.fails {
				if got, want := toJSON(t, got), toJSON(t, agentrun.Result(*ran)); got != want {
					t.Errorf("got  %s\nwant %s", got, want)
				}
			}
			if got, want := toJSON(t, model.Requests()), toJSON(t, memory.Requests()); got != want {
				t.Errorf("requests differ\ngot  %s\nwant %s", got, want)
			}
		})
	}
}

// Stopping the worker makes a running tool fail. That must not become the
// tool's result: the next worker makes the call again. Its observer sees what
// is already in the journal as replayed, and the rest as it happens.
func TestShutdownDuringTool(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	var second atomic.Bool
	started := make(chan struct{}, 1)
	tools, err := tool.NewRegistry(
		tool.New("quick", "", func(context.Context, none) (string, error) { return "ok", nil }),
		tool.New("long", "", func(ctx context.Context, _ none) (string, error) {
			if second.Load() {
				return "finished", nil
			}
			started <- struct{}{}
			<-ctx.Done()
			return "", ctx.Err()
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	first := calls("quick", "long")
	first.Parts = append([]provider.Part{provider.Text{Text: "two things to do"}}, first.Parts...)

	_, stop := start(t, s, agentrun.Deps{Provider: fake.New(first), Tools: tools}, core.Config{})
	<-started
	second.Store(true)
	stop()

	var seen []string
	e, stop := start(t, s, agentrun.Deps{
		Provider: fake.New(fake.Say("bye")), // The first reply comes from the journal.
		Tools:    tools,
		Observer: func(ev agentrun.Event) {
			line := strings.TrimPrefix(reflect.TypeOf(ev.Event).String(), "agent.")
			switch ev := ev.Event.(type) {
			case agent.TextDelta:
				line += " " + ev.Text
			case agent.ToolStart:
				line += " " + ev.Call.Name
			case agent.ToolEnd:
				line += " " + ev.Call.Name + "=" + ev.Result.Content
			}
			if ev.Replayed {
				line = "replayed " + line
			}
			if ev.RunID != "r1" {
				t.Errorf("event for run %q", ev.RunID)
			}
			seen = append(seen, line)
		},
	}, core.Config{})
	res, err := result(t, e)
	stop()
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Messages[2].Parts[1]; got != (provider.ToolResult{CallID: "long1", Content: "finished"}) {
		t.Errorf("result of the interrupted tool: %+v", got)
	}
	want := []string{
		"replayed TextDelta two things to do",
		"replayed ToolStart quick", "replayed ToolEnd quick=ok",
		"ToolStart long", "ToolEnd long=finished",
		"TextDelta bye",
	}
	if !slices.Equal(seen, want) {
		t.Errorf("events:\n%s\nwant:\n%s", strings.Join(seen, "\n"), strings.Join(want, "\n"))
	}
}

// Journaled replies were given to a certain request. If the code would now send
// another one, they don't belong to it.
func TestChangedRequestIsNoticed(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	started := make(chan struct{}, 1)
	tools := func(description string) *tool.Registry {
		r, err := tool.NewRegistry(tool.New("wait", description, func(ctx context.Context, _ none) (string, error) {
			started <- struct{}{}
			<-ctx.Done()
			return "", ctx.Err()
		}))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	_, stop := start(t, s, agentrun.Deps{Provider: fake.New(calls("wait")), Tools: tools("old")}, core.Config{})
	<-started
	stop()
	e, _ := start(t, s, agentrun.Deps{Provider: fake.New(), Tools: tools("new")}, core.Config{})
	_, err := result(t, e)
	if nd, ok := errors.AsType[*durable.NonDeterminismError](err); !ok || nd.Seq != 1 {
		t.Errorf("got %v, want a NonDeterminismError at seq 1", err)
	}
}

// A call that needs approval waits for it while no worker holds the run. The
// other calls of the turn don't wait with it.
func TestApprovalGate(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	var read, wrote atomic.Int32
	count := func(n *atomic.Int32) func(context.Context, none) (string, error) {
		return func(context.Context, none) (string, error) { n.Add(1); return "ok", nil }
	}
	tools, err := tool.NewRegistry(
		tool.New("read", "", count(&read), tool.WithConcurrency(tool.Safe)),
		tool.New("write", "", count(&wrote), tool.WithConcurrency(tool.Safe)),
	)
	if err != nil {
		t.Fatal(err)
	}
	// The model uses the id write0 twice. One approval must not cover both.
	script := []fake.Turn{calls("write", "read", "write"), calls("write"), fake.Say("done")}
	deps := func(turns []fake.Turn) agentrun.Deps {
		return agentrun.Deps{
			Provider: fake.New(turns...), Tools: tools,
			RequireApproval: func(c provider.ToolCall) bool { return c.Name == "write" },
		}
	}
	waitFor := func(signal string) {
		t.Helper()
		for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(time.Millisecond) {
			r, err := s.GetRun(t.Context(), "r1")
			if err != nil {
				t.Fatal(err)
			}
			if r.WaitSignal == signal {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("the run is %s and waits for %q, want %q", r.Status, r.WaitSignal, signal)
			}
		}
	}

	e, stop := start(t, s, deps(script), core.Config{})
	waitFor("approve:write0")
	stop()
	if read.Load() != 1 || wrote.Load() != 0 {
		t.Fatalf("before the approval: %d reads and %d writes, want 1 and 0", read.Load(), wrote.Load())
	}
	if err := agentrun.Approve(t.Context(), e, "r1", "write0"); err != nil {
		t.Fatal(err)
	}

	e, _ = start(t, s, deps(script[1:]), core.Config{}) // Another worker; the first reply is in the journal.
	waitFor("approve:write2")
	if wrote.Load() != 1 {
		t.Errorf("%d writes after one approval, want 1", wrote.Load())
	}
	if err := agentrun.Reject(t.Context(), e, "r1", "write2", "too risky"); err != nil {
		t.Fatal(err)
	}
	waitFor("approve:write0#2")
	if err := durable.Signal(t.Context(), e, "r1", "approve:write0#2", "yes"); err != nil { // Not an approval.
		t.Fatal(err)
	}
	res, err := result(t, e)
	if err != nil {
		t.Fatal(err)
	}
	if read.Load() != 1 || wrote.Load() != 1 {
		t.Errorf("%d reads and %d writes, want 1 each", read.Load(), wrote.Load())
	}
	var got []provider.ToolResult
	for _, m := range res.Messages {
		for _, p := range m.Parts {
			if r, ok := p.(provider.ToolResult); ok {
				got = append(got, r)
			}
		}
	}
	want := []provider.ToolResult{
		{CallID: "write0", Content: "ok"},
		{CallID: "read1", Content: "ok"},
		{CallID: "write2", Content: "not run: the call was not approved: too risky", IsError: true},
		{CallID: "write0", Content: "not run: the call was not approved: the decision could not be read", IsError: true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got  %+v\nwant %+v", got, want)
	}
}

// A long run that is stopped at every turn gives the same result as one that is
// not, whether or not compaction has changed the conversation.
func TestSnapshots(t *testing.T) {
	t.Parallel()
	for name, cfg := range map[string]core.Config{
		"whole": {}, "cleared": {CompactAt: 100, KeepTurns: 1}, "summarized": {CompactAt: 1, KeepTurns: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			script := []fake.Turn{}
			for i := range 12 {
				script = append(script, with(calls("big"), func(f *fake.Turn) {
					call, _ := f.Parts[0].(provider.ToolCall)
					call.ID = fmt.Sprint("call", i)
					f.Parts[0] = call
				}))
				if name == "summarized" && i > 0 {
					script = append(script, fake.Say(fmt.Sprint("summary ", i)))
				}
			}
			script = append(script, fake.Say("done"))
			tools := newTools(t)
			model := fake.New(script...)
			want, err := agent.Run(t.Context(), cfg, model, tools, prompt)
			if err != nil {
				t.Fatal(err)
			}

			s := openStore(t)
			// One provider for all workers, so it notices a call that is made again.
			d := agentrun.Deps{Provider: fake.New(script...), Tools: tools, RequireApproval: func(provider.ToolCall) bool { return true }}
			for i := range 12 {
				e, stop := start(t, s, d, cfg)
				signal := agentrun.ApprovalSignal(fmt.Sprint("call", i))
				for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(time.Millisecond) {
					r, err := s.GetRun(t.Context(), "r1")
					if err != nil || time.Now().After(deadline) || r.Status.Terminal() {
						t.Fatalf("waiting for %s: %+v, %v", signal, r, err)
					}
					if r.WaitSignal == signal {
						break
					}
				}
				stop()
				if err := agentrun.Approve(t.Context(), e, "r1", fmt.Sprint("call", i)); err != nil {
					t.Fatal(err)
				}
			}
			e, _ := start(t, s, d, cfg)
			got, err := result(t, e)
			if err != nil {
				t.Fatal(err)
			}
			if got, want := toJSON(t, got), toJSON(t, agentrun.Result(*want)); got != want {
				t.Errorf("got  %s\nwant %s", got, want)
			}
			if entry, err := s.LatestSnapshot(t.Context(), "r1"); err != nil || entry == nil {
				t.Errorf("no snapshot: %v", err)
			}
		})
	}
}

// Tools get a key for the services they call, and large results a blob.
func TestToolKeyAndLargeResult(t *testing.T) {
	t.Parallel()
	content := strings.Repeat("0123456789abcdef", 1<<16)
	var key atomic.Value
	tools, err := tool.NewRegistry(tool.New("fetch", "", func(ctx context.Context, _ none) (string, error) {
		key.Store(durable.IdempotencyKey(ctx))
		return content, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	s := openStore(t)
	e, _ := start(t, s, agentrun.Deps{
		Provider: fake.New(calls("fetch"), fake.Say("done")), Tools: tools, OutputCap: 2 << 20,
	}, core.Config{})
	res, err := result(t, e)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := res.Messages[2].Parts[0].(provider.ToolResult); !ok || got.Content != content {
		t.Error("the model did not get the whole result")
	}
	if key.Load() != "r1/2" {
		t.Errorf("key %q, want r1/2", key.Load())
	}
	entries, err := s.Load(t.Context(), "r1", 0)
	if err != nil || len(entries) != 3 || entries[1].BlobHash == nil || entries[1].Output != nil {
		t.Errorf("journal: %d entries, %v", len(entries), err)
	}
}

// An approval from before a snapshot must not count for a later call that has the
// same id, also on a worker that begins at the snapshot.
func TestApprovalIsNotReusedAfterSnapshot(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "durable.db")
	s, err := sqlite.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	var wrote atomic.Int32
	tools, err := tool.NewRegistry(
		tool.New("read", "", func(context.Context, none) (string, error) { return "", nil }, tool.WithConcurrency(tool.Safe)),
		tool.New("write", "", func(context.Context, none) (string, error) { wrote.Add(1); return "", nil }),
	)
	if err != nil {
		t.Fatal(err)
	}
	d := agentrun.Deps{
		Provider: fake.New(calls("write"), calls("read"), calls("read"), calls("read"), calls("read"), calls("write"), fake.Say("done")),
		Tools:    tools, RequireApproval: func(c provider.ToolCall) bool { return c.Name == "write" },
	}
	// waiting returns once a run claimed at least n times waits for the signal.
	waiting := func(signal string, n int64) {
		t.Helper()
		for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(time.Millisecond) {
			r, err := s.GetRun(t.Context(), "r1")
			if err != nil || time.Now().After(deadline) || r.Status.Terminal() {
				t.Fatalf("waiting for %s: %+v, %v", signal, r, err)
			}
			if r.WaitSignal == signal && r.Epoch >= n {
				return
			}
		}
	}
	e, stop := start(t, s, d, core.Config{})
	waiting("approve:write0", 1)
	if err := agentrun.Approve(t.Context(), e, "r1", "write0"); err != nil {
		t.Fatal(err)
	}
	waiting("approve:write0#2", 2)
	stop()

	r, err := s.GetRun(t.Context(), "r1")
	if err != nil {
		t.Fatal(err)
	}
	if entry, err := s.LatestSnapshot(t.Context(), "r1"); err != nil || entry == nil {
		t.Fatalf("no snapshot: %v", err)
	}
	// Another worker gets the run without the signal, as after a crash. Only a
	// database can do that to a waiting run, so change it there.
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.ExecContext(t.Context(), "UPDATE runs SET status = 'pending', wait_signal = NULL"); err != nil {
		t.Fatal(err)
	}
	_, stop = start(t, s, d, core.Config{})
	waiting("approve:write0#2", r.Epoch+1)
	stop()
	if n := wrote.Load(); n != 1 {
		t.Errorf("%d writes after one approval", n)
	}
}
