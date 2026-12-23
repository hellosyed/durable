# durable

A small durable execution engine for Go: it journals every step, so a run survives `kill -9` and resumes without redoing finished work.

> **Status: early development.** The journal, replay, parallel steps, the agent driver, waiting for timers, signals and approvals, snapshots, many workers, and the SQLite and Postgres stores work and are tested against real crashes. The rest is [on the way](#what-works-today), and the API can still change.

It is a library, not a server. You write a function as a sequence of steps, and durable saves each step's result to a database before your code sees it. If the process dies, the next one runs the function again, gets the finished steps from the journal, and carries on from the first unfinished one.

## What it guarantees

- **A step whose result was saved never runs again.** That holds for failures too: a step that used up its retries returns the same error on every replay.
- **A step can run more than once.** If the process dies after a step did its work and before the result was saved, the step runs again. Steps are *at least once*, not exactly once, so make their effects safe to repeat. `durable.IdempotencyKey(ctx)` gives each step a key that stays the same, for services that take one.
- **A step never gets another step's result.** If the code no longer matches the journal, the run stops with a `NonDeterminismError` that says where.
- **One worker writes at a time.** Each claim on a run gets a new epoch, and every write checks it. A worker that lost the run can't change it, though the step it was in may still finish its outside effects.

## Example

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/syedshariq-a/durable"
	"github.com/syedshariq-a/durable/store/sqlite"
)

type Order struct{ Item string }

func fulfil(ctx durable.Context, o Order) (string, error) {
	payment, err := durable.Step(ctx, "charge", func(ctx context.Context) (string, error) {
		return "payment-1", nil // call the payment provider here
	})
	if err != nil {
		return "", err
	}
	return durable.Step(ctx, "ship", func(ctx context.Context) (string, error) {
		return fmt.Sprintf("%s shipped, paid with %s", o.Item, payment), nil
	})
}

func main() {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()

	store, err := sqlite.Open(ctx, "orders.db")
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close()

	engine := durable.New(store)
	durable.Register(engine, "fulfil", fulfil)
	go engine.Work(ctx)

	// Starting the same run id again does nothing, so this is safe to repeat.
	if err := durable.Start(ctx, engine, "fulfil", "order-42", Order{Item: "kettle"}); err != nil {
		log.Fatal(err)
	}
	out, err := durable.Result[string](ctx, engine, "order-42")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(out)
}
```

## Many workers

Workers that share a database share the work. `Work` does one run at a time, so call it from as many goroutines and processes as you like. SQLite works for processes on one machine. For several machines, use Postgres:

```go
store, err := postgres.Open(ctx, "postgres://user:password@host/database")
```

- **Crashed workers.** A worker holds a run under a lease and renews it while it is alive. If it dies, another worker takes the run over once the lease ends: 30 seconds unless you set `WithLease`.
- **Paused workers.** A worker that lost its lease is told to stop its steps, and can't write to the run any more. A step that ignores its context keeps going, though, so for a while two workers can be in the same step.
- **New code.** Set `WithCodeVersion` to, say, the git SHA. A run then stays with the version that began it, and workers with other code leave it alone. If the new code makes the same calls, add `WithCompatibleVersions` with the old version, and new workers finish the old runs. Without either, runs that began under a version no worker has any more just wait.

## Parallel steps

`durable.Go` starts a step and returns at once. `Wait` gives its result:

```go
a := durable.Go(ctx, "resize", resize)
b := durable.Go(ctx, "transcode", transcode)
image, err := a.Wait(ctx)
video, err := b.Wait(ctx)
```

If the process dies when one of the two is done, only the other runs again.

## Waiting

A run can wait for minutes or months. While it does, it is only a row in the database: no worker holds it, and any of them can continue it.

```go
err := durable.Sleep(ctx, 24*time.Hour)              // the time to wake up survives a restart
order, err := durable.Await[Order](ctx, "confirmed") // until somebody sends the signal
```

From outside the workflow:

```go
durable.Signal(ctx, engine, "order-42", "confirmed", order) // may also come before the run waits for it
durable.Cancel(ctx, engine, "order-42")
```

A signal is sent once under each name. Cancelling lets the step in progress finish and stops the run at its next one, and `Result` then returns `ErrCancelled`.

## Long runs

A replay reads the whole journal. In a long run, save the state now and then, and begin there:

```go
state, _, err := durable.LatestSnapshot[State](ctx) // first call; the zero State if there is none
for state.Next < len(items) {
	// ... steps for items[state.Next], then:
	state.Next++
	err = durable.Snapshot(ctx, state)
}
```

The state must already point at what comes *after* the snapshot, or the run repeats a call that isn't in the journal and fails with a `NonDeterminismError`.

Outputs over 64 KB go to a table of their own, so the journal stays small.

## Durable agents

The `agentrun` package runs the agent loop of [harness](https://github.com/syedshariq-a/harness). Each model call and each tool call is a step, so a long run survives a crash without paying for its finished model calls again:

```go
durable.Register(engine, "agent", agentrun.Workflow(agentrun.Deps{
	Provider: model, // a harness provider.Provider
	Tools:    tools, // a harness *tool.Registry
}))
durable.Start(ctx, engine, "agent", "run-1", agentrun.Input{
	Config: core.Config{Model: "my-model", MaxTurns: 20},
	Prompt: "Summarize the open issues",
})
result, err := durable.Result[*agentrun.Result](ctx, engine, "run-1")
```

A model call that was in progress during a crash is made again, which costs tokens but is safe. A tool that was in progress also runs again, so **a tool with side effects has to be safe to repeat**. Its context has an idempotency key: `durable.IdempotencyKey(ctx)`.

### Approvals

Set `RequireApproval` to choose the tool calls that need a yes from a person first. The run waits for it without a worker, so the answer can come days later and on another machine:

```go
agentrun.Deps{
	// ...
	RequireApproval: func(c provider.ToolCall) bool { return c.Name == "write_file" },
}
```

If the call is rejected, the tool doesn't run, and the model gets the reason as an error.

## Command line

```bash
durable -db runs.db runs show run-1            # what it has done, and what it waits for
durable -db runs.db approve run-1 call_7       # or: reject run-1 call_7 "not on a Friday"
durable -db runs.db signal run-1 confirmed '{"Item": "kettle"}'
durable -db runs.db cancel run-1
```

`-db` also takes a `postgres://` URL. Install it with `go install ./cmd/durable`.

## Rules for workflow code

A replay runs your function again, so it has to make the same calls in the same order each time. Inside a step you can do anything. Outside of one:

| Don't | Do |
| --- | --- |
| `time.Now()`, `time.Sleep()` | `durable.Now(ctx)`, `durable.Sleep(ctx, d)` |
| `math/rand`, `crypto/rand`, new UUIDs | Make the value in a step |
| Read files, the network or the environment | Read it in a step |
| Range over a map to decide which steps run | Sort the keys first |
| `go` statements, `select` over channels | `durable.Go`, then `Wait` |
| Call a step inside another step's function | Return first, then call the next step |

Results go through `encoding/json`, so a step's result type has to survive that. Changing a workflow's steps while it has unfinished runs makes those runs fail with a `NonDeterminismError`.

## What works today

- [x] `Step` with retries, timeouts and input checks; `Now`; replay; non-determinism detection; SQLite store; crash tests
- [x] Parallel steps, the agent driver and `durable runs show`
- [x] Many workers with leases, code versions, and a Postgres store
- [x] `Sleep`, waiting for signals, approvals and cancellation
- [x] Snapshots, large outputs and idempotency keys for steps
- [ ] More of the command line tool, and benchmarks

## Working on it

You need [Go](https://go.dev/) 1.26 or newer, [golangci-lint](https://golangci-lint.run/) 2 and [pre-commit](https://pre-commit.com/). The Postgres tests need Docker and are skipped without it. Use `make test` and not plain `go test`, which may not find the Docker socket on a Mac and then skips them without a word. `DURABLE_REQUIRE_POSTGRES=1` turns the skip into a failure.

```bash
make setup
make lint test
```

The crash tests build a worker with named crash points, let it exit with status 137 at one of them, start it again, and count which steps ran. A torture test then kills 200 agent runs at random, by `SIGKILL` and at crash points, until each one completes. It checks that each result matches an uninterrupted run and that no journaled call was made again. `make torture` does it 10,000 times.

A property test does the same for random workflows with every kind of call.

[DESIGN.md](docs/DESIGN.md) explains how the engine works and why.

## License

[Apache 2.0](LICENSE)
