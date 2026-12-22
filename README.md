# durable

A small durable execution engine for Go: it journals every step, so a run survives `kill -9` and resumes without redoing finished work.

> **Status: early development.** The journal, replay, parallel steps, the agent driver and the SQLite store work and are tested against real crashes. The rest is [on the way](#what-works-today), and the API can still change.

It is a library, not a server. You write a function as a sequence of steps, and durable saves each step's result to a database before your code sees it. If the process dies, the next one runs the function again, gets the finished steps from the journal, and carries on from the first unfinished one.

## What it guarantees

- **A step whose result was saved never runs again.** That holds for failures too: a step that used up its retries returns the same error on every replay.
- **A step can run more than once.** If the process dies after a step did its work and before the result was saved, the step runs again. Steps are *at least once*, not exactly once, so make their effects safe to repeat.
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

After a crash, a run waits for its worker's lease to end before another worker takes it: 30 seconds unless you set `WithLease`.

## Parallel steps

`durable.Go` starts a step and returns at once. `Wait` gives its result:

```go
a := durable.Go(ctx, "resize", resize)
b := durable.Go(ctx, "transcode", transcode)
image, err := a.Wait(ctx)
video, err := b.Wait(ctx)
```

If the process dies when one of the two is done, only the other runs again.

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

A model call that was in progress during a crash is made again, which costs tokens but is safe. A tool that was in progress also runs again, so **a tool with side effects has to be safe to repeat**.

To see what a run has done:

```bash
go run ./cmd/durable -db runs.db runs show run-1
```

## Rules for workflow code

A replay runs your function again, so it has to make the same calls in the same order each time. Inside a step you can do anything. Outside of one:

| Don't | Do |
| --- | --- |
| `time.Now()` | `durable.Now(ctx)` |
| `math/rand`, `crypto/rand`, new UUIDs | Make the value in a step |
| Read files, the network or the environment | Read it in a step |
| Range over a map to decide which steps run | Sort the keys first |
| `go` statements, `select` over channels | `durable.Go`, then `Wait` |
| Call a step inside another step's function | Return first, then call the next step |

Results go through `encoding/json`, so a step's result type has to survive that. Changing a workflow's steps while it has unfinished runs makes those runs fail with a `NonDeterminismError`.

## What works today

- [x] `Step` with retries, timeouts and input checks; `Now`; replay; non-determinism detection; SQLite store; crash tests
- [x] Parallel steps, the agent driver and `durable runs show`
- [ ] Lease renewal, many workers and a Postgres store. Until then, set the lease longer than your longest run if processes share a database
- [ ] `Sleep`, waiting for signals, approvals and cancellation
- [ ] Snapshots, large outputs and idempotency keys for steps
- [ ] More of the command line tool, and benchmarks

## Working on it

You need [Go](https://go.dev/) 1.26 or newer, [golangci-lint](https://golangci-lint.run/) 2 and [pre-commit](https://pre-commit.com/).

```bash
make setup
make lint test
```

The crash tests build a worker with named crash points, let it exit with status 137 at one of them, start it again, and count which steps ran. A torture test then kills 200 agent runs at random, by `SIGKILL` and at crash points, until each one completes. It checks that each result matches an uninterrupted run and that no journaled call was made again. `make torture` does it 10,000 times.

[DESIGN.md](docs/DESIGN.md) explains how the engine works and why.

## License

[Apache 2.0](LICENSE)
