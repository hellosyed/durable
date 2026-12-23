# Design

How durable works, and the choices behind it.

## What it borrows, and what it leaves out

| | [Temporal](https://docs.temporal.io/encyclopedia/event-history/event-history-go) | [Restate](https://docs.restate.dev/concepts/durable_execution) | [DBOS](https://docs.dbos.dev/architecture) | durable |
| --- | --- | --- | --- | --- |
| Runs as | A server and your workers | A server in front of your services | A library with Postgres, or SQLite in Go | A library with SQLite or Postgres |
| Saves | A history of events, from the commands of the workflow | Each operation and its result, in a journal | The outcome of each step | One journal entry per call |
| Changed code | A mismatch is an error that is retried; has patching and versioned workers | Runs stay with the deployment they began on | Runs stay with their version; has patching | Runs stay with their version; a mismatch fails the run |

- **From Temporal:** the workflow is replayed from the top and compared with what it did before, and time comes from the journal.
- **From Restate:** a journal of calls and their results, epochs that shut out an old worker, and a stable idempotency key.
- **From DBOS:** a library with an SQL database instead of a server to operate.

It leaves out what those systems need for large installations: a server that pushes work to workers, child workflows, schedules, changing a workflow while it runs, a web interface, and deleting old runs. If you need those, use one of them.

None of them, and not durable either, can make an outside effect happen exactly once by itself. If a process dies between the effect and the record of it, nobody can tell whether it happened. A step then runs again, so the other side has to recognize the repeat, by the idempotency key.

## The journal

A run is a row in `runs`, and its journal is a list of entries in `journal` with the primary key `(run_id, seq)`. Every journaled call a workflow makes (`Step`, `Go`, `Now`, `Sleep`, `Await`) takes the next seq from a counter, and then does one of two things:

1. **The journal has an entry at that seq.** Check that it was made by the same call, then return what it recorded.
2. **It has none.** Do the work, append the entry, then return.

Recovery is nothing special. A worker claims the run and calls the workflow function from the top. The journal answers the calls up to the point of the crash, and the first call without an entry runs for real.

A crash can land in two places around an append, and each has a failpoint:

| Crash | What the journal has | On restart |
| --- | --- | --- |
| `before-append` | Nothing for the step | The step runs again. This is the at-least-once case, and no engine can remove it for outside effects. |
| `after-append-before-return` | The result | The step doesn't run again. |

## Choices

### A workflow is stopped with `runtime.Goexit`

Some events mean the workflow must not run another line: it doesn't match its journal, another worker took the run, or the worker is stopping. Returning an error isn't enough, because workflow code can ignore it, and `Now` has no error to return. A panic can be recovered. So each workflow runs on its own goroutine, and the engine records the reason and calls `runtime.Goexit`, which can't be caught. The engine goes by the recorded reason and never by what the workflow returned. Deferred functions still run, but a journaled call in one of them stops at once.

### The first run sees what a replay would see

Everything a step returns is decoded from the JSON that goes in the journal, on the first run too. If the first run got the original value, a field that JSON drops would be there before a crash and gone after it, and the workflow could take a different branch.

Errors work the same way. A failed step always returns a `*StepError` with the message and the number of attempts. It does not wrap the original error, because `errors.Is` would then hold before a crash and not after. A workflow that needs to branch on the reason should return it as part of the step's result.

### Stopping a worker is not a failure

If the worker's context ends during a step, the step has no outcome: nothing is journaled, and the run goes back to `pending`, so another worker can take it without waiting for the lease. A step that did finish is still saved. A step's own timeout is different: it counts as a failed attempt.

### Unused entries count as a mismatch

If the workflow returns while the journal still has entries it never asked for, the code has changed. The run fails with a `NonDeterminismError`, the same as for a changed name.

### What happens when the store fails

If an entry can't be saved, the workflow stops, because it must not act on a result that a replay would not have. The run stays `running` until its lease ends, and is then claimed and replayed.

### Parallel steps

`Go` takes the seq on the workflow's goroutine, when it is called, and only then starts the step. So seqs follow the order of the calls, which is the same on every replay, and never the order in which steps finish. Results are appended as they come in. After a crash the journal can have gaps, and only the steps in the gaps run.

`Goexit` ends only the goroutine that calls it, so a step started by `Go` never stops the workflow itself. It records the reason, which cancels the other steps, and the workflow stops at its next journaled call or `Wait`. The first reason wins; otherwise the steps cancelled because of it would hide it.

An attempt isn't over until all its steps are, waited for or not. Otherwise a step could still be at work when the run has been handed to the next worker, or be journaled after the run completed.

There is no way to ask whether a step has finished, or to wait for whichever is first. The answer could differ between a run and its replay.

### Leases and epochs

A lease says who should work on a run, and the epoch says who may write to it. The lease is only a matter of time: a paused process doesn't know that its lease has run out. So nothing depends on it for correctness. Every claim raises the epoch, every write checks it, and a worker that wakes up too late finds that all its writes fail.

A worker renews its lease every third of its length, from the claim until the outcome is ready to be saved, which includes the time it takes a step to return when the worker is stopping. It stops the workflow and cancels its steps at once if:

- a renewal says that another worker has the run, or
- it could not renew the lease before it ran out, say because the database is away. Another worker may have the run by then, and going on would only do work twice.

Leases in Postgres are timed by the clock of the database, so the clocks of the workers don't matter. SQLite uses the clock of the machine, which all its workers share.

### Which runs a worker takes

`Claim` gets the worker's workflows and code versions, and passes over what doesn't fit. If a worker claimed a run and then found that it can't do it, the run would be held up for a whole lease, again and again.

A run that nobody has begun fits any version, and belongs to the version that claims it first. Otherwise a run started just before a deploy would wait for a worker that is gone.

### Waiting

`Sleep` journals the time to wake up. `Await` journals the payload of its signal once it is there. If the wait isn't over, the attempt ends: the run becomes `waiting`, with a time or a signal name in its row, and the goroutine is gone. Later a worker claims it and replays it up to the same call.

- **No wake-up gets lost.** A signal can arrive between the moment `Await` looks for it and the moment the run is suspended. So nothing depends on that order: `Claim` itself looks for waiting runs whose signal is there, or whose time has passed. The sender doesn't have to wake anybody.
- **The store decides when a sleep is over.** It gives out the run, so a worker whose clock is behind must believe it. Otherwise the worker would suspend the run again and get it back at once, in a loop.
- **Steps in progress finish first.** `Sleep` and `Await` wait for the steps started by `Go`, since a suspended run must have none.
- **A signal is a value with a name, and is sent once.** Sending it again does nothing, which makes it safe to retry. Another payload under the same name is an error, so a rejection can't be overruled by a late approval without anybody noticing. For a series of messages, put a number in the name.
- **A payload of the wrong type is an error for the workflow**, not the end of the run, because it comes from outside. A replay gives the same error.

### Snapshots

`Snapshot` is a journaled call like the others, so it has a seq. `LatestSnapshot` finds the last one and sets the counter to its seq, and only the entries after it are read. It takes no seq itself, because the first attempt, which finds none, must count the same as the later ones. That is also why it has to come first.

The journal is read at the workflow's first call and not before, since only then is it clear where to begin.

`Snapshot` waits for the steps started by `Go`. Otherwise a crash could leave a gap before the snapshot that no later attempt fills.

Old entries are kept. They are the record of the run, and a workflow without `LatestSnapshot` still needs them.

### Large outputs

An output over 64 KB is saved under its SHA-256 hash in `blobs`, before the entry that points to it. A crash between the two leaves a blob that nothing uses, and the next attempt most likely needs the same one. A blob is read when the replay gets to its entry.

### Idempotency keys

The key is `<run id>/<seq>`, in the context that a step's function gets. A step keeps its seq across attempts and replays, so it keeps its key. `IdempotencyKey` takes a plain `context.Context`, because code deep inside a step, such as a tool, has nothing else. Outside a step the key is empty.

Two databases can have a run with the same id, and then their keys are the same too. If both call the same service, put something about the database in the run id.

### Cancelling

`Cancel` makes the run `cancelled` in the store at once, whoever has it. The worker finds out at the workflow's next journaled call, which checks the row before it does any work. That is one small read for each new step, next to a write that has to reach the disk. It also stops a worker that has lost the run from starting another step.

The step in progress isn't interrupted, and its result is still journaled, because the journal should show what was done. Then the workflow ends with `Goexit`, as for the other reasons to stop. It doesn't get an `ErrCancelled` that it could ignore, only its deferred functions run. `Result` returns `ErrCancelled`.

### One statement does the epoch check and the write

`Append` is a single `INSERT ... SELECT ... FROM runs WHERE id = ? AND epoch = ?`. No row inserted means the epoch is stale, and a primary key conflict means the seq is taken. `Claim` is a single `UPDATE ... RETURNING`. Neither has a gap for another process to get in.

In SQLite that is all, because it has one writer at a time. In Postgres, a claim could commit after an append has read the epoch and before its row is there, and the new worker would load a journal that then grows. So `Append` reads the run `FOR SHARE`. Appends of one worker can share that lock, but no claim can be made while one holds it, and an append that had to wait for a claim checks the epoch again. The conformance suite has a test for this race, and it fails without the lock.

`Claim` in Postgres uses `FOR UPDATE SKIP LOCKED`, so workers that claim at the same time get different runs and don't wait for each other.

### SQLite settings

- `journal_mode=WAL`, so readers don't block the writer.
- `synchronous=FULL`. In WAL mode the usual `NORMAL` can lose the last commits on power loss. That is no good for a journal, whose entries stand for things that already happened. Every step pays for a sync to disk. On macOS an ordinary sync does not empty the cache of the drive, so a power cut there can still lose the last entries. A crash of the process can't.
- Times are integers, Unix microseconds, so comparing leases never depends on how a driver formats a timestamp.

## The agent driver

`agentrun` feeds journaled outcomes through harness's `core.Next`, a pure function, to rebuild the conversation. Each effect the state machine asks for is one step: `model`, `compact`, or `tool:<name>:<call id>`. Steps journal a hash of the request or call they work on, so if the rebuilt conversation differs from the original, the run fails and the mistake doesn't spread. This also means that changing a tool's description or the version of harness can fail the runs in progress.

- **Tools marked Exclusive don't use `Go`.** harness promises that they never overlap with anything. The Safe calls of a turn run together with `Go`, then the Exclusive ones run one at a time with `Step`. That is harness's own order. The seqs follow it, so they can differ from the order of the calls in the reply. The model still gets the results in call order.
- **A tool stopped by a shutdown has no result.** harness turns every tool failure into a result for the model. Here, if the tool failed and the worker is stopping, nothing is journaled and the next worker makes the call again. A tool's own timeout is still a result.
- **Calls that need approval wait one by one**, after the others of the turn have run. The decision is a signal named `approve:<call id>`. If a model uses an id twice, the second wait gets another name, so that one approval never covers two calls. A decision that can't be read counts as a rejection.
- **A snapshot is taken every 5 turns**, not every turn. Each one holds the whole conversation, so a snapshot per turn would let the journal grow with the square of the run's length, to save the replay of a few entries. It holds the state before the results of the tools and those results, from which `core.Next` gives the next effect again. So effects need no format of their own.
- **Model calls have one layer of retries**, harness's. It knows which errors may go away and counts the tokens of failed attempts.
- **A run that reaches a limit completes**, with the limit in `Result.Reason`. A failed run has no output, only the text of its error, so its transcript would be left in the journal alone. That is what happens when a model call runs out of retries, so set `Deps.Retry` high enough to outlast an outage.
- **Replayed events are marked.** An observer gets the events of journaled steps with `Replayed` set, and a reply as whole texts.

The rules for running a single tool are copied from harness, which doesn't export them. `TestAgentMatchesInMemory` runs the same scripts through both drivers and compares results and requests.

The dependency on harness is pinned to a commit. To work on both at once, use a `go.work` file.

## Testing

### One suite for every store

`store/conformance` has the tests for what the engine expects of a store. SQLite and Postgres both pass it, and a store written elsewhere can run it too. The Postgres tests start a container and are skipped without Docker, except in CI, where a missing database is a failure.

### Failpoints exit for real

The crash tests start a real process, built with the `failpoints` tag, that calls `os.Exit(137)` at a named point. Nothing gets to clean up: no deferred functions, no closing of the database. The tests build that process themselves, so a plain `go test ./...` runs them. Without the tag a failpoint is an empty function.

### The torture test

Each iteration takes one agent run and kills its process again and again until the run completes, half the time with `SIGKILL` after a random delay and half the time at a random failpoint. Then it checks that:

- the result is byte for byte that of harness's own driver, without crashes;
- after each restart, no call that had a result in the journal was made again;
- the journal's seqs have no gaps at the end.

The seed fixes when to kill, but where a timer lands also depends on the machine, so a failure may take a few tries to come back.

This shows what a dead process leaves behind. It doesn't test power loss, which relies on SQLite and the disk.

### Random workflows

A property test makes up workflows out of steps, failing steps, batches, sleeps and signals. It cuts the worker off from the store after a random number of writes, with the last one arriving or not, and starts another. The output must be what the program gives without the engine, no journaled step may run again, and the seqs must have no gaps.

## Limits for now

- **An idle worker looks at every waiting run.** With 5,000 of them in SQLite, that took about 2 ms for each poll.

- **Workers poll** for runs every 50 ms when they have nothing to do. In SQLite each poll takes the write lock for a moment.
- **A step that ignores its context can't be stopped.** Go has no way to end a goroutine from outside.
- **Attempts are counted in memory.** A crash during a step's retries starts the count again.
- **Nothing is ever deleted**: no old runs, no unused blobs.
- **A new version of the database layout needs a new database.** There are no migrations before 1.0.
- **A hung step holds its run** for as long as its worker lives, since the lease is renewed. Give steps a timeout.
- **Go 1.26 is the minimum**, because the SQLite driver needs it.
