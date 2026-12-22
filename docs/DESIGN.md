# Design

How durable works, and the choices behind it. It covers what is built so far.

## The journal

A run is a row in `runs`, and its journal is a list of entries in `journal` with the primary key `(run_id, seq)`. Every journaled call a workflow makes (`Step`, `Now`) takes the next seq from a counter, and then does one of two things:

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

If an entry can't be saved, the workflow stops, because it must not act on a result that a replay would not have. The run stays `running` until its lease ends, and is then claimed and replayed. The same goes for a run whose workflow this worker doesn't have.

### One statement does the epoch check and the write

`Append` is a single `INSERT ... SELECT ... FROM runs WHERE id = ? AND epoch = ?`. No row inserted means the epoch is stale, and a primary key conflict means the seq is taken. `Claim` is a single `UPDATE ... RETURNING`. Neither has a gap for another process to get in.

### SQLite settings

- `journal_mode=WAL`, so readers don't block the writer.
- `synchronous=FULL`. In WAL mode the usual `NORMAL` can lose the last commits on power loss. That is no good for a journal, whose entries stand for things that already happened. Every step pays for a sync to disk.
- Times are integers, Unix microseconds, so comparing leases never depends on how a driver formats a timestamp.

### Failpoints exit for real

The crash tests start a real process, built with the `failpoints` tag, that calls `os.Exit(137)` at a named point. Nothing gets to clean up: no deferred functions, no closing of the database. The tests build that process themselves, so a plain `go test ./...` runs them. Without the tag a failpoint is an empty function.

This shows what a dead process leaves behind. It doesn't test power loss, which relies on SQLite and the disk.

## Limits for now

- **Leases are not renewed.** A run that takes longer than its lease can be claimed by another worker. The epoch keeps the journal right, but steps may run twice.
- **A worker does one run at a time.**
- **`code_version` is recorded but not checked.** Journal mismatches are still caught.
- **Attempts are counted in memory.** A crash during a step's retries starts the count again.
- **Large outputs are stored in the journal row.** The `blobs` table is there but the engine doesn't use it yet.
- **Go 1.26 is the minimum**, because the SQLite driver needs it.
