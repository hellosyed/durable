// Package durable runs Go functions so that they survive a crash.
//
// A workflow does its work in steps, and the result of each step is written to
// a journal before the workflow sees it. If the process dies, the next worker
// runs the workflow again from the top, answers every call that is already in
// the journal from the journal, and carries on from the first one that is not.
//
// # Steps run at least once
//
// A step whose result is in the journal never runs again. A step that ran but
// crashed before its result was saved does run again, so its effects can happen
// twice. Make them safe to repeat, for example with
// IdempotencyKey.
//
// # Workflow code must be deterministic
//
// Replay only works if the workflow makes the same calls in the same order each
// time. Outside of a step, workflow code must not read the clock, use random
// numbers, read files or the network, range over a map to decide which steps
// run, start goroutines, or use anything else that can differ between two runs.
// Do those things inside a step, use Now for the time, and use Go to run steps at
// the same time. When a replay does not match the journal, the run fails with a
// NonDeterminismError.
//
// A step's function must not make journaled calls itself. Inside Step that fails
// the run. Inside Go it is not detected, and may only show up as a mismatch after
// a crash.
package durable
