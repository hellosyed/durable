package durable

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"runtime/debug"

	"github.com/syedshariq-a/durable/failpoint"
	"github.com/syedshariq-a/durable/store"
)

var (
	// errShutdown means the worker's context ended before the run did.
	errShutdown = errors.New("worker is stopping")
	// errJournal means an entry could not be saved.
	errJournal = errors.New("journal write failed")
)

// Context is what a workflow gets and passes to Step and the other journaled
// calls. It ends when the worker stops. It must stay on the workflow's own
// goroutine.
type Context interface {
	context.Context
	durableRun() *run
}

type workflowContext struct {
	context.Context
	r *run
}

func (c workflowContext) durableRun() *run { return c.r }

// run is one attempt to take a run to its end. Apart from newRun and execute,
// everything in it happens on the workflow's goroutine.
type run struct {
	engine  *Engine
	log     *slog.Logger
	id      string
	epoch   int64
	input   []byte
	journal map[int64]store.Entry

	seq     int64  // the last seq handed out
	inStep  string // describes the step whose function is running, if any
	aborted error  // why the workflow was stopped, if it was
}

func newRun(e *Engine, claimed *store.Run, entries []store.Entry, log *slog.Logger) *run {
	r := &run{
		engine: e, log: log, id: claimed.ID, epoch: claimed.Epoch, input: claimed.Input,
		journal: make(map[int64]store.Entry, len(entries)),
	}
	for _, entry := range entries {
		r.journal[entry.Seq] = entry
	}
	return r
}

// execute calls the workflow on its own goroutine, so that abort can end it.
func (r *run) execute(ctx context.Context, wf erased) (out []byte, err error) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		returned := false
		defer func() {
			p := recover()
			switch {
			case r.aborted != nil:
				out, err = nil, r.aborted
			case p != nil:
				r.log.Error("workflow panicked", "panic", p, "stack", string(debug.Stack()))
				out, err = nil, fmt.Errorf("workflow panicked: %v", p)
			case !returned:
				out, err = nil, errors.New("workflow ended its goroutine without returning")
			}
		}()
		out, err = wf(workflowContext{ctx, r}, r.input)
		returned = true
	}()
	<-done

	if r.aborted != nil {
		return out, err
	}
	if err != nil && ctx.Err() != nil {
		// The workflow may only have failed because its context ended.
		return nil, errShutdown
	}
	if entry, ok := r.firstUnused(); ok {
		return nil, &NonDeterminismError{Seq: entry.Seq, Expected: describe(entry), Got: "no more calls"}
	}
	return out, err
}

// firstUnused returns the first entry the workflow ended without asking for.
func (r *run) firstUnused() (first store.Entry, ok bool) {
	for seq, entry := range r.journal {
		if seq > r.seq && (!ok || seq < first.Seq) {
			first, ok = entry, true
		}
	}
	return first, ok
}

// abort ends the workflow and makes err the outcome of this attempt.
//
// It uses Goexit because the workflow must not carry on. Returning an error
// would let it be ignored, Now has no error to return, and a panic could be
// recovered. Deferred functions still run, and a journaled call in one of them
// comes back here.
func (r *run) abort(err error) {
	if r.aborted == nil {
		r.aborted = err
	}
	runtime.Goexit()
}

// next starts a journaled call: it takes the call's seq, and returns the entry
// if the journal already has one. It does not return if the run can't go on.
func (r *run) next(ctx context.Context, kind store.Kind, name string, inputHash []byte) (int64, *store.Entry) {
	if r.aborted != nil {
		r.abort(r.aborted)
	}
	call := store.Entry{Kind: kind, Name: name, InputHash: inputHash}
	if r.inStep != "" {
		r.abort(fmt.Errorf("%s was called inside %s; steps cannot be nested", describe(call), r.inStep))
	}
	if ctx.Err() != nil {
		r.abort(errShutdown)
	}
	r.seq++
	entry, ok := r.journal[r.seq]
	if !ok {
		return r.seq, nil
	}
	sameInput := inputHash == nil || entry.InputHash == nil || bytes.Equal(inputHash, entry.InputHash)
	if entry.Kind != kind || entry.Name != name || !sameInput {
		r.abort(&NonDeterminismError{Seq: r.seq, Expected: describe(entry), Got: describe(call)})
	}
	return r.seq, &entry
}

// save writes the outcome of a call to the journal. It does not return if that
// fails, since the workflow must not see a result that a replay would not have.
func (r *run) save(ctx context.Context, entry store.Entry) {
	entry.CompletedAt = r.engine.clock.Now()
	failpoint.Hit(failpoint.BeforeAppend)
	// The work is done, so save it even if the worker is stopping.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), saveTimeout)
	defer cancel()
	if err := r.engine.store.Append(ctx, r.id, r.epoch, entry); err != nil {
		r.abort(fmt.Errorf("%w: %w", errJournal, err))
	}
	failpoint.Hit(failpoint.AfterAppend)
}

func describe(e store.Entry) string {
	s := fmt.Sprintf("%s %q", e.Kind, e.Name)
	if len(e.InputHash) > 0 {
		s += fmt.Sprintf(" with input %.4x", e.InputHash)
	}
	return s
}
