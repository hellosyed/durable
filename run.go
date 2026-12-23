package durable

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"runtime/debug"
	"sync"
	"time"

	"github.com/syedshariq-a/durable/failpoint"
	"github.com/syedshariq-a/durable/store"
)

var (
	// errShutdown means the worker's context ended before the run did.
	errShutdown = errors.New("worker is stopping")
	// errJournal means the journal could not be read or added to.
	errJournal = errors.New("journal not available")
	// errLease means the worker no longer holds the run, or can't be sure to.
	errLease = errors.New("lease lost")
)

// Context is what a workflow gets and passes to Step and the other journaled
// calls. It ends when the worker stops. It must stay on the workflow's own
// goroutine: a function passed to Step or Go must use the context it is given.
type Context interface {
	context.Context
	durableRun() *run
}

type workflowContext struct {
	context.Context
	r *run
}

func (c workflowContext) durableRun() *run { return c.r }

// run is one attempt to take a run to its end.
type run struct {
	engine  *Engine
	log     *slog.Logger
	id      string
	epoch   int64
	input   []byte
	wokenAt time.Time // the store says that this time has passed

	// These belong to the workflow's goroutine.
	journal map[int64]store.Entry
	loaded  bool   // whether journal has been read
	seq     int64  // the last seq handed out
	inStep  string // describes the Step whose function is running, if any

	steps sync.WaitGroup // steps started by Go

	cancel context.CancelFunc // ends the context of the workflow and its steps

	mu     sync.Mutex
	failed error // why this attempt has to stop, if it has to
}

// newRun returns the run and the context for its workflow.
func newRun(ctx context.Context, e *Engine, claimed *store.Run, log *slog.Logger) (*run, context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	return &run{
		engine: e, log: log, id: claimed.ID, epoch: claimed.Epoch, input: claimed.Input, wokenAt: claimed.WakeAt,
		cancel: cancel,
	}, ctx
}

// keepLease renews the lease until ctx ends. When it finds that another worker
// has the run, it stops the workflow and its steps. It does the same when it
// could not renew the lease before it ran out, since any worker can have the run
// by then.
func (r *run) keepLease(ctx context.Context, claimed time.Time) {
	lease := r.engine.lease
	tick := time.NewTicker(max(lease/3, time.Millisecond))
	defer tick.Stop()
	for renewed := claimed; ; {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		start := time.Now()
		hctx, cancel := context.WithDeadline(ctx, renewed.Add(lease))
		err := r.engine.store.Heartbeat(hctx, r.id, r.epoch, lease)
		cancel()
		switch {
		case ctx.Err() != nil:
			return
		case err == nil:
			renewed = start
			continue
		case errors.Is(err, store.ErrCancelled):
			// Nobody else can claim the run now. The workflow notices at its next
			// call, and the step it is in may finish.
			return
		case errors.Is(err, store.ErrStaleEpoch) || time.Since(renewed) >= lease:
			r.fail(fmt.Errorf("%w: %w", errLease, err))
			return
		}
		r.log.WarnContext(ctx, "could not renew the lease, will retry", "err", err)
	}
}

// execute calls the workflow on its own goroutine, so that abort can end it. ctx
// is the one from newRun, and worker the one it came from.
func (r *run) execute(ctx, worker context.Context, wf erased) (out []byte, err error) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		returned := false
		defer func() {
			p := recover()
			switch {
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
	// Steps the workflow started and did not wait for are still part of it. If
	// they were left running, they could overlap with the next attempt.
	r.steps.Wait()

	if failed := r.failure(); failed != nil {
		return nil, failed
	}
	if err != nil && worker.Err() != nil {
		// The workflow may only have failed because its context ended.
		return nil, errShutdown
	}
	if !r.loaded { // The workflow made no calls, but an earlier attempt may have.
		if err := r.load(ctx, 0); err != nil {
			if worker.Err() != nil {
				return nil, errShutdown
			}
			return nil, fmt.Errorf("%w: %w", errJournal, err)
		}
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

// fail makes err the outcome of this attempt, unless it already has one, and
// tells the running steps to stop. Any goroutine may call it.
func (r *run) fail(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failed == nil {
		r.failed = err
		r.cancel()
	}
}

func (r *run) failure() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.failed
}

// abort ends the workflow and makes err the outcome of this attempt. Only the
// workflow's goroutine may call it, because that is the one it ends.
//
// It uses Goexit because the workflow must not carry on. Returning an error
// would let it be ignored, Now has no error to return, and a panic could be
// recovered. Deferred functions still run, and a journaled call in one of them
// comes back here.
func (r *run) abort(err error) {
	r.fail(err)
	runtime.Goexit()
}

// next starts a journaled call: it takes the call's seq, and returns the entry
// if the journal already has one. It does not return if the run can't go on.
func (r *run) next(ctx context.Context, kind store.Kind, name string, inputHash []byte) (int64, *store.Entry) {
	r.checkFailure()
	call := store.Entry{Kind: kind, Name: name, InputHash: inputHash}
	if r.inStep != "" {
		r.abort(fmt.Errorf("%s was called inside %s; steps cannot be nested", describe(call), r.inStep))
	}
	if ctx.Err() != nil {
		r.abort(errShutdown)
	}
	if !r.loaded {
		r.mustLoad(ctx, 0)
	}
	r.seq++
	entry, ok := r.journal[r.seq]
	if !ok {
		r.checkOwned(ctx)
		return r.seq, nil
	}
	sameInput := inputHash == nil || entry.InputHash == nil || bytes.Equal(inputHash, entry.InputHash)
	if entry.Kind != kind || entry.Name != name || !sameInput {
		r.abort(&NonDeterminismError{Seq: r.seq, Expected: describe(entry), Got: describe(call)})
	}
	r.fetch(ctx, &entry)
	return r.seq, &entry
}

// checkFailure ends the workflow if a step started by Go has failed the run.
func (r *run) checkFailure() {
	if err := r.failure(); err != nil {
		r.abort(err)
	}
}

// save writes the outcome of a call to the journal. If that fails the run has to
// stop, since the workflow must not see a result that a replay would not have.
func (r *run) save(ctx context.Context, entry store.Entry) error {
	entry.CompletedAt = r.engine.clock.Now()
	failpoint.Hit(failpoint.BeforeAppend)
	// The work is done, so save it even if the worker is stopping.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), saveTimeout)
	defer cancel()
	if len(entry.Output) > maxInline {
		sum, err := r.engine.store.PutBlob(ctx, entry.Output)
		if err != nil {
			return fmt.Errorf("%w: %w", errJournal, err)
		}
		entry.Output, entry.BlobHash = nil, sum
	}
	if err := r.engine.store.Append(ctx, r.id, r.epoch, entry); err != nil {
		return fmt.Errorf("%w: %w", errJournal, err)
	}
	failpoint.Hit(failpoint.AfterAppend)
	return nil
}

func describe(e store.Entry) string {
	s := fmt.Sprintf("%s %q", e.Kind, e.Name)
	if len(e.InputHash) > 0 {
		s += fmt.Sprintf(" with input %.4x", e.InputHash)
	}
	return s
}
