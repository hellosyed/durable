package durable

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/syedshariq-a/durable/failpoint"
	"github.com/syedshariq-a/durable/store"
)

const (
	defaultLease = 30 * time.Second
	// pollInterval is how often an idle worker looks for runs, and Result looks
	// for the end of one.
	pollInterval = 50 * time.Millisecond
	// saveTimeout bounds the writes that go on after the worker's context ends.
	saveTimeout = 10 * time.Second
)

// Store is where runs and their journals are kept.
type Store = store.Store

// Clock tells the time.
type Clock interface{ Now() time.Time }

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

// Workflow is a function whose steps are journaled. See the package comment for
// what it may and may not do.
type Workflow[In, Out any] func(ctx Context, in In) (Out, error)

// erased is a Workflow with its input and output as JSON.
type erased func(ctx Context, in []byte) ([]byte, error)

// Engine starts runs and works on them.
type Engine struct {
	store       Store
	workerID    string
	lease       time.Duration
	clock       Clock
	log         *slog.Logger
	codeVersion string

	mu        sync.RWMutex
	workflows map[string]erased
}

// Option configures New.
type Option func(*Engine)

// WithWorkerID names this worker. The default is the host name, the process id
// and a random part.
func WithWorkerID(id string) Option { return func(e *Engine) { e.workerID = id } }

// WithLease sets how long a claim on a run lasts, and so how long the runs of a
// crashed worker wait before they are picked up again. The default is 30s.
//
// The lease is not renewed yet, so set it longer than the longest run when
// several processes share a store.
func WithLease(d time.Duration) Option { return func(e *Engine) { e.lease = d } }

// WithClock sets the clock behind Now and the journal's timestamps. Leases are
// measured by the store's clock.
func WithClock(c Clock) Option { return func(e *Engine) { e.clock = c } }

// WithLogger sets the logger. The default is slog.Default.
func WithLogger(l *slog.Logger) Option { return func(e *Engine) { e.log = l } }

// WithCodeVersion sets the version, for example a git SHA, that is recorded on
// the runs this engine starts.
func WithCodeVersion(v string) Option { return func(e *Engine) { e.codeVersion = v } }

// New returns an engine that keeps its runs in the store.
func New(s Store, opts ...Option) *Engine {
	e := &Engine{
		store:     s,
		workerID:  defaultWorkerID(),
		lease:     defaultLease,
		clock:     systemClock{},
		log:       slog.Default(),
		workflows: map[string]erased{},
	}
	for _, o := range opts {
		o(e)
	}
	return e
}

func defaultWorkerID() string {
	host, err := os.Hostname()
	if err != nil {
		host = "unknown"
	}
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), rand.Text()[:8])
}

// Register adds a workflow under a name. It panics if the name is taken.
func Register[In, Out any](e *Engine, name string, wf Workflow[In, Out]) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, ok := e.workflows[name]; ok {
		panic(fmt.Sprintf("durable: workflow %q is already registered", name))
	}
	e.workflows[name] = func(ctx Context, raw []byte) ([]byte, error) {
		var in In
		if err := json.Unmarshal(raw, &in); err != nil {
			return nil, fmt.Errorf("decode workflow input: %w", err)
		}
		out, err := wf(ctx, in)
		if err != nil {
			return nil, err
		}
		b, err := json.Marshal(out)
		if err != nil {
			return nil, fmt.Errorf("encode workflow output: %w", err)
		}
		return b, nil
	}
}

func (e *Engine) workflow(name string) (erased, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	wf, ok := e.workflows[name]
	return wf, ok
}

// Start saves a new run for a worker to pick up. If the run id exists, Start
// does nothing, whatever the workflow and input are. The workflow must be
// registered, so that a misspelled name fails here.
func Start[In any](ctx context.Context, e *Engine, workflow, runID string, in In) error {
	if _, ok := e.workflow(workflow); !ok {
		return fmt.Errorf("start run %s: %w: %q", runID, ErrUnknownWorkflow, workflow)
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return fmt.Errorf("start run %s: encode input: %w", runID, err)
	}
	return e.store.CreateRun(ctx, store.Run{
		ID: runID, Workflow: workflow, Input: raw, CodeVersion: e.codeVersion,
	})
}

// Result waits for the run to end and returns its output, or a RunError if it
// failed. The run can be on any worker.
func Result[Out any](ctx context.Context, e *Engine, runID string) (Out, error) {
	var out Out
	for {
		r, err := e.store.GetRun(ctx, runID)
		if err != nil {
			return out, err
		}
		if r.Status.Terminal() {
			if r.Status != store.StatusCompleted {
				return out, decodeRunError(runID, r.Error)
			}
			if err := json.Unmarshal(r.Output, &out); err != nil {
				return out, fmt.Errorf("decode output of run %s: %w", runID, err)
			}
			return out, nil
		}
		if err := sleep(ctx, pollInterval); err != nil {
			return out, err
		}
	}
}

// Work claims runs and executes them, one at a time, until ctx ends. Then it
// waits for the step in progress to return, hands the run back for another
// worker to continue, and returns nil.
func (e *Engine) Work(ctx context.Context) error {
	for ctx.Err() == nil {
		r, err := e.store.Claim(ctx, e.workerID, e.lease)
		if err != nil && ctx.Err() == nil {
			e.log.ErrorContext(ctx, "claim failed, will retry", "worker", e.workerID, "err", err)
		}
		if err != nil || r == nil {
			_ = sleep(ctx, pollInterval) // The loop condition checks ctx.
			continue
		}
		failpoint.Hit(failpoint.AfterClaim)
		e.execute(ctx, r)
	}
	return nil
}

// execute runs a claimed run as far as it will go and saves how it ended. When
// it can't save that, it leaves the run alone: the lease runs out, and the next
// claim replays the journal.
func (e *Engine) execute(ctx context.Context, claimed *store.Run) {
	log := e.log.With("run", claimed.ID, "workflow", claimed.Workflow, "epoch", claimed.Epoch)
	wf, ok := e.workflow(claimed.Workflow)
	if !ok {
		log.ErrorContext(ctx, "this worker does not have the workflow; leaving the run until its lease ends")
		return
	}
	entries, err := e.store.Load(ctx, claimed.ID)
	if err != nil {
		log.ErrorContext(ctx, "load failed; leaving the run until its lease ends", "err", err)
		return
	}

	r := newRun(e, claimed, entries, log)
	out, err := r.execute(ctx, wf)

	// The worker's ctx may have ended by now, but the outcome still counts.
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), saveTimeout)
	defer cancel()
	switch {
	case err == nil:
		err = e.store.SetStatus(sctx, r.id, r.epoch, store.StatusCompleted, out, "")
	case errors.Is(err, errShutdown):
		log.InfoContext(sctx, "worker is stopping; handing the run back")
		err = e.store.SetStatus(sctx, r.id, r.epoch, store.StatusPending, nil, "")
	case errors.Is(err, errJournal):
		// The store failed or another worker has the run, so there is nothing
		// this worker can save. Logged below.
	default:
		log.WarnContext(sctx, "run failed", "err", err)
		err = e.store.SetStatus(sctx, r.id, r.epoch, store.StatusFailed, nil, encodeRunError(err))
	}
	if err != nil {
		log.ErrorContext(sctx, "stopped working on the run", "err", err)
	}
}

// sleep waits for d, or returns ctx's error if that ends first.
func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
