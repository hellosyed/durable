package durable

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/syedshariq-a/durable/failpoint"
	"github.com/syedshariq-a/durable/store"
)

// RetryPolicy says how often to try a step and how long to wait in between. The
// wait doubles after each attempt, up to MaxBackoff.
type RetryPolicy struct {
	MaxAttempts    int // less than 1 means 1
	InitialBackoff time.Duration
	MaxBackoff     time.Duration // zero means no limit
}

// DefaultRetry is the policy of a step that has none of its own.
var DefaultRetry = RetryPolicy{MaxAttempts: 3, InitialBackoff: 100 * time.Millisecond, MaxBackoff: 10 * time.Second}

type stepConfig struct {
	retry   RetryPolicy
	timeout time.Duration
	input   any
	hasIn   bool
}

// StepOption configures a step.
type StepOption func(*stepConfig)

// WithRetry sets the step's retry policy. Attempts are counted in memory, so
// the count starts again if the process dies before the step has an outcome.
func WithRetry(p RetryPolicy) StepOption { return func(c *stepConfig) { c.retry = p } }

// WithTimeout limits each attempt. The step's function has to watch its context
// for this to have any effect.
func WithTimeout(d time.Duration) StepOption { return func(c *stepConfig) { c.timeout = d } }

// WithInput journals a hash of what the step works on. A replay that reaches
// the step with a different input then fails with a NonDeterminismError.
func WithInput(v any) StepOption {
	return func(c *stepConfig) { c.input, c.hasIn = v, true }
}

// Step runs fn and journals its result, or returns the journaled result if the
// step has already finished. Results go through encoding/json, on the first run
// as well as on replay, so T's unexported fields are always lost.
//
// If every attempt fails, Step returns a *StepError, which is journaled too.
func Step[T any](ctx Context, name string, fn func(context.Context) (T, error), opts ...StepOption) (T, error) {
	r := ctx.durableRun()
	entry, cfg, replayed := r.nextStep(ctx, name, opts)
	if !replayed {
		r.inStep = describe(*entry)
		err := r.runStep(ctx, entry, cfg, encoded(fn))
		r.inStep = ""
		if err != nil {
			r.abort(err)
		}
	}
	return outcome[T](r, entry)
}

// Future is the result of a step started by Go.
type Future[T any] struct{ p *pendingStep }

type pendingStep struct {
	done  chan struct{} // closed when the step is over
	entry *store.Entry  // complete once done is closed, unless the run failed
}

// Go starts a step that runs at the same time as the rest of the workflow. It is
// otherwise like Step. The step takes its place in the journal when Go is
// called, so the order of the calls counts and not the order they finish in.
//
// After a crash, the steps that finished are not run again and the others are.
// A run does not end before all of its steps have, waited for or not.
//
// fn runs on another goroutine. It must not use the workflow's Context, and must
// not share memory with the workflow except through its result.
func Go[T any](ctx Context, name string, fn func(context.Context) (T, error), opts ...StepOption) Future[T] {
	r := ctx.durableRun()
	entry, cfg, replayed := r.nextStep(ctx, name, opts)
	p := &pendingStep{done: make(chan struct{}), entry: entry}
	if replayed {
		close(p.done)
		return Future[T]{p}
	}
	r.steps.Go(func() {
		defer close(p.done)
		// This stands if fn ends the goroutine, which skips the rest.
		err := fmt.Errorf("%s ended its goroutine without returning", describe(*entry))
		defer func() {
			if err != nil {
				r.fail(err)
			}
		}()
		if err = r.runStep(ctx, entry, cfg, encoded(fn)); err == nil {
			failpoint.Hit(failpoint.MidToolBatch)
		}
	})
	return Future[T]{p}
}

// Wait returns the step's result once it has one, as Step would.
func (f Future[T]) Wait(ctx Context) (T, error) {
	r := ctx.durableRun()
	<-f.p.done
	r.checkFailure()
	return outcome[T](r, f.p.entry)
}

// RunID returns the id of the run.
func RunID(ctx Context) string { return ctx.durableRun().id }

// nextStep starts a step's journaled call. It returns the journal's entry if
// there is one, and otherwise an entry for runStep to complete.
func (r *run) nextStep(ctx context.Context, name string, opts []StepOption) (*store.Entry, stepConfig, bool) {
	cfg := stepConfig{retry: DefaultRetry}
	for _, o := range opts {
		o(&cfg)
	}
	if !validName(name) {
		r.abort(fmt.Errorf("step name %q is not valid text, which not every store can save", name))
	}
	inputHash := r.hashInput(name, cfg)
	seq, entry := r.next(ctx, store.KindStep, name, inputHash)
	if entry != nil {
		return entry, cfg, true
	}
	return &store.Entry{Seq: seq, Kind: store.KindStep, Name: name, InputHash: inputHash}, cfg, false
}

func encoded[T any](fn func(context.Context) (T, error)) func(context.Context) ([]byte, error) {
	return func(ctx context.Context) ([]byte, error) {
		v, err := fn(ctx)
		if err != nil {
			return nil, err
		}
		return encode(v)
	}
}

// outcome returns what a finished step's entry holds.
func outcome[T any](r *run, entry *store.Entry) (T, error) {
	if entry.Error != "" {
		var zero T
		return zero, r.stepError(entry)
	}
	return decode[T](r, entry), nil
}

// Now returns the current time in UTC, and the same time on every replay.
func Now(ctx Context) time.Time {
	r := ctx.durableRun()
	seq, entry := r.next(ctx, store.KindNow, "now", nil)
	if entry == nil {
		out, err := json.Marshal(r.engine.clock.Now().UTC())
		if err != nil {
			r.abort(fmt.Errorf("encode the time: %w", err))
		}
		entry = &store.Entry{Seq: seq, Kind: store.KindNow, Name: "now", Output: out}
		if err := r.save(ctx, *entry); err != nil {
			r.abort(err)
		}
	}
	return decode[time.Time](r, entry)
}

// runStep tries the step until it succeeds or has no attempts left, and fills in
// and journals its entry. An error means the step has no outcome and the run has
// to stop. It may be called on any goroutine.
func (r *run) runStep(
	ctx context.Context, entry *store.Entry, cfg stepConfig, fn func(context.Context) ([]byte, error),
) error {
	keyed := r.withKey(ctx, entry.Seq)
	backoff := cfg.retry.InitialBackoff
	for attempt := 1; ; attempt++ {
		out, err := try(keyed, cfg.timeout, fn)
		if err == nil {
			entry.Output = out
			break
		}
		if ctx.Err() != nil {
			// The worker is stopping, which may be why the attempt failed. The
			// step has no outcome yet; the next worker runs it again.
			return errShutdown
		}
		r.log.WarnContext(ctx, "step attempt failed", "step", entry.Name, "seq", entry.Seq, "attempt", attempt, "err", err)
		var encoding *encodingError
		if attempt >= cfg.retry.MaxAttempts || errors.As(err, &encoding) {
			entry.Error = mustJSON(StepError{Name: entry.Name, Seq: entry.Seq, Attempts: attempt, Message: err.Error()})
			break
		}
		if err := sleep(ctx, backoff); err != nil {
			return errShutdown
		}
		backoff *= 2
		if limit := cfg.retry.MaxBackoff; limit > 0 {
			backoff = min(backoff, limit)
		}
	}
	return r.save(ctx, *entry)
}

// try calls fn once. A panic counts as a failed attempt: if it reached the
// workflow, the workflow could recover it and go on with no entry for the step.
func try(
	ctx context.Context, timeout time.Duration, fn func(context.Context) ([]byte, error),
) (out []byte, err error) {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	defer func() {
		if p := recover(); p != nil {
			out, err = nil, fmt.Errorf("panic: %v", p)
		}
	}()
	return fn(ctx)
}

func (r *run) stepError(entry *store.Entry) error {
	e := &StepError{}
	if err := json.Unmarshal([]byte(entry.Error), e); err != nil {
		r.abort(fmt.Errorf("decode journaled error of %s at seq %d: %w", describe(*entry), entry.Seq, err))
	}
	return e
}

func (r *run) hashInput(name string, cfg stepConfig) []byte {
	if !cfg.hasIn {
		return nil
	}
	b, err := json.Marshal(cfg.input)
	if err != nil {
		r.abort(fmt.Errorf("encode input of step %q: %w", name, err))
	}
	return hash(b)
}

func hash(b []byte) []byte {
	sum := sha256.Sum256(b)
	return sum[:]
}

// encodingError means the step's function worked but its result can't be
// journaled. Another attempt would repeat the effects and fail the same way.
type encodingError struct{ err error }

func (e *encodingError) Error() string { return e.err.Error() }

// encode turns a step's result into JSON and checks that it can be read back,
// so a result that would break a replay fails the step instead.
func encode[T any](v T) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, &encodingError{fmt.Errorf("encode result: %w", err)}
	}
	var back T
	if err := json.Unmarshal(b, &back); err != nil {
		return nil, &encodingError{fmt.Errorf("result does not survive JSON: %w", err)}
	}
	return b, nil
}

// decode reads a journaled result. It is used on the first run as well as on
// replay, so that both see the same value.
func decode[T any](r *run, entry *store.Entry) T {
	var v T
	if err := json.Unmarshal(entry.Output, &v); err != nil {
		r.abort(fmt.Errorf("decode journaled result of %s at seq %d into %T: %w", describe(*entry), entry.Seq, v, err))
	}
	return v
}
