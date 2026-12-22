package durable

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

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
	cfg := stepConfig{retry: DefaultRetry}
	for _, o := range opts {
		o(&cfg)
	}
	inputHash := r.hashInput(name, cfg)
	seq, entry := r.next(ctx, store.KindStep, name, inputHash)
	if entry == nil {
		entry = &store.Entry{Seq: seq, Kind: store.KindStep, Name: name, InputHash: inputHash}
		r.runStep(ctx, entry, cfg, func(ctx context.Context) ([]byte, error) {
			v, err := fn(ctx)
			if err != nil {
				return nil, err
			}
			return encode(v)
		})
	}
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
		r.save(ctx, *entry)
	}
	return decode[time.Time](r, entry)
}

// runStep tries the step until it succeeds or has no attempts left, and fills in
// and journals its entry.
func (r *run) runStep(
	ctx context.Context, entry *store.Entry, cfg stepConfig, fn func(context.Context) ([]byte, error),
) {
	backoff := cfg.retry.InitialBackoff
	for attempt := 1; ; attempt++ {
		out, err := r.attempt(ctx, entry.Name, cfg.timeout, fn)
		if err == nil {
			entry.Output = out
			break
		}
		if ctx.Err() != nil {
			// The worker is stopping, which may be why the attempt failed. The
			// step has no outcome yet; the next worker runs it again.
			r.abort(errShutdown)
		}
		r.log.WarnContext(ctx, "step attempt failed", "step", entry.Name, "seq", entry.Seq, "attempt", attempt, "err", err)
		var encoding *encodingError
		if attempt >= cfg.retry.MaxAttempts || errors.As(err, &encoding) {
			entry.Error = mustJSON(StepError{Name: entry.Name, Seq: entry.Seq, Attempts: attempt, Message: err.Error()})
			break
		}
		if err := sleep(ctx, backoff); err != nil {
			r.abort(errShutdown)
		}
		backoff *= 2
		if limit := cfg.retry.MaxBackoff; limit > 0 {
			backoff = min(backoff, limit)
		}
	}
	r.save(ctx, *entry)
}

// attempt calls fn once. A panic counts as a failed attempt: if it reached the
// workflow, the workflow could recover it and go on with no entry for the step.
func (r *run) attempt(
	ctx context.Context, name string, timeout time.Duration, fn func(context.Context) ([]byte, error),
) (out []byte, err error) {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	r.inStep = describe(store.Entry{Kind: store.KindStep, Name: name})
	defer func() {
		r.inStep = ""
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
