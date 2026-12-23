package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/syedshariq-a/durable/store"
)

// errCancel means the run was cancelled while this worker had it. It is not
// ErrCancelled, because a workflow may return that for reasons of its own.
var errCancel = errors.New("the run was cancelled")

// suspension is the outcome of an attempt that has to wait.
type suspension struct{ until store.Wait }

func (s *suspension) Error() string {
	if s.until.Signal != "" {
		return fmt.Sprintf("waiting for signal %q", s.until.Signal)
	}
	return "sleeping until " + s.until.Until.Format(time.RFC3339Nano)
}

// Sleep pauses the run for d. No worker holds the run in the meantime, and any of
// them can continue it. The time to wake up is journaled, so a restart does not
// begin the wait again.
//
// If the wait is not over yet, Sleep first waits for the steps started by Go.
func Sleep(ctx Context, d time.Duration) error {
	r := ctx.durableRun()
	seq, entry := r.next(ctx, store.KindSleep, "sleep", nil)
	if entry == nil {
		// Stores keep microseconds. With more than that, the time that comes back
		// from the store would be before this one.
		wake := r.engine.clock.Now().Add(d).UTC().Truncate(time.Microsecond)
		out, err := json.Marshal(wake)
		if err != nil {
			r.abort(fmt.Errorf("encode the time to wake up: %w", err))
		}
		entry = &store.Entry{Seq: seq, Kind: store.KindSleep, Name: "sleep", Output: out}
		if err := r.save(ctx, *entry); err != nil {
			r.abort(err)
		}
	}
	wake := decode[time.Time](r, entry)
	// The store's clock may be ahead of this one. When it says that the wait is
	// over that counts, or it would give out the run again and again.
	if wake.After(r.wokenAt) && wake.After(r.engine.clock.Now()) {
		r.stop(&suspension{store.Wait{Until: wake}})
	}
	return nil
}

// Await returns what Signal sent to this run under the name. If nothing has
// arrived, the run is suspended until something does. No worker holds it in the
// meantime, and any of them can continue it.
//
// A signal is sent once and stays: waiting for the same name again returns the
// same payload. The error says that the payload does not fit T.
//
// If the signal is not there yet, Await first waits for the steps started by Go.
func Await[T any](ctx Context, signal string) (T, error) {
	r := ctx.durableRun()
	if err := checkSignalName(signal); err != nil {
		r.abort(err)
	}
	seq, entry := r.next(ctx, store.KindAwait, signal, nil)
	if entry == nil {
		payload, ok, err := r.engine.store.GetSignal(ctx, r.id, signal)
		switch {
		case ctx.Err() != nil:
			r.checkFailure() // The lease may have been lost.
			r.abort(errShutdown)
		case err != nil:
			r.abort(fmt.Errorf("%w: %w", errJournal, err))
		case !ok:
			// It may arrive before the run is suspended. The store then gives out
			// the run at once.
			r.stop(&suspension{store.Wait{Signal: signal}})
		}
		entry = &store.Entry{Seq: seq, Kind: store.KindAwait, Name: signal, Output: payload}
		if err := r.save(ctx, *entry); err != nil {
			r.abort(err)
		}
	}
	var v T
	if err := json.Unmarshal(entry.Output, &v); err != nil {
		var zero T
		return zero, fmt.Errorf("decode signal %q: %w", signal, err)
	}
	return v, nil
}

// Signal sends a payload to a run, for Await. It can arrive before the run waits
// for it. Sending the same signal again does nothing, and sending another payload
// under the same name fails with ErrSignalTaken.
func Signal(ctx context.Context, e *Engine, runID, name string, payload any) error {
	if err := checkSignalName(name); err != nil {
		return err
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("signal run %s: encode payload: %w", runID, err)
	}
	return e.store.PutSignal(ctx, runID, name, raw)
}

// Cancel ends a run. Result then returns ErrCancelled. It returns ErrRunEnded if
// the run ended before, and nil if it was cancelled before.
//
// If a worker has the run, the step it is in goes on to its end and is journaled.
// The workflow stops at its next journaled call, where its goroutine ends, so
// only its deferred functions still run.
func Cancel(ctx context.Context, e *Engine, runID string) error {
	return e.store.CancelRun(ctx, runID)
}

// stop is abort for a run that ends its attempt in good order: the steps in
// progress are not told to stop, and may still fail the run for another reason.
func (r *run) stop(err error) {
	r.steps.Wait()
	r.checkFailure()
	r.abort(err)
}

// checkOwned stops the workflow if the run has been cancelled or claimed by
// another worker, so that it does no work that has become pointless.
func (r *run) checkOwned(ctx context.Context) {
	err := r.engine.store.Check(ctx, r.id, r.epoch)
	switch {
	case err == nil:
	case errors.Is(err, store.ErrCancelled):
		r.stop(errCancel)
	case errors.Is(err, store.ErrStaleEpoch):
		r.abort(fmt.Errorf("%w: %w", errLease, err))
	case ctx.Err() != nil:
		r.checkFailure() // The lease may have been lost.
		r.abort(errShutdown)
	default:
		r.abort(fmt.Errorf("%w: %w", errJournal, err))
	}
}

func checkSignalName(name string) error {
	if name == "" {
		return errors.New("a signal needs a name")
	}
	if !validName(name) {
		return fmt.Errorf("signal name %q is not valid text, which not every store can save", name)
	}
	return nil
}

func validName(s string) bool { return utf8.ValidString(s) && !strings.ContainsRune(s, 0) }
