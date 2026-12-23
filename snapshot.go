package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/syedshariq-a/durable/store"
)

// maxInline is the most bytes an output may have to be kept in the journal
// itself. Larger ones go to the store's blobs.
const maxInline = 64 << 10

// Snapshot journals the workflow's state, so that a later attempt can begin here
// with LatestSnapshot and not replay what came before. v must hold everything
// that the rest of the workflow needs, and is saved as JSON.
//
// It first waits for the steps started by Go. Their results have to be in v, since
// a Future can't be.
func Snapshot[T any](ctx Context, v T) error {
	r := ctx.durableRun()
	r.steps.Wait()
	out, err := encode(v)
	if err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	seq, entry := r.next(ctx, store.KindSnapshot, "snapshot", hash(out))
	if entry == nil {
		err := r.save(ctx, store.Entry{
			Seq: seq, Kind: store.KindSnapshot, Name: "snapshot", InputHash: hash(out), Output: out,
		})
		if err != nil {
			r.abort(err)
		}
	}
	return nil
}

// LatestSnapshot returns the last state that Snapshot saved in this run, and
// whether there is one. If there is, the journal goes on right after it: the
// workflow must make the calls that followed that Snapshot, and no earlier ones.
//
// It must be the first journaled call of the workflow. The error says that the
// snapshot does not fit T.
func LatestSnapshot[T any](ctx Context) (T, bool, error) {
	var v T
	r := ctx.durableRun()
	r.checkFailure()
	if r.loaded {
		r.abort(errors.New("LatestSnapshot must come before the workflow's other calls"))
	}
	entry, err := r.engine.store.LatestSnapshot(ctx, r.id)
	if err != nil {
		r.storeFailed(ctx, err)
	}
	if entry == nil {
		r.mustLoad(ctx, 0)
		return v, false, nil
	}
	r.mustLoad(ctx, entry.Seq)
	r.seq = entry.Seq
	r.fetch(ctx, entry)
	if err := json.Unmarshal(entry.Output, &v); err != nil {
		var zero T
		return zero, false, fmt.Errorf("decode snapshot at seq %d: %w", entry.Seq, err)
	}
	return v, true, nil
}

type stepKey struct{}

// IdempotencyKey returns a key for the step whose function was given ctx, or a
// context made from it. The key is the same for every attempt of the step, before
// and after a crash, and no other step has it. Pass it to services that take one,
// and a repeated step has its effect only once.
//
// It is empty if ctx does not belong to a step.
func IdempotencyKey(ctx context.Context) string {
	key, _ := ctx.Value(stepKey{}).(string)
	return key
}

func (r *run) withKey(ctx context.Context, seq int64) context.Context {
	return context.WithValue(ctx, stepKey{}, fmt.Sprintf("%s/%d", r.id, seq))
}

// load reads the journal after a seq.
func (r *run) load(ctx context.Context, after int64) error {
	entries, err := r.engine.store.Load(ctx, r.id, after)
	if err != nil {
		return err
	}
	r.journal = make(map[int64]store.Entry, len(entries))
	for _, entry := range entries {
		r.journal[entry.Seq] = entry
	}
	r.loaded = true
	return nil
}

func (r *run) mustLoad(ctx context.Context, after int64) {
	if err := r.load(ctx, after); err != nil {
		r.storeFailed(ctx, err)
	}
}

// fetch completes an entry whose output is in a blob.
func (r *run) fetch(ctx context.Context, entry *store.Entry) {
	if entry.BlobHash == nil {
		return
	}
	data, err := r.engine.store.GetBlob(ctx, entry.BlobHash)
	if err != nil {
		r.storeFailed(ctx, err)
	}
	entry.Output = data
}

// storeFailed ends an attempt that could not read what it needs.
func (r *run) storeFailed(ctx context.Context, err error) {
	if ctx.Err() != nil {
		r.checkFailure() // The lease may have been lost.
		r.abort(errShutdown)
	}
	r.abort(fmt.Errorf("%w: %w", errJournal, err))
}
