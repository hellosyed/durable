package durable

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/syedshariq-a/durable/internal/pgtest"
	"github.com/syedshariq-a/durable/store"
	"github.com/syedshariq-a/durable/store/postgres"
	"github.com/syedshariq-a/durable/store/sqlite"
)

func benchStores(b *testing.B, bench func(*testing.B, store.Store)) {
	b.Helper()
	b.Run("sqlite", func(b *testing.B) {
		s, err := sqlite.Open(b.Context(), filepath.Join(b.TempDir(), "durable.db"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		bench(b, s)
	})
	b.Run("postgres", func(b *testing.B) {
		s, err := postgres.Open(b.Context(), pgtest.New(b))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		bench(b, s)
	})
}

// attempt starts a run and gives the workflow one attempt, without what Work does
// around it.
func attempt(b *testing.B, s store.Store, wf func(Context) error) *store.Run {
	b.Helper()
	e := New(s, WithLease(time.Hour), WithLogger(slog.New(slog.DiscardHandler)))
	Register(e, "wf", func(Context, int) (int, error) { return 0, nil })
	if err := Start(b.Context(), e, "wf", "r1", 0); err != nil {
		b.Fatal(err)
	}
	claimed, err := e.claim(b.Context())
	if err != nil || claimed == nil {
		b.Fatalf("claim: %v, %v", claimed, err)
	}
	replay(b, s, claimed, wf)
	return claimed
}

func replay(b *testing.B, s store.Store, claimed *store.Run, wf func(Context) error) {
	b.Helper()
	e := New(s, WithLogger(slog.New(slog.DiscardHandler)))
	r, ctx := newRun(b.Context(), e, claimed, e.log)
	defer r.cancel()
	if _, err := r.execute(ctx, b.Context(), func(ctx Context, _ []byte) ([]byte, error) { return nil, wf(ctx) }); err != nil {
		b.Fatal(err)
	}
}

func nothing(context.Context) (int, error) { return 1, nil }

// BenchmarkStep is what journaling adds to a step.
func BenchmarkStep(b *testing.B) {
	benchStores(b, func(b *testing.B, s store.Store) {
		b.Helper()
		attempt(b, s, func(ctx Context) error {
			b.ResetTimer()
			for range b.N {
				if _, err := Step(ctx, "nothing", nothing); err != nil {
					return err
				}
			}
			b.StopTimer()
			return nil
		})
	})
}

// BenchmarkReplay is how long a restarted run of 10,000 steps takes to get to
// where it was.
func BenchmarkReplay(b *testing.B) {
	const steps, every = 10_000, 100
	benchStores(b, func(b *testing.B, s store.Store) {
		b.Helper()
		// Every hundredth step is followed by a snapshot, except for the last.
		wf := func(use bool) func(Context) error {
			return func(ctx Context) error {
				next := 0
				if use {
					var err error
					if next, _, err = LatestSnapshot[int](ctx); err != nil {
						return err
					}
				}
				for next < steps {
					if _, err := Step(ctx, "nothing", nothing); err != nil {
						return err
					}
					if next++; next%every == 0 && next < steps {
						if err := Snapshot(ctx, next); err != nil {
							return err
						}
					}
				}
				return nil
			}
		}
		claimed := attempt(b, s, wf(false))
		for name, use := range map[string]bool{"whole journal": false, "from snapshot": true} {
			b.Run(name, func(b *testing.B) {
				for b.Loop() {
					replay(b, s, claimed, wf(use))
				}
			})
		}
	})
}
