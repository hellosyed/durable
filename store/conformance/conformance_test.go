package conformance_test

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/syedshariq-a/durable/internal/pgtest"
	"github.com/syedshariq-a/durable/store"
	"github.com/syedshariq-a/durable/store/conformance"
	"github.com/syedshariq-a/durable/store/postgres"
	"github.com/syedshariq-a/durable/store/sqlite"
)

func TestConformance(t *testing.T) {
	t.Run("sqlite", func(t *testing.T) {
		t.Parallel()
		conformance.Run(t, func(t *testing.T, now func() time.Time) store.Store {
			t.Helper()
			s, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "durable.db"), sqlite.WithClock(now))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			return s
		})
	})
	t.Run("postgres", func(t *testing.T) {
		t.Parallel()
		conformance.Run(t, func(t *testing.T, now func() time.Time) store.Store {
			t.Helper()
			s, err := postgres.Open(t.Context(), pgtest.New(t), postgres.WithClock(now))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			return s
		})
	})
}
