package postgres_test

import (
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/syedshariq-a/durable/internal/pgtest"
	"github.com/syedshariq-a/durable/store"
	"github.com/syedshariq-a/durable/store/postgres"
)

// Workers that start together all try to create the tables.
func TestOpenTogether(t *testing.T) {
	t.Parallel()
	url := pgtest.New(t)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			s, err := postgres.Open(t.Context(), url)
			if err != nil {
				t.Error(err)
				return
			}
			_ = s.Close()
		})
	}
	wg.Wait()
}

func TestOpenRefusesAnotherSchemaVersion(t *testing.T) {
	t.Parallel()
	url := pgtest.New(t)
	s, err := postgres.Open(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	conn, err := pgx.Connect(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(t.Context()) }()
	if _, err := conn.Exec(t.Context(), "UPDATE durable.schema_version SET version = 99"); err != nil {
		t.Fatal(err)
	}
	if s, err := postgres.Open(t.Context(), url); err == nil {
		_ = s.Close()
		t.Error("opened a database of another version")
	}
}

// Without WithClock, which every other test uses, leases are timed by the
// database.
func TestDatabaseClock(t *testing.T) {
	t.Parallel()
	s, err := postgres.Open(t.Context(), pgtest.New(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if err := s.CreateRun(t.Context(), store.Run{ID: "r1", Workflow: "wf", Input: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	c := store.Claimant{Worker: "w", Workflows: []string{"wf"}}
	r, err := s.Claim(t.Context(), c, 300*time.Millisecond)
	if err != nil || r == nil {
		t.Fatalf("claim: %+v, %v", r, err)
	}
	if got := r.LeaseUntil.Sub(r.UpdatedAt); got != 300*time.Millisecond {
		t.Errorf("the lease lasts %v", got)
	}
	if r, err := s.Claim(t.Context(), c, time.Minute); err != nil || r != nil {
		t.Errorf("claimed %+v, %v during the lease", r, err)
	}
	if err := s.Heartbeat(t.Context(), "r1", r.Epoch, time.Millisecond); err != nil {
		t.Error(err)
	}
	time.Sleep(20 * time.Millisecond)
	if r, err := s.Claim(t.Context(), c, time.Minute); err != nil || r == nil {
		t.Errorf("claim after the lease: %+v, %v", r, err)
	}
}
