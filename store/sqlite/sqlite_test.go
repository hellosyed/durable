package sqlite_test

import (
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/syedshariq-a/durable/store"
	"github.com/syedshariq-a/durable/store/sqlite"
)

// What every store has to do is tested in store/conformance.

func TestReopenKeepsData(t *testing.T) {
	t.Parallel()
	// The name has characters that mean something in a URL.
	path := filepath.Join(t.TempDir(), "a b?c%20#.db")
	s, err := sqlite.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateRun(t.Context(), store.Run{ID: "r1", Workflow: "wf", Input: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if s, err = sqlite.Open(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if _, err := s.GetRun(t.Context(), "r1"); err != nil {
		t.Error(err)
	}
}

func TestOpenLeavesOtherDatabasesAlone(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "other.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.ExecContext(t.Context(), "CREATE TABLE theirs (x)"); err != nil {
		t.Fatal(err)
	}
	if s, err := sqlite.Open(t.Context(), path); err == nil {
		_ = s.Close()
		t.Error("opened a database that belongs to another program")
	}
	var tables int
	if err := db.QueryRowContext(t.Context(), "SELECT count(*) FROM sqlite_schema").Scan(&tables); err != nil || tables != 1 {
		t.Errorf("it now has %d tables, %v", tables, err)
	}
}
