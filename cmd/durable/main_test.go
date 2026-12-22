package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/syedshariq-a/durable/internal/pgtest"
	"github.com/syedshariq-a/durable/store"
	"github.com/syedshariq-a/durable/store/postgres"
	"github.com/syedshariq-a/durable/store/sqlite"
)

func TestRunsShow(t *testing.T) {
	ctx := t.Context()
	db := filepath.Join(t.TempDir(), "durable.db")
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	s, err := sqlite.Open(ctx, db, sqlite.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateRun(ctx, store.Run{ID: "r1", Workflow: "agent", Input: []byte(`{"a":1}`)}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Claim(ctx, store.Claimant{Worker: "w", Workflows: []string{"agent"}}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range []store.Entry{
		{Seq: 1, Name: "model", Output: []byte(`"` + strings.Repeat("x", 200) + `"`)},
		{Seq: 2, Name: "tool:\x1b[31mevil", Error: `{"message":"no"}`},
	} {
		e.Kind, e.CompletedAt = store.KindStep, now.Add(time.Duration(e.Seq)*time.Second)
		if err := s.Append(ctx, "r1", r.Epoch, e); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SetStatus(ctx, "r1", r.Epoch, store.StatusCompleted, []byte(`"done"`), ""); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	var out strings.Builder
	if err := run(ctx, []string{"-db", db, "runs", "show", "r1"}, &out); err != nil {
		t.Fatal(err)
	}
	want := `Run       r1
Workflow  agent
Status    completed
Claims    1
Created   2026-01-02T03:04:05Z
Input     {"a":1}
Output    "done"

SEQ  KIND  NAME            CLAIM  AFTER  RESULT
1    step  model           1      1s     "` + strings.Repeat("x", 78) + `…
2    step  tool:` + "\uFFFD" + `[31mevil  1      2s     error {"message":"no"}
`
	if out.String() != want {
		t.Errorf("got:\n%s\nwant:\n%s", out.String(), want)
	}
}

func TestBadArguments(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.db")
	for _, args := range [][]string{
		nil,
		{"runs"},
		{"runs", "show"},
		{"-nope"},
		{"-db", missing, "runs", "show", "r1"},
	} {
		if err := run(t.Context(), args, &strings.Builder{}); err == nil {
			t.Errorf("%q: no error", args)
		}
	}
	if _, err := os.Stat(missing); err == nil {
		t.Error("a missing database was created")
	}
}

func TestRunsShowPostgres(t *testing.T) {
	url := pgtest.New(t)
	for range 2 { // The second time shows that the first created nothing.
		err := run(t.Context(), []string{"-db", url, "runs", "show", "r1"}, &strings.Builder{})
		if err == nil || !strings.Contains(err.Error(), "no durable tables") {
			t.Errorf("empty database: got %v", err)
		}
	}
	s, err := postgres.Open(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if err := s.CreateRun(t.Context(), store.Run{ID: "r1", Workflow: "wf", Input: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	if err := run(t.Context(), []string{"-db", url, "runs", "show", "r1"}, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "Status    pending") {
		t.Errorf("got:\n%s", out.String())
	}
}
