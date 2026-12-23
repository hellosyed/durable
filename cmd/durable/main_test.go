package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/syedshariq-a/durable"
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
	// A second claim, which found a snapshot.
	if err := s.Append(ctx, "r1", r.Epoch, store.Entry{Seq: 3, Kind: store.KindSnapshot, Name: "snapshot", BlobHash: []byte{0xab}, CompletedAt: now.Add(3 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ctx, "r1", r.Epoch, store.Entry{Seq: 4, Kind: store.KindNow, Name: "now", Output: []byte("0"), CompletedAt: now.Add(4 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetStatus(ctx, "r1", r.Epoch, store.StatusPending, nil, ""); err != nil {
		t.Fatal(err)
	}
	if r, err = s.Claim(ctx, store.Claimant{Worker: "w", Workflows: []string{"agent"}}, time.Minute); err != nil || r == nil {
		t.Fatalf("claim: %+v, %v", r, err)
	}
	if err := s.Append(ctx, "r1", r.Epoch, store.Entry{Seq: 5, Kind: store.KindStep, Name: "last", Output: []byte("5"), CompletedAt: now.Add(5 * time.Second)}); err != nil {
		t.Fatal(err)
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
Claims    2
Created   2026-01-02T03:04:05Z
Input     {"a":1}
Output    "done"

SEQ  KIND      NAME            CLAIM  LAST CLAIM   AFTER  RESULT
1    step      model           1      in snapshot  1s     "` + strings.Repeat("x", 78) + `…
2    step      tool:` + "\uFFFD" + `[31mevil  1      in snapshot  2s     error {"message":"no"}
3    snapshot  snapshot        1      in snapshot  3s     in blob ab
4    now       now             1      replayed     4s     0
5    step      last            2      executed     5s     5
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
		{"nope", "r1"},
		{"signal", "r1"},
		{"signal", "r1", "go", "{"},
		{"approve", "r1"},
		{"cancel"},
		{"cancel", "r1", "r2"},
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

func TestSignalApproveRejectCancel(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runs.db")
	s, err := sqlite.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if err := s.CreateRun(t.Context(), store.Run{ID: "r1", Workflow: "agent", Input: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Claim(t.Context(), store.Claimant{Worker: "w", Workflows: []string{"agent"}}, time.Minute)
	if err != nil || r == nil {
		t.Fatalf("claim: %+v, %v", r, err)
	}
	if err := s.Suspend(t.Context(), "r1", r.Epoch, store.Wait{Signal: "approve:c1"}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		args   []string
		out    string
		err    error
		signal string
		saved  string
	}{
		{args: []string{"runs", "ls"}, out: "signal approve:c1"},
		{args: []string{"runs", "show", "r1"}, out: "Waits for  signal approve:c1"},
		{args: []string{"signal", "r1", "go"}, out: `waiting for "approve:c1"`, signal: "go", saved: "null"},
		{args: []string{"signal", "r1", "data", `{"a": 1}`}, out: "Sent", signal: "data", saved: `{"a":1}`},
		{args: []string{"approve", "r1", "c1"}, out: "Sent.", signal: "approve:c1", saved: `{"approved":true}`},
		{args: []string{"reject", "r1", "c1"}, err: durable.ErrSignalTaken},
		{args: []string{"reject", "r1", "c2", "too risky"}, out: "Sent", signal: "approve:c2", saved: `{"approved":false,"reason":"too risky"}`},
		{args: []string{"cancel", "r1"}},
		{args: []string{"approve", "r1", "c3"}, out: "already cancelled"},
		{args: []string{"cancel", "r2"}, err: durable.ErrRunNotFound},
	} {
		var out strings.Builder
		err := run(t.Context(), append([]string{"-db", path}, tc.args...), &out)
		if !errors.Is(err, tc.err) || !strings.Contains(out.String(), tc.out) {
			t.Errorf("%q: got %v and\n%s", tc.args, err, out.String())
		}
		if tc.signal != "" {
			if saved, _, err := s.GetSignal(t.Context(), "r1", tc.signal); err != nil || string(saved) != tc.saved {
				t.Errorf("%q saved %s, %v", tc.args, saved, err)
			}
		}
	}
	if r, err := s.GetRun(t.Context(), "r1"); err != nil || r.Status != store.StatusCancelled {
		t.Errorf("run: %+v, %v", r, err)
	}
}
