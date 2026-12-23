// Package examples tests the example programs.
package examples

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/syedshariq-a/durable"
	"github.com/syedshariq-a/durable/agentrun"
	"github.com/syedshariq-a/durable/failpoint"
	"github.com/syedshariq-a/durable/internal/crashtest"
	"github.com/syedshariq-a/durable/store/sqlite"
)

func crashAndResume(t *testing.T, pkg, fp string, between func(db string), args ...string) (first, second string) {
	t.Helper()
	w := crashtest.NewWorker(pkg)
	t.Cleanup(w.Cleanup)
	db := filepath.Join(t.TempDir(), "example.db")
	args = append(args, "-db", db)
	exit, err := w.Run(t.Context(), fp, 0, args...)
	if err != nil || exit.Code != failpoint.ExitCode {
		t.Fatalf("exit code %d, %v; want a crash\n%s", exit.Code, err, exit.Stderr)
	}
	between(db)
	again, err := w.Run(t.Context(), "", 0, args...)
	if err != nil || again.Code != 0 {
		t.Fatalf("exit code %d, %v\n%s", again.Code, err, again.Stderr)
	}
	return exit.Stdout, again.Stdout
}

func TestPlain(t *testing.T) {
	t.Parallel()
	first, second := crashAndResume(t, "./plain", failpoint.AfterAppend+":1", func(string) {}, "-grace=10ms")
	if want := "charging, with idempotency key order-42/1\n"; first != want {
		t.Errorf("before the crash:\n%s\nwant\n%s", first, want)
	}
	if strings.Contains(second, "charging") || !strings.HasSuffix(second, "kettle shipped with label-1, paid with payment-1\n") {
		t.Errorf("after the crash:\n%s", second)
	}
}

func TestApproval(t *testing.T) {
	t.Parallel()
	// The process dies when two of the three files have been read.
	_, second := crashAndResume(t, "./approval", failpoint.MidToolBatch+":2", func(db string) {
		s, err := sqlite.Open(t.Context(), db)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		if err := agentrun.Approve(t.Context(), durable.New(s), "demo", "w1"); err != nil {
			t.Fatal(err)
		}
	}, "-pace=100ms")
	want := `replayed  model: I'll read the notes first.
started   read_file {"path":"docs.md"}
executed  read_file {"path":"docs.md"}
replayed  read_file {"path":"api.md"}
replayed  read_file {"path":"cli.md"}
executed  model: Now I'll write the release notes.
started   write_file {"path":"RELEASE.md"}
executed  write_file {"path":"RELEASE.md"}
executed  model: The release notes are in RELEASE.md.
done after 6 messages
`
	// The replayed calls are reported as the results are collected, which can be
	// before or after the third call has started.
	if sorted(second) != sorted(want) {
		t.Errorf("after the crash:\n%s\nwant\n%s", second, want)
	}
}

func sorted(s string) string {
	lines := strings.Split(s, "\n")
	slices.Sort(lines)
	return strings.Join(lines, "\n")
}
