package durable_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/syedshariq-a/durable/failpoint"
	"github.com/syedshariq-a/durable/internal/crashtest"
)

var crashworker = crashtest.NewWorker("./internal/crashworker")

func TestMain(m *testing.M) {
	code := m.Run()
	crashworker.Cleanup()
	os.Exit(code)
}

// crasher runs crashworker processes that share a database and a calls file.
type crasher struct {
	t         *testing.T
	db, calls string
}

func newCrasher(t *testing.T) *crasher {
	t.Helper()
	tmp := t.TempDir()
	return &crasher{t: t, db: filepath.Join(tmp, "durable.db"), calls: filepath.Join(tmp, "calls")}
}

func (c *crasher) run(fp string, args ...string) crashtest.Exit {
	c.t.Helper()
	exit, err := crashworker.Run(c.t.Context(), fp, 0, append([]string{"-db", c.db, "-calls", c.calls}, args...)...)
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Logf("crashworker %v failpoint=%q: exit %d\n%s", args, fp, exit.Code, exit.Stderr)
	return exit
}

func (c *crasher) crash(fp string, args ...string) {
	c.t.Helper()
	if code := c.run(fp, args...).Code; code != failpoint.ExitCode {
		c.t.Fatalf("exit code %d, want %d: the failpoint did not fire", code, failpoint.ExitCode)
	}
}

func (c *crasher) finish(args ...string) string {
	c.t.Helper()
	exit := c.run("", args...)
	if exit.Code != 0 {
		c.t.Fatalf("exit code %d, want 0", exit.Code)
	}
	return strings.TrimSpace(exit.Stdout)
}

func (c *crasher) wantCalls(want ...string) {
	c.t.Helper()
	b, err := os.ReadFile(c.calls)
	if err != nil {
		c.t.Fatal(err)
	}
	if got := strings.Fields(string(b)); !slices.Equal(got, want) {
		c.t.Errorf("steps that ran: %v, want %v", got, want)
	}
}

func TestReplaySkipsCompletedSteps(t *testing.T) {
	t.Parallel()
	c := newCrasher(t)
	c.crash(failpoint.AfterAppend + ":2")
	c.wantCalls("a", "b")
	if got := c.finish(); got != "in>a>b>c" {
		t.Errorf("result %q, want in>a>b>c", got)
	}
	c.wantCalls("a", "b", "c")
}

func TestCrashBeforeAppendReruns(t *testing.T) {
	t.Parallel()
	c := newCrasher(t)
	c.crash(failpoint.BeforeAppend + ":2")
	c.wantCalls("a", "b")
	if got := c.finish(); got != "in>a>b>c" {
		t.Errorf("result %q, want in>a>b>c", got)
	}
	c.wantCalls("a", "b", "b", "c")
}

func TestCrashAfterClaim(t *testing.T) {
	t.Parallel()
	c := newCrasher(t)
	c.crash(failpoint.AfterClaim + ":1")
	if got := c.finish(); got != "in>a>b>c" {
		t.Errorf("result %q, want in>a>b>c", got)
	}
	c.wantCalls("a", "b", "c")
}

func TestNonDeterminism(t *testing.T) {
	t.Parallel()
	c := newCrasher(t)
	c.crash(failpoint.AfterAppend + ":2")
	want := `non-determinism seq=2 expected=step "b" got=step "b2"`
	if got := c.finish("-rename"); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	c.wantCalls("a", "b") // Neither b2 nor c ran.
	// The run has failed for good, so the old code doesn't bring it back.
	if got := c.finish(); got != want {
		t.Errorf("after going back to the old code: got %s\nwant %s", got, want)
	}
}

func TestStepErrorJournaled(t *testing.T) {
	t.Parallel()
	args := []string{"-workflow", "failing-step"}
	clean := newCrasher(t)
	want := clean.finish(args...)
	if !strings.Contains(want, "card declined") {
		t.Fatalf("result %q does not have the step's error", want)
	}

	c := newCrasher(t)
	c.crash(failpoint.AfterAppend+":1", args...)
	c.wantCalls("bad", "bad", "bad")
	if got := c.finish(args...); got != want {
		t.Errorf("result after a crash: %q, without one: %q", got, want)
	}
	c.wantCalls("bad", "bad", "bad", "apologise")
}
