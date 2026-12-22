package durable_test

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/syedshariq-a/durable/failpoint"
)

// The tests in this file kill a real process. They build the worker with the
// failpoints tag themselves, so a plain `go test ./...` runs them.

var crashworkerDir string // set once a test has built it

var buildCrashworker = sync.OnceValues(func() (string, error) {
	dir, err := os.MkdirTemp("", "crashworker")
	if err != nil {
		return "", err
	}
	crashworkerDir = dir
	bin := filepath.Join(dir, "crashworker.exe") // Windows needs the suffix, others ignore it.
	out, err := exec.Command("go", "build", "-tags", "failpoints", "-o", bin, "./internal/crashworker").CombinedOutput()
	if err != nil {
		return dir, errors.New(err.Error() + "\n" + string(out))
	}
	return dir, nil
})

func TestMain(m *testing.M) {
	code := m.Run()
	if crashworkerDir != "" {
		_ = os.RemoveAll(crashworkerDir)
	}
	os.Exit(code)
}

// crasher runs crashworker processes that share a database and a calls file.
type crasher struct {
	t         *testing.T
	bin       string
	db, calls string
}

func newCrasher(t *testing.T) *crasher {
	t.Helper()
	dir, err := buildCrashworker()
	if err != nil {
		t.Fatalf("build crashworker: %v", err)
	}
	tmp := t.TempDir()
	return &crasher{
		t: t, bin: filepath.Join(dir, "crashworker.exe"),
		db: filepath.Join(tmp, "durable.db"), calls: filepath.Join(tmp, "calls"),
	}
}

func (c *crasher) run(fp string, args ...string) (stdout string, exitCode int) {
	c.t.Helper()
	cmd := exec.CommandContext(c.t.Context(), c.bin, append([]string{"-db", c.db, "-calls", c.calls}, args...)...)
	cmd.Env = append(os.Environ(), failpoint.EnvVar+"="+fp)
	var out, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &stderr
	err := cmd.Run()
	if _, ok := errors.AsType[*exec.ExitError](err); err != nil && !ok {
		c.t.Fatalf("run crashworker: %v", err)
	}
	c.t.Logf("crashworker %v failpoint=%q: exit %d\n%s", args, fp, cmd.ProcessState.ExitCode(), stderr.String())
	return strings.TrimSpace(out.String()), cmd.ProcessState.ExitCode()
}

func (c *crasher) crash(fp string, args ...string) {
	c.t.Helper()
	if _, code := c.run(fp, args...); code != failpoint.ExitCode {
		c.t.Fatalf("exit code %d, want %d: the failpoint did not fire", code, failpoint.ExitCode)
	}
}

func (c *crasher) finish(args ...string) string {
	c.t.Helper()
	out, code := c.run("", args...)
	if code != 0 {
		c.t.Fatalf("exit code %d, want 0", code)
	}
	return out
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
