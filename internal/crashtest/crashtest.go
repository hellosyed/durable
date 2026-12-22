// Package crashtest builds and runs the worker processes that tests kill.
package crashtest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"github.com/syedshariq-a/durable/failpoint"
)

// Worker is a main package that is built when it is first run. It is built with
// the failpoints tag, so that tests don't need the tag themselves and a plain
// `go test ./...` runs them.
type Worker struct {
	pkg string

	once sync.Once
	dir  string
	err  error
}

// NewWorker returns the worker in pkg, a path relative to the test's directory.
func NewWorker(pkg string) *Worker { return &Worker{pkg: pkg} }

func (w *Worker) build() (string, error) {
	w.once.Do(func() {
		if w.dir, w.err = os.MkdirTemp("", "durable-worker"); w.err != nil {
			return
		}
		cmd := exec.Command("go", "build", "-tags", "failpoints", "-o", w.bin(), w.pkg) //nolint:gosec,noctx // The test picks the package, and go test has a timeout.
		if out, err := cmd.CombinedOutput(); err != nil {
			w.err = fmt.Errorf("build %s: %w\n%s", w.pkg, err, out)
		}
	})
	return w.bin(), w.err
}

func (w *Worker) bin() string { return filepath.Join(w.dir, "worker") }

// Cleanup removes the binary.
func (w *Worker) Cleanup() {
	if w.dir != "" {
		_ = os.RemoveAll(w.dir)
	}
}

// Exit is how a worker process ended.
type Exit struct {
	Code           int  // -1 if a signal ended it
	Killed         bool // by the timer or a failpoint
	Stdout, Stderr string
}

// Run runs the worker until it ends. A failpoint, given as name:count, and a
// time after which to send it SIGKILL are both optional.
func (w *Worker) Run(ctx context.Context, fp string, killAfter time.Duration, args ...string) (Exit, error) {
	bin, err := w.build()
	if err != nil {
		return Exit{}, err
	}
	cmd := exec.CommandContext(ctx, bin, args...) //nolint:gosec // The test picks the arguments.
	cmd.Env = append(os.Environ(), failpoint.EnvVar+"="+fp)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Start(); err != nil {
		return Exit{}, err
	}
	if killAfter > 0 {
		defer time.AfterFunc(killAfter, func() { _ = cmd.Process.Kill() }).Stop()
	}
	if _, ok := errors.AsType[*exec.ExitError](cmd.Wait()); !ok && cmd.ProcessState == nil {
		return Exit{}, errors.New("the worker did not run")
	}
	code := cmd.ProcessState.ExitCode()
	return Exit{
		Code: code, Killed: code == failpoint.ExitCode || (code == -1 && killAfter > 0 && ctx.Err() == nil),
		Stdout: stdout.String(), Stderr: stderr.String(),
	}, nil
}
