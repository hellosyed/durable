// Command crashworker is the process that the crash tests kill. It starts the
// run "r1" if it is new, works on it to the end, and prints the outcome.
//
// Each time a step's function runs it adds a line to the calls file. That file
// outlives the process, so it shows what ran across a crash and a restart.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/syedshariq-a/durable"
	"github.com/syedshariq-a/durable/store/sqlite"
)

const runID = "r1"

func main() {
	db := flag.String("db", "", "database file")
	calls := flag.String("calls", "", "file that gets a line per step execution")
	workflow := flag.String("workflow", "three-steps", "workflow to start")
	rename := flag.Bool("rename", false, "act as a new version of the code that renames step b")
	flag.Parse()
	if err := work(*db, *calls, *workflow, *rename); err != nil {
		fmt.Fprintln(os.Stderr, "crashworker:", err)
		os.Exit(1)
	}
}

func work(db, calls, workflow string, rename bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := sqlite.Open(ctx, db)
	if err != nil {
		return err
	}
	defer func() { _ = s.Close() }()

	// A short lease lets the restarted process claim the run soon after a crash.
	e := durable.New(s, durable.WithLease(200*time.Millisecond))
	second := "b"
	if rename {
		second = "b2"
	}
	durable.Register(e, "three-steps", threeSteps(calls, second))
	durable.Register(e, "failing-step", failingStep(calls))
	if err := durable.Start(ctx, e, workflow, runID, "in"); err != nil {
		return err
	}

	wctx, stop := context.WithCancel(ctx)
	worked := make(chan error, 1)
	go func() { worked <- e.Work(wctx) }()
	out, err := durable.Result[string](ctx, e, runID)
	stop()
	if werr := <-worked; werr != nil {
		return werr
	}

	var nd *durable.NonDeterminismError
	switch {
	case errors.As(err, &nd):
		fmt.Printf("non-determinism seq=%d expected=%s got=%s\n", nd.Seq, nd.Expected, nd.Got)
	case err != nil:
		return err
	default:
		fmt.Println(out)
	}
	return nil
}

// threeSteps passes a value through three steps, and has each add its name.
func threeSteps(calls, second string) durable.Workflow[string, string] {
	return func(ctx durable.Context, in string) (string, error) {
		v := in
		for _, name := range []string{"a", second, "c"} {
			var err error
			v, err = durable.Step(ctx, name, func(context.Context) (string, error) {
				return v + ">" + name, record(calls, name)
			})
			if err != nil {
				return "", err
			}
		}
		return v, nil
	}
}

// failingStep handles the error of a step that never works, then does one more.
func failingStep(calls string) durable.Workflow[string, string] {
	return func(ctx durable.Context, _ string) (string, error) {
		_, failure := durable.Step(ctx, "bad", func(context.Context) (string, error) {
			return "", errors.Join(errors.New("card declined"), record(calls, "bad"))
		}, durable.WithRetry(durable.RetryPolicy{MaxAttempts: 3, InitialBackoff: time.Millisecond}))
		if _, ok := errors.AsType[*durable.StepError](failure); !ok {
			return "", fmt.Errorf("got %T, want a StepError", failure)
		}
		return durable.Step(ctx, "apologise", func(context.Context) (string, error) {
			return "sorry: " + failure.Error(), record(calls, "apologise")
		})
	}
}

func record(path, name string) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600) //nolint:gosec // The test picks the path.
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(f, name)
	return errors.Join(err, f.Close())
}
