// Command agentworker is the process that the torture test kills. It starts the
// agent run "r1" if it is new, works on it to the end, and prints the result.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/syedshariq-a/durable"
	"github.com/syedshariq-a/durable/agentrun"
	"github.com/syedshariq-a/durable/internal/torture"
	"github.com/syedshariq-a/durable/store/sqlite"
)

func main() {
	db := flag.String("db", "", "database file")
	calls := flag.String("calls", "", "file that gets a line per model or tool call")
	hold := flag.Bool("hold", false, "let some tools of the second turn never return")
	flag.Parse()
	if err := work(*db, *calls, *hold); err != nil {
		fmt.Fprintln(os.Stderr, "agentworker:", err)
		os.Exit(1)
	}
}

func work(db, calls string, hold bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := sqlite.Open(ctx, db)
	if err != nil {
		return err
	}
	defer func() { _ = s.Close() }()
	record := torture.RecordTo(calls)
	tools, err := torture.Tools(record, hold)
	if err != nil {
		return err
	}

	// The test never runs two workers at once, so the lease can be so short that
	// the next one doesn't have to wait for it.
	e := durable.New(s, durable.WithLease(time.Millisecond))
	durable.Register(e, "agent", agentrun.Workflow(agentrun.Deps{Provider: torture.Model{Record: record}, Tools: tools}))
	if err := durable.Start(ctx, e, "agent", "r1", agentrun.Input{Config: torture.Config, Prompt: torture.Prompt}); err != nil {
		return err
	}

	wctx, stop := context.WithCancel(ctx)
	worked := make(chan error, 1)
	go func() { worked <- e.Work(wctx) }()
	res, err := durable.Result[*agentrun.Result](ctx, e, "r1")
	stop()
	if werr := <-worked; werr != nil {
		return werr
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(res)
}
