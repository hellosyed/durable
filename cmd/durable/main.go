// Command durable looks into a durable database, and signals and cancels its runs.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode"

	"github.com/syedshariq-a/durable"
	"github.com/syedshariq-a/durable/agentrun"
	"github.com/syedshariq-a/durable/store"
	"github.com/syedshariq-a/durable/store/postgres"
	"github.com/syedshariq-a/durable/store/sqlite"
)

const usage = `Usage: durable [-db file|url] <command>

Commands:
  runs ls                        list the newest 50 runs
  runs show <run>                print a run and each entry of its journal
  signal <run> <name> [json]     send a signal, with null as the default payload
  approve <run> <call>           let an agent's tool call run
  reject <run> <call> [reason]   keep it from running, and tell the model why
  cancel <run>                   end a run at its next step

Flags:
  -db file|url    SQLite file or postgres:// URL (default "durable.db")
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1:], os.Stdout)
	stop()
	switch {
	case errors.Is(err, flag.ErrHelp):
		fmt.Print(usage)
	case err != nil:
		fmt.Fprintln(os.Stderr, "durable:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("durable", flag.ContinueOnError)
	flags.SetOutput(io.Discard) // main prints the error or the usage.
	db := flags.String("db", "durable.db", "")
	if err := flags.Parse(args); err != nil {
		return err
	}
	cmd, err := parse(flags.Args())
	if err != nil {
		return err
	}
	s, err := open(ctx, *db)
	if err != nil {
		return err
	}
	defer func() { _ = s.Close() }()
	return cmd(ctx, s, out)
}

type command func(ctx context.Context, s store.Store, out io.Writer) error

func parse(args []string) (command, error) {
	count := len(args)
	args = append(slices.Clone(args), make([]string, 4)...) // Missing ones are empty.
	name, id, what, extra := args[0], args[1], args[2], args[3]
	send := func(signal string, do func(ctx context.Context, e *durable.Engine) error) command {
		return func(ctx context.Context, s store.Store, out io.Writer) error {
			if err := do(ctx, durable.New(s)); err != nil {
				return err
			}
			return report(ctx, s, id, signal, out)
		}
	}
	switch {
	case name == "runs" && id == "ls" && count == 2:
		return list, nil
	case name == "runs" && id == "show" && count == 3:
		return func(ctx context.Context, s store.Store, out io.Writer) error { return show(ctx, s, what, out) }, nil
	case name == "signal" && (count == 3 || count == 4):
		if extra == "" {
			extra = "null"
		}
		if !json.Valid([]byte(extra)) {
			return nil, fmt.Errorf("the payload is not JSON: %s", extra)
		}
		return send(what, func(ctx context.Context, e *durable.Engine) error {
			return durable.Signal(ctx, e, id, what, json.RawMessage(extra))
		}), nil
	case name == "approve" && count == 3:
		return send(agentrun.ApprovalSignal(what), func(ctx context.Context, e *durable.Engine) error {
			return agentrun.Approve(ctx, e, id, what)
		}), nil
	case name == "reject" && (count == 3 || count == 4):
		return send(agentrun.ApprovalSignal(what), func(ctx context.Context, e *durable.Engine) error {
			return agentrun.Reject(ctx, e, id, what, extra)
		}), nil
	case name == "cancel" && count == 2:
		return func(ctx context.Context, s store.Store, _ io.Writer) error {
			return durable.Cancel(ctx, durable.New(s), id)
		}, nil
	}
	return nil, errors.New("unknown command or wrong arguments (see durable -h)")
}

// report says so if the run waits for something else than what was just sent,
// since a misspelled name looks like any other signal.
func report(ctx context.Context, s store.Store, runID, sent string, out io.Writer) error {
	r, err := s.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	switch {
	case r.Status.Terminal():
		_, err = fmt.Fprintf(out, "Sent, but the run is already %s.\n", r.Status)
	case r.WaitSignal != "" && r.WaitSignal != sent:
		_, err = fmt.Fprintf(out, "Sent, but the run is waiting for %q.\n", printable(r.WaitSignal))
	default:
		_, err = fmt.Fprintln(out, "Sent.")
	}
	return err
}

type closingStore interface {
	store.Store
	io.Closer
}

func open(ctx context.Context, db string) (closingStore, error) {
	if strings.HasPrefix(db, "postgres://") || strings.HasPrefix(db, "postgresql://") {
		return postgres.Open(ctx, db, postgres.WithoutMigration())
	}
	// Opening a file creates it, which is no help for a misspelled name.
	if _, err := os.Stat(db); err != nil {
		return nil, err
	}
	return sqlite.Open(ctx, db)
}

// table lines up rows of cells.
type table struct{ w *tabwriter.Writer }

func newTable(out io.Writer) table { return table{tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)} }

func (t table) row(cells ...string) {
	for i, c := range cells {
		cells[i] = printable(c)
	}
	_, _ = fmt.Fprintln(t.w, strings.Join(cells, "\t")) // Flush returns the error.
}

func list(ctx context.Context, s store.Store, out io.Writer) error {
	runs, err := s.ListRuns(ctx, 50)
	if err != nil {
		return err
	}
	t := newTable(out)
	t.row("RUN", "WORKFLOW", "STATUS", "CREATED", "WAITS FOR")
	for _, r := range runs {
		t.row(r.ID, r.Workflow, string(r.Status), r.CreatedAt.Format(time.RFC3339), waitsFor(r))
	}
	return t.w.Flush()
}

func waitsFor(r store.Run) string {
	switch {
	case r.Status != store.StatusWaiting:
		return ""
	case r.WaitSignal != "":
		return "signal " + r.WaitSignal
	}
	return r.WakeAt.Format(time.RFC3339)
}

// origin says what the entry was to the last claim of the run: a call that it
// made, one that it got from the journal, or one that a snapshot stands for.
func origin(e store.Entry, r *store.Run, snapshot int64) string {
	switch {
	case e.Epoch == r.Epoch:
		return "executed"
	case e.Seq <= snapshot:
		return "in snapshot"
	}
	return "replayed"
}

func show(ctx context.Context, s store.Store, runID string, out io.Writer) error {
	r, err := s.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	entries, err := s.Load(ctx, runID, 0)
	if err != nil {
		return err
	}

	var snapshot int64
	for _, e := range entries {
		if e.Kind == store.KindSnapshot && e.Epoch < r.Epoch {
			snapshot = e.Seq
		}
	}

	t := newTable(out)
	row, w := t.row, t.w
	row("Run", r.ID)
	row("Workflow", r.Workflow)
	row("Status", string(r.Status))
	if w := waitsFor(*r); w != "" {
		row("Waits for", w)
	}
	row("Claims", strconv.FormatInt(r.Epoch, 10))
	row("Created", r.CreatedAt.Format(time.RFC3339))
	row("Input", string(r.Input))
	switch {
	case r.Error != "":
		row("Error", r.Error)
	case r.Output != nil:
		row("Output", string(r.Output))
	}
	if err := w.Flush(); err != nil {
		return err
	}

	_, _ = fmt.Fprintln(w)
	row("SEQ", "KIND", "NAME", "CLAIM", "LAST CLAIM", "AFTER", "RESULT")
	for _, e := range entries {
		result := string(e.Output)
		if e.BlobHash != nil {
			result = fmt.Sprintf("in blob %x", e.BlobHash)
		}
		if e.Error != "" {
			result = "error " + e.Error
		}
		row(strconv.FormatInt(e.Seq, 10), string(e.Kind), e.Name, strconv.FormatInt(e.Epoch, 10), origin(e, r, snapshot),
			e.CompletedAt.Sub(r.CreatedAt).Round(time.Millisecond).String(), result)
	}
	return w.Flush()
}

// printable makes a value fit in a cell. Names and results can come from a
// model, so control characters must not reach the terminal.
func printable(s string) string {
	const most = 80
	s = strings.Map(func(r rune) rune {
		if unicode.IsPrint(r) {
			return r
		}
		return '\uFFFD'
	}, s)
	if r := []rune(s); len(r) > most {
		return string(r[:most-1]) + "…"
	}
	return s
}
