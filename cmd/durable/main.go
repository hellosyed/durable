// Command durable looks into a durable database.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode"

	"github.com/syedshariq-a/durable/store"
	"github.com/syedshariq-a/durable/store/postgres"
	"github.com/syedshariq-a/durable/store/sqlite"
)

const usage = `Usage: durable [-db file|url] runs show <run-id>

Commands:
  runs show   print a run and each entry of its journal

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
	if args = flags.Args(); len(args) != 3 || args[0] != "runs" || args[1] != "show" {
		return errors.New("want: runs show <run-id> (see durable -h)")
	}
	s, err := open(ctx, *db)
	if err != nil {
		return err
	}
	defer func() { _ = s.Close() }()
	return show(ctx, s, args[2], out)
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

func show(ctx context.Context, s store.Store, runID string, out io.Writer) error {
	r, err := s.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	entries, err := s.Load(ctx, runID)
	if err != nil {
		return err
	}

	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	row := func(cells ...string) {
		for i, c := range cells {
			cells[i] = printable(c)
		}
		_, _ = fmt.Fprintln(w, strings.Join(cells, "\t")) // Flush returns the error.
	}
	row("Run", r.ID)
	row("Workflow", r.Workflow)
	row("Status", string(r.Status))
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
	row("SEQ", "KIND", "NAME", "CLAIM", "AFTER", "RESULT")
	for _, e := range entries {
		result := string(e.Output)
		if e.Error != "" {
			result = "error " + e.Error
		}
		row(strconv.FormatInt(e.Seq, 10), string(e.Kind), e.Name, strconv.FormatInt(e.Epoch, 10),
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
