// Command approval runs an agent that reads three files at the same time and then
// needs a yes before it writes one. Kill it at any point and start it again: no
// finished call is made twice. The model is a script, so it needs no API key.
//
//	go build -o bin/ ./examples/approval ./cmd/durable
//	bin/approval
//	bin/durable -db approval.db approve demo w1
//
// Don't kill it under "go run": that ends go and leaves the program running.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"time"

	"github.com/syedshariq-a/harness/agent"
	"github.com/syedshariq-a/harness/agent/core"
	"github.com/syedshariq-a/harness/provider"
	"github.com/syedshariq-a/harness/provider/fake"
	"github.com/syedshariq-a/harness/tool"

	"github.com/syedshariq-a/durable"
	"github.com/syedshariq-a/durable/agentrun"
	"github.com/syedshariq-a/durable/store/sqlite"
)

var script = []fake.Turn{
	say("I'll read the notes first.",
		call("read_file", "r1", "api.md"), call("read_file", "r2", "cli.md"), call("read_file", "r3", "docs.md")),
	say("Now I'll write the release notes.", call("write_file", "w1", "RELEASE.md")),
	say("The release notes are in RELEASE.md."),
}

func say(text string, calls ...provider.Part) fake.Turn {
	return fake.Turn{Parts: append([]provider.Part{provider.Text{Text: text}}, calls...)}
}

func call(tool, id, path string) provider.ToolCall {
	return provider.ToolCall{ID: id, Name: tool, Input: json.RawMessage(fmt.Sprintf(`{"path":%q}`, path))}
}

// model plays the script. It finds its place from the conversation, as a real
// model does, so it does not matter which process asks.
type model struct{}

func (model) Stream(ctx context.Context, req provider.Request) (provider.Stream, error) {
	turn := 0
	for _, m := range req.Messages {
		if m.Role == provider.RoleAssistant {
			turn++
		}
	}
	if turn >= len(script) {
		return nil, errors.New("the script is over")
	}
	return fake.New(script[turn]).Stream(ctx, req)
}

type file struct {
	Path string `json:"path"`
}

func newTools(pace time.Duration) (*tool.Registry, error) {
	seconds := map[string]time.Duration{"api.md": 1, "cli.md": 2, "docs.md": 6}
	return tool.NewRegistry(
		tool.New("read_file", "Reads a file.", func(ctx context.Context, f file) (string, error) {
			select {
			case <-time.After(seconds[f.Path] * pace):
				return "notes from " + f.Path, nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}, tool.WithConcurrency(tool.Safe)),
		tool.New("write_file", "Writes a file.", func(_ context.Context, f file) (string, error) {
			return "wrote " + f.Path, nil // Not really: this is a demo.
		}),
	)
}

// report returns an observer that prints what the agent does, and what it only
// remembers. A live reply arrives in pieces, which go on one line.
func report() func(agentrun.Event) {
	inText := false
	line := func(format string, args ...any) {
		if inText {
			fmt.Println()
			inText = false
		}
		fmt.Printf(format+"\n", args...)
	}
	return func(e agentrun.Event) {
		how := "executed"
		if e.Replayed {
			how = "replayed"
		}
		switch ev := e.Event.(type) {
		case agent.TextDelta:
			if e.Replayed {
				line("%s  model: %s", how, ev.Text)
				return
			}
			if !inText {
				fmt.Print("executed  model: ")
				inText = true
			}
			fmt.Print(ev.Text)
		case agent.ToolStart:
			if !e.Replayed {
				line("started   %s %s", ev.Call.Name, ev.Call.Input)
			}
		case agent.ToolEnd:
			line("%s  %s %s", how, ev.Call.Name, ev.Call.Input)
		}
	}
}

func main() {
	db := flag.String("db", "approval.db", "database file")
	pace := flag.Duration("pace", time.Second, "how slow the tools are")
	flag.Parse()
	if err := run(context.Background(), *db, *pace); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, db string, pace time.Duration) error {
	store, err := sqlite.Open(ctx, db)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	tools, err := newTools(pace)
	if err != nil {
		return err
	}

	// The lease is short so that a restart after a kill does not take long.
	engine := durable.New(store, durable.WithLease(2*time.Second), durable.WithLogger(slog.New(slog.DiscardHandler)))
	durable.Register(engine, "agent", agentrun.Workflow(agentrun.Deps{
		Provider: model{},
		Tools:    tools,
		Observer: report(),
		RequireApproval: func(c provider.ToolCall) bool {
			return c.Name == "write_file"
		},
	}))
	input := agentrun.Input{Config: core.Config{Model: "script"}, Prompt: "Write the release notes."}
	if err := durable.Start(ctx, engine, "agent", "demo", input); err != nil {
		return err
	}

	wctx, stop := context.WithCancel(ctx)
	worked := make(chan error, 1)
	go func() { worked <- engine.Work(wctx) }()
	res, err := durable.Result[*agentrun.Result](ctx, engine, "demo")
	stop()
	if err := errors.Join(err, <-worked); err != nil {
		return err
	}
	fmt.Printf("\ndone after %d messages\n", len(res.Messages))
	return nil
}
