// Package torture kills an agent run again and again, and checks that it ends as
// if nothing had happened.
package torture

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/syedshariq-a/harness/agent/core"
	"github.com/syedshariq-a/harness/provider"
	"github.com/syedshariq-a/harness/provider/fake"
	"github.com/syedshariq-a/harness/tool"
)

// Prompt and Config start the run.
const Prompt = "tidy up the garden"

// Config is the configuration of the run.
var Config = core.Config{Model: "fake", System: "You are a gardener.", MaxTokens: 100}

// Script is what the model answers, turn by turn.
var Script = []fake.Turn{
	turn("Let me look around.", call("look", "l1"), call("look", "l2")),
	turn("", call("look", "b1"), call("look", "b2"), call("look", "b3"), call("look", "b4"), call("look", "b5")),
	turn("Now to work.", call("dig", "d1"), call("look", "l3"), call("dig", "d2"), call("break", "x1"), call("missing", "m1")),
	turn("", call("look", "l4"), call("look", "l5"), call("look", "l6")),
	turn("Almost done.", call("dig", "d3")), // A snapshot comes after this turn.
	turn("", call("look", "l7"), call("look", "l8")),
	turn("The garden is tidy."),
}

func turn(text string, calls ...provider.ToolCall) fake.Turn {
	t := fake.Turn{Usage: provider.Usage{Input: 10, Output: 5, CacheRead: 3}, Delay: 200 * time.Microsecond}
	if text != "" {
		t.Parts = append(t.Parts, provider.Text{Text: text})
	}
	for _, c := range calls {
		t.Parts = append(t.Parts, c)
	}
	return t
}

func call(name, id string) provider.ToolCall {
	return provider.ToolCall{ID: id, Name: name, Input: json.RawMessage(fmt.Sprintf(`{"at": "%s <&>"}`, id))}
}

// Record is told about each model call and tool call that really happens.
type Record func(what string) error

// Model plays Script. Unlike fake.Provider it holds no position, because a
// restarted process would begin at the first turn again: it works out the turn
// from the conversation, as a real model does.
type Model struct{ Record Record }

// Stream implements provider.Provider.
func (m Model) Stream(ctx context.Context, req provider.Request) (provider.Stream, error) {
	n := 0
	for _, msg := range req.Messages {
		if msg.Role == provider.RoleAssistant {
			n++
		}
	}
	if n >= len(Script) {
		return nil, fake.ErrScriptExhausted
	}
	if err := m.Record(ModelCall(n)); err != nil {
		return nil, err
	}
	return fake.New(Script[n]).Stream(ctx, req)
}

// ModelCall and ToolCall name what is recorded.
func ModelCall(turn int) string { return fmt.Sprintf("model:%d", turn) }

// ToolCall is the record of a tool call.
func ToolCall(name, id string) string { return "tool:" + name + ":" + id }

type input struct {
	At string `json:"at"`
}

// Tools returns the tools of the run. With hold set, the calls b3, b4 and b5
// never return, and b1 and b2 return only once those are running.
func Tools(record Record, hold bool) (*tool.Registry, error) {
	var holding sync.WaitGroup
	holding.Add(3)
	run := func(ctx context.Context, name, at string) error {
		id := at[:2]
		if err := record(ToolCall(name, id)); err != nil {
			return err
		}
		if hold && id[0] == 'b' {
			if id <= "b2" {
				holding.Wait()
				return nil
			}
			holding.Done()
			<-ctx.Done()
			return ctx.Err()
		}
		time.Sleep(time.Duration(id[1]-'0') * time.Millisecond)
		return nil
	}
	return tool.NewRegistry(
		tool.New("look", "Looks at a place.", func(ctx context.Context, in input) (string, error) {
			return "all is well at " + in.At, run(ctx, "look", in.At)
		}, tool.WithConcurrency(tool.Safe)),
		tool.New("dig", "Digs a hole.", func(ctx context.Context, in input) (map[string]string, error) {
			return map[string]string{"hole": in.At}, run(ctx, "dig", in.At)
		}),
		tool.New("break", "Always fails.", func(ctx context.Context, in input) (string, error) {
			return "", errors.Join(run(ctx, "break", in.At), errors.New("the spade broke"))
		}),
	)
}

// RecordTo returns a Record that appends lines to a file. The file outlives the
// process, so it shows what happened across restarts.
func RecordTo(path string) Record {
	return func(what string) error {
		f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600) //nolint:gosec // The test picks the path.
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(f, what)
		return errors.Join(err, f.Close())
	}
}
