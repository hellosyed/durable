// Package agentrun runs the harness agent loop durably.
//
// harness keeps its loop in agent/core as a pure state machine that asks for
// effects: call the model, run these tools. Here each effect is a journaled step.
// After a crash the journaled outcomes go back through the state machine, which
// rebuilds the conversation without calling the model or a tool, and the run
// carries on from the first effect that has no outcome.
//
// A run that ends well returns what agent.Run returns for the same model and
// tools. Two things differ. A run stopped by a limit is not an error: look at
// Result.Reason. And a run that fails, say because the model can't be reached,
// has no Result with the transcript so far, only a durable.RunError with the
// text of the error. Its journal still has every reply.
package agentrun

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/syedshariq-a/harness/agent"
	"github.com/syedshariq-a/harness/agent/core"
	"github.com/syedshariq-a/harness/provider"
	"github.com/syedshariq-a/harness/retry"
	"github.com/syedshariq-a/harness/tool"

	"github.com/syedshariq-a/durable"
)

// Deps is what a run needs that can't be journaled. Every worker that may pick
// up the run needs the same tools.
type Deps struct {
	Provider provider.Provider
	Tools    *tool.Registry

	// RequireApproval, if set, picks the tool calls that need a yes from outside
	// before they run: see Approve and Reject. The run is suspended in the
	// meantime. The answer must depend on nothing but the call, because it is
	// asked again on every replay.
	RequireApproval func(provider.ToolCall) bool

	// Retry says how to repeat model calls that fail for a passing reason. The
	// zero value is harness's default.
	Retry retry.Policy
	// OutputCap is the most bytes of a tool result the model gets to see. Zero
	// means agent.DefaultOutputCap.
	OutputCap int
	// Observer, if set, is told about the progress of every run. Its calls never
	// overlap within a run, but those of different runs can.
	Observer func(Event)
}

// Input starts a run. Config.Tools is ignored: the tools are those in Deps.
type Input struct {
	Config core.Config `json:"config"`
	Prompt string      `json:"prompt"`
}

// Result describes a finished run.
type Result struct {
	Final    provider.Message    `json:"final"`
	Messages []provider.Message  `json:"messages"` // the full transcript, whatever compaction took from the model
	Usage    provider.Usage      `json:"usage"`    // includes failed attempts and summaries
	Reason   core.DoneReason     `json:"reason"`
	Stop     provider.StopReason `json:"stop"` // of the last reply
}

// Event is something that happened in a run.
type Event struct {
	RunID string
	Event agent.Event
	// Replayed means the event comes from the journal and not from the model or
	// a tool. A replayed reply arrives as whole texts, not piece by piece. A run
	// that goes on from a snapshot only replays the turns after it.
	Replayed bool
}

// Workflow returns the agent loop as a workflow to register with an engine.
//
// Tool calls that harness marks Safe run at the same time. The others, and those
// that need approval, run after them, one by one. A model call or a tool that was at work during a crash runs
// again, so tools with side effects must be safe to repeat. Their context has a
// durable.IdempotencyKey for services that take one.
func Workflow(d Deps) durable.Workflow[Input, *Result] {
	return func(ctx durable.Context, in Input) (*Result, error) {
		w := &worker{
			deps:   d,
			events: &events{runID: durable.RunID(ctx), observer: d.Observer},
			asked:  map[string]bool{},
		}
		w.tools = &toolRunner{tools: d.Tools, outputCap: d.OutputCap, events: w.events}
		if w.tools.outputCap == 0 {
			w.tools.outputCap = agent.DefaultOutputCap
		}
		return w.run(ctx, in)
	}
}

// snapshotEvery is the number of turns from one snapshot to the next. Each holds
// the whole conversation, so one for every turn would make the journal of a long
// run grow with the square of its length. Changing the number breaks the runs in
// progress, since a snapshot is a journaled call.
const snapshotEvery = 5

// snapshot is all that the loop needs to go on after the tools of a turn.
type snapshot struct {
	State    core.State          `json:"state"`
	Results  core.ToolResults    `json:"results"`            // the input that State gets next
	Messages []provider.Message  `json:"messages,omitempty"` // the transcript, if it is not State.Messages
	Stop     provider.StopReason `json:"stop"`
	Asked    []string            `json:"asked,omitempty"`
}

// worker takes one run from start to end, on one worker.
type worker struct {
	deps   Deps
	tools  *toolRunner
	events *events
	asked  map[string]bool // the approvals that were waited for
}

func (w *worker) run(ctx durable.Context, in Input) (*Result, error) {
	cfg := in.Config
	cfg.Tools = w.deps.Tools.Specs()
	var (
		state core.State
		input core.Input = core.Start{Prompt: in.Prompt}
		res   Result
		// With compaction, the conversation can lose what the transcript keeps.
		differs = cfg.CompactAt > 0
	)
	s, found, err := durable.LatestSnapshot[snapshot](ctx)
	if err != nil {
		return nil, err
	}
	if found {
		state, input, res.Messages, res.Stop = s.State, s.Results, s.Messages, s.Stop
		if !differs {
			res.Messages = slices.Clone(state.Messages)
		}
		for _, name := range s.Asked {
			w.asked[name] = true
		}
	}
	for {
		next, effect, err := core.Next(cfg, state, input)
		if err != nil {
			return nil, err
		}
		state = next
		res.Messages = appendNew(res.Messages, input, state)

		switch effect := effect.(type) {
		case core.CallModel:
			result, err := w.callModel(ctx, effect.Request)
			if err != nil {
				return nil, fmt.Errorf("model call %d: %w", state.Turn+1, err)
			}
			res.Stop = result.Stop
			input = result
		case core.RunTools:
			results, err := w.runTools(ctx, effect.Calls)
			if err != nil {
				return nil, fmt.Errorf("tools of turn %d: %w", state.Turn, err)
			}
			answer := core.ToolResults{Results: results}
			input = answer
			if state.Turn%snapshotEvery == 0 {
				s := snapshot{State: state, Results: answer, Stop: res.Stop, Asked: slices.Sorted(maps.Keys(w.asked))}
				if differs {
					s.Messages = res.Messages
				}
				if err := durable.Snapshot(ctx, s); err != nil {
					return nil, err
				}
			}
		case core.Compact:
			result, err := w.compact(ctx, effect.Request)
			if err != nil {
				return nil, fmt.Errorf("summarizing after turn %d: %w", state.Turn, err)
			}
			input = result
		case core.Done:
			res.Final, res.Reason, res.Usage = effect.Final, effect.Reason, state.Usage
			return &res, nil
		default:
			return nil, fmt.Errorf("cannot carry out %T", effect)
		}
	}
}

// oneAttempt is for steps that do their own retries or must not have any.
var oneAttempt = durable.WithRetry(durable.RetryPolicy{MaxAttempts: 1})

func (w *worker) callModel(ctx durable.Context, req provider.Request) (core.ModelResult, error) {
	replayed := true
	result, err := durable.Step(ctx, "model", func(ctx context.Context) (core.ModelResult, error) {
		replayed = false
		reply, wasted, err := w.stream(ctx, req, w.events)
		return core.ModelResult{Message: reply.Message, Usage: reply.Usage, Stop: reply.Stop, Wasted: wasted}, err
	}, oneAttempt, durable.WithInput(req))
	if err != nil {
		return core.ModelResult{}, err
	}
	if replayed {
		for _, p := range result.Message.Parts {
			if text, ok := p.(provider.Text); ok {
				w.events.replayed(agent.TextDelta(text))
			}
		}
	}
	return result, nil
}

func (w *worker) compact(ctx durable.Context, req provider.Request) (core.Compacted, error) {
	replayed := true
	result, err := durable.Step(ctx, "compact", func(ctx context.Context) (core.Compacted, error) {
		replayed = false
		// The summary is not part of the answer, so its text is not reported as
		// if it were.
		reply, wasted, err := w.stream(ctx, req, nil)
		return core.Compacted{Summary: summaryText(reply), Usage: reply.Usage.Add(wasted)}, err
	}, oneAttempt, durable.WithInput(req))
	if err != nil {
		return core.Compacted{}, err
	}
	w.events.send(agent.Compaction{Summary: result.Summary}, replayed)
	return result, nil
}

// runTools gives each call one result, in the order of the calls.
func (w *worker) runTools(ctx durable.Context, calls []provider.ToolCall) ([]provider.ToolResult, error) {
	type started struct {
		index    int
		future   durable.Future[provider.ToolResult]
		replayed *bool // only to be read once the future is done
	}
	results := make([]provider.ToolResult, len(calls))
	step := func(call provider.ToolCall, a approval) (string, func(context.Context) (provider.ToolResult, error), *bool) {
		replayed := true
		return stepName(call), func(ctx context.Context) (provider.ToolResult, error) {
			replayed = false
			if !a.Approved {
				result := rejected(call, a)
				w.events.live(agent.ToolStart{Call: call})
				w.events.live(agent.ToolEnd{Call: call, Result: result})
				return result, nil
			}
			return w.tools.call(ctx, call)
		}, &replayed
	}
	finish := func(i int, result provider.ToolResult, replayed bool) {
		results[i] = result
		if replayed {
			w.events.replayed(agent.ToolStart{Call: calls[i]})
			w.events.replayed(agent.ToolEnd{Call: calls[i], Result: result})
		}
	}

	var (
		safe  []started
		later []int
	)
	gated := func(call provider.ToolCall) bool {
		return w.deps.RequireApproval != nil && w.deps.RequireApproval(call)
	}
	for i, call := range calls {
		if w.tools.exclusive(call) || gated(call) {
			later = append(later, i)
			continue
		}
		name, fn, replayed := step(call, approval{Approved: true})
		safe = append(safe, started{i, durable.Go(ctx, name, fn, oneAttempt, durable.WithInput(call)), replayed})
	}
	for _, s := range safe {
		result, err := s.future.Wait(ctx)
		if err != nil {
			return nil, err
		}
		finish(s.index, result, *s.replayed)
	}
	for _, i := range later {
		a := approval{Approved: true}
		if gated(calls[i]) {
			a = w.approve(ctx, calls[i])
		}
		name, fn, replayed := step(calls[i], a)
		result, err := durable.Step(ctx, name, fn, oneAttempt, durable.WithInput(calls[i]))
		if err != nil {
			return nil, err
		}
		finish(i, result, *replayed)
	}
	return results, nil
}

func stepName(call provider.ToolCall) string { return cleanName("tool:" + call.Name + ":" + call.ID) }

// stream makes a model call, repeating it while that may help. It also returns
// what the failed attempts used.
func (w *worker) stream(
	ctx context.Context, req provider.Request, ev *events,
) (reply provider.Reply, wasted provider.Usage, err error) {
	reply, err = retry.Do(ctx, w.deps.Retry, retry.RealClock{},
		func(f retry.Failure) { w.events.live(agent.Retry(f)) },
		func() (provider.Reply, error) {
			reply, err := collect(ctx, w.deps.Provider, req, ev)
			if err != nil {
				wasted = wasted.Add(reply.Usage)
			}
			return reply, err
		})
	return reply, wasted, err
}

func collect(ctx context.Context, p provider.Provider, req provider.Request, ev *events) (provider.Reply, error) {
	s, err := p.Stream(ctx, req)
	if err != nil {
		return provider.Reply{}, err
	}
	defer func() { _ = s.Close() }()
	return provider.Collect(observedStream{s, ev})
}

// The functions below do what their counterparts in harness's agent package do,
// which are not exported. TestAgentMatchesInMemory compares the two.

// appendNew adds to the transcript what the last step added to the conversation:
// the reply that went in, and the user message that core made. Compaction only
// changes older messages.
func appendNew(transcript []provider.Message, input core.Input, state core.State) []provider.Message {
	switch input := input.(type) {
	case core.ModelResult:
		transcript = append(transcript, input.Message)
	case core.Compacted:
		return transcript
	}
	if last := state.Messages[len(state.Messages)-1]; last.Role == provider.RoleUser {
		transcript = append(transcript, last)
	}
	return transcript
}

// summaryText returns the text of a summary, or nothing if it was cut off.
func summaryText(r provider.Reply) string {
	if r.Stop == provider.StopMaxTokens {
		return ""
	}
	var text strings.Builder
	for _, p := range r.Message.Parts {
		if t, ok := p.(provider.Text); ok {
			text.WriteString(t.Text)
		}
	}
	return strings.TrimSpace(text.String())
}
