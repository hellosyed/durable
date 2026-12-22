package agentrun

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/syedshariq-a/harness/agent"
	"github.com/syedshariq-a/harness/provider"
	"github.com/syedshariq-a/harness/tool"
)

const (
	// defaultToolTimeout applies to tools that set none, so that no tool can
	// hang a run.
	defaultToolTimeout = 2 * time.Minute
	// toolGrace is how long a tool may take to return after its context is
	// done. After that the run goes on without it.
	toolGrace = time.Second
)

// toolRunner makes the tool calls of one run. Its rules and messages are those
// of harness, so that the model sees the same either way, with one difference:
// a tool that fails because the worker is stopping has no result.
type toolRunner struct {
	tools     *tool.Registry
	outputCap int
	events    *events

	// Calls in progress. Between batches these count tools that did not stop
	// when told to and were left behind.
	safeRunning, exclusiveRunning atomic.Int32
}

// exclusive reports whether the call must not overlap with others.
func (r *toolRunner) exclusive(call provider.ToolCall) bool {
	t, ok := r.tools.Get(call.Name)
	return ok && t.Spec().Concurrency != tool.Safe
}

// call runs a tool. A failure of the tool is a result for the model to see. An
// error means ctx ended first; the call then has no result, and is made again
// when the run continues.
func (r *toolRunner) call(ctx context.Context, call provider.ToolCall) (provider.ToolResult, error) {
	r.events.live(agent.ToolStart{Call: call})
	res, err := r.try(ctx, call)
	if ctxErr := ctx.Err(); ctxErr != nil && (err != nil || res.IsError) {
		return provider.ToolResult{}, ctxErr
	}
	if err != nil {
		res = tool.Result{Content: err.Error(), IsError: true}
	}
	result := provider.ToolResult{CallID: call.ID, Content: limit(res.Content, r.outputCap), IsError: res.IsError}
	r.events.live(agent.ToolEnd{Call: call, Result: result})
	return result, nil
}

func (r *toolRunner) try(ctx context.Context, call provider.ToolCall) (tool.Result, error) {
	t, ok := r.tools.Get(call.Name)
	if !ok {
		return tool.Result{}, fmt.Errorf("unknown tool %q", call.Name)
	}
	if !json.Valid(call.Input) {
		return tool.Result{}, errors.New("invalid input: not valid JSON")
	}

	// A tool that was left behind may still be at work, so whatever must not
	// overlap with it cannot run. Waiting for it could take forever.
	running, blocked := &r.safeRunning, r.exclusiveRunning.Load() > 0
	if t.Spec().Concurrency != tool.Safe {
		running, blocked = &r.exclusiveRunning, blocked || r.safeRunning.Load() > 0
	}
	if blocked {
		return tool.Result{}, errors.New("not run: an earlier tool call did not stop in time and may still be running")
	}

	timeout := t.Spec().Timeout
	if timeout <= 0 {
		timeout = defaultToolTimeout
	}
	toolCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	type outcome struct {
		res tool.Result
		err error
	}
	done := make(chan outcome, 1) // so that a late tool does not block
	running.Add(1)
	go func() {
		// This stays if the tool ends its goroutine without returning.
		out := outcome{err: errors.New("the tool stopped without a result")}
		defer func() {
			if p := recover(); p != nil {
				out = outcome{err: fmt.Errorf("the tool panicked: %v", p)}
			}
			running.Add(-1)
			done <- out
		}()
		// The input belongs to the transcript, so the tool gets its own copy.
		out.res, out.err = t.Call(toolCtx, slices.Clone(call.Input))
	}()

	timedOut := fmt.Errorf("timed out after %v", timeout)
	select {
	case out := <-done:
		if errors.Is(out.err, context.DeadlineExceeded) && toolCtx.Err() != nil {
			return tool.Result{}, timedOut
		}
		return out.res, out.err
	case <-toolCtx.Done():
	}

	grace := time.NewTimer(toolGrace)
	defer grace.Stop()
	select {
	case out := <-done:
		if out.err == nil {
			return out.res, nil // It finished its work just in time.
		}
	case <-grace.C:
	}
	return tool.Result{}, timedOut
}

// limit cuts s to at most n bytes and notes how much is missing. It also
// replaces invalid UTF-8, which JSON can't carry.
func limit(s string, n int) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	n = max(n, 0)
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return fmt.Sprintf("%s\n[truncated: %d of %d bytes cut]", s[:n], len(s)-n, len(s))
}
