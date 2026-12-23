package agentrun

import (
	"context"
	"fmt"
	"strings"

	"github.com/syedshariq-a/harness/provider"

	"github.com/syedshariq-a/durable"
)

// approval is the payload of the signal that decides about a tool call.
type approval struct {
	Approved bool   `json:"approved"`
	Reason   string `json:"reason,omitempty"`
}

// ApprovalSignal returns the name of the signal that a tool call waits for. While
// it does, it is the run's WaitSignal in the store.
func ApprovalSignal(callID string) string { return cleanName("approve:" + callID) }

// Approve lets a tool call that waits for approval run. It fails with
// durable.ErrSignalTaken if the call was rejected before.
func Approve(ctx context.Context, e *durable.Engine, runID, callID string) error {
	return durable.Signal(ctx, e, runID, ApprovalSignal(callID), approval{Approved: true})
}

// Reject keeps a tool call from running. The model is told so, with the reason.
func Reject(ctx context.Context, e *durable.Engine, runID, callID, reason string) error {
	return durable.Signal(ctx, e, runID, ApprovalSignal(callID), approval{Reason: reason})
}

// approve waits until somebody has decided about the call.
func (w *worker) approve(ctx durable.Context, call provider.ToolCall) approval {
	// An id should be used once, but it comes from the model's side. An approval
	// must not count for a later call too, so that one gets another name.
	id := call.ID
	for n := 2; w.asked[ApprovalSignal(id)]; n++ {
		id = fmt.Sprintf("%s#%d", call.ID, n)
	}
	name := ApprovalSignal(id)
	w.asked[name] = true

	a, err := durable.Await[approval](ctx, name)
	if err != nil {
		return approval{Reason: "the decision could not be read"}
	}
	return a
}

// rejected is what the model gets to see of a call that was not approved.
func rejected(call provider.ToolCall, a approval) provider.ToolResult {
	text := "not run: the call was not approved"
	if a.Reason != "" {
		text += ": " + a.Reason
	}
	return provider.ToolResult{CallID: call.ID, Content: text, IsError: true}
}

// cleanName replaces what the name of a step or a signal can't hold. Names and
// ids of tool calls come from the model.
func cleanName(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "\uFFFD")
}
