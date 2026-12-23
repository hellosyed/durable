package durable

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/syedshariq-a/durable/store"
)

var (
	// ErrRunNotFound means no run has that id.
	ErrRunNotFound = store.ErrRunNotFound
	// ErrCancelled is what Result returns for a run that was cancelled.
	ErrCancelled = store.ErrCancelled
	// ErrRunEnded means the run can't be cancelled, because it completed or failed.
	ErrRunEnded = store.ErrRunEnded
	// ErrSignalTaken means the run already got another payload under that name.
	ErrSignalTaken = store.ErrSignalTaken
	// ErrUnknownWorkflow means the engine has no workflow with that name.
	ErrUnknownWorkflow = errors.New("workflow is not registered")
)

// StepError is what a workflow gets when a step has used up its attempts.
//
// The first run and every replay get the same StepError, built from what the
// journal holds. That is why it carries the text of the step's error and not the
// error itself: errors.Is on the original would hold before a crash and not
// after it. To branch on why a step failed, return the reason as its result.
type StepError struct {
	Name     string `json:"name"`
	Seq      int64  `json:"seq"`
	Attempts int    `json:"attempts"`
	Message  string `json:"message"` // from the last attempt
}

func (e *StepError) Error() string {
	return fmt.Sprintf("step %q (seq %d) failed after %d attempt(s): %s", e.Name, e.Seq, e.Attempts, e.Message)
}

// NonDeterminismError means the workflow made a different call from the one in
// the journal, because its code changed or is not deterministic. The run fails,
// since going on could hand one step the result of another.
type NonDeterminismError struct {
	Seq      int64  `json:"seq"`
	Expected string `json:"expected"` // the call in the journal
	Got      string `json:"got"`      // the call the workflow made
}

func (e *NonDeterminismError) Error() string {
	return fmt.Sprintf("non-deterministic workflow at seq %d: journal has %s, workflow made %s",
		e.Seq, e.Expected, e.Got)
}

// RunError is what Result returns for a run that failed. When a StepError or a
// NonDeterminismError caused the failure, errors.As finds it, in any process.
type RunError struct {
	RunID   string
	Message string
	cause   error
}

func (e *RunError) Error() string { return fmt.Sprintf("run %s failed: %s", e.RunID, e.Message) }

// Unwrap returns the typed error behind the failure, or nil.
func (e *RunError) Unwrap() error { return e.cause }

// savedError is how a run's error is written to the store.
type savedError struct {
	Message        string               `json:"message"`
	Step           *StepError           `json:"step,omitempty"`
	NonDeterminism *NonDeterminismError `json:"non_determinism,omitempty"`
}

func encodeRunError(err error) string {
	s := savedError{Message: err.Error()}
	if !errors.As(err, &s.NonDeterminism) {
		errors.As(err, &s.Step)
	}
	return mustJSON(s)
}

func decodeRunError(runID, text string) *RunError {
	var s savedError
	if err := json.Unmarshal([]byte(text), &s); err != nil {
		return &RunError{RunID: runID, Message: text}
	}
	e := &RunError{RunID: runID, Message: s.Message}
	switch {
	case s.NonDeterminism != nil:
		e.cause = s.NonDeterminism
	case s.Step != nil:
		e.cause = s.Step
	}
	return e
}

// mustJSON encodes the package's own error types, which always encode.
func mustJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("durable: encode %T: %v", v, err))
	}
	return string(b)
}
