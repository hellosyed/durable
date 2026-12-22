// Package failpoint has named places where a test can make the process die, to
// check what a crash there leaves behind.
//
// Build with the failpoints tag and set DURABLE_FAILPOINT=name:count to exit
// with status 137, as after kill -9, the count-th time the process reaches the
// named point. Without the tag, Hit does nothing.
package failpoint

// EnvVar names the environment variable that picks the failpoint.
const EnvVar = "DURABLE_FAILPOINT"

// ExitCode is the status a process killed by SIGKILL is reported with.
const ExitCode = 137

// The failpoints in the engine.
const (
	// AfterClaim is after a worker claims a run, before it does anything.
	AfterClaim = "after-claim"
	// BeforeAppend is after a call has its result, before the journal does.
	BeforeAppend = "before-append"
	// AfterAppend is after the journal has the result, before the workflow does.
	AfterAppend = "after-append-before-return"
	// MidToolBatch is after the journal has the result of a step started by Go,
	// while others may still be running.
	MidToolBatch = "mid-tool-batch"
)
