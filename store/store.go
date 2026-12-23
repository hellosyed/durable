// Package store defines what the engine needs from a database: the types it
// saves, the errors it reacts to and the Store interface itself.
package store

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrStaleEpoch means another worker has claimed the run since the caller
	// did. The caller no longer owns the run and must stop working on it.
	ErrStaleEpoch = errors.New("stale epoch: run was claimed by another worker")
	// ErrSeqTaken means the journal already has an entry at that seq.
	ErrSeqTaken = errors.New("journal seq already taken")
	// ErrCancelled means the run was cancelled.
	ErrCancelled = errors.New("run was cancelled")
	// ErrRunEnded means the run had already completed or failed.
	ErrRunEnded = errors.New("run has already ended")
	// ErrSignalTaken means the run already has a signal with that name and
	// another payload.
	ErrSignalTaken = errors.New("signal was already sent with another payload")
	// ErrRunNotFound means no run has that id.
	ErrRunNotFound = errors.New("run not found")
)

// Status is where a run is in its life.
type Status string

// The statuses a run can have.
const (
	StatusPending   Status = "pending"
	StatusRunning   Status = "running"
	StatusWaiting   Status = "waiting"
	StatusCompleted Status = "completed"
	StatusFailed    Status = "failed"
	StatusCancelled Status = "cancelled"
)

// Terminal reports whether a run with this status is over.
func (s Status) Terminal() bool {
	return s == StatusCompleted || s == StatusFailed || s == StatusCancelled
}

// Kind says which journaled call wrote an entry.
type Kind string

// The kinds of journal entry.
const (
	KindStep     Kind = "step"
	KindNow      Kind = "now"
	KindSleep    Kind = "sleep"
	KindAwait    Kind = "await"
	KindSnapshot Kind = "snapshot"
)

// Run is one execution of a workflow.
type Run struct {
	ID          string
	Workflow    string
	Status      Status
	Input       []byte
	Output      []byte
	Error       string
	Worker      string
	Epoch       int64
	LeaseUntil  time.Time // zero when no worker holds the run
	WakeAt      time.Time // when it wakes up; has passed if the run is claimed
	WaitSignal  string    // the signal it waits for, if any
	CodeVersion string    // of the worker that first claimed the run, or of its creator until then
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// Entry is one journaled call. Entries are never changed once written.
type Entry struct {
	Seq         int64
	Kind        Kind
	Name        string
	InputHash   []byte
	Output      []byte
	BlobHash    []byte
	Error       string
	Epoch       int64 // the epoch that wrote the entry; Append sets it
	CompletedAt time.Time
}

// Wait is what a suspended run waits for: a time or a signal.
type Wait struct {
	Until  time.Time // zero if it waits for a signal
	Signal string
}

// Claimant is a worker that asks for a run, and what it can work on.
type Claimant struct {
	Worker    string
	Workflows []string // the workflows it has
	Version   string   // the version of its code
	Accepts   []string // other versions whose runs it can continue
}

// Store saves runs and their journals. Each method is atomic. By the time it
// returns without an error, its changes survive a crash of the process, and a
// power cut as far as the database and the system's sync to disk allow.
type Store interface {
	// CreateRun saves a new pending run. It does nothing if the id exists.
	CreateRun(ctx context.Context, r Run) error
	// GetRun returns the run, or ErrRunNotFound.
	GetRun(ctx context.Context, runID string) (*Run, error)
	// ListRuns returns the newest runs, at most limit of them, without their input
	// and output.
	ListRuns(ctx context.Context, limit int) ([]Run, error)
	// Claim gives one run to the worker, with a new epoch. The run is pending,
	// running under a lease that has expired, or waiting for something that has
	// come. It returns nil if there is none.
	//
	// The worker must have the run's workflow. A run that has been claimed before
	// also needs a code version the worker takes. One that has not can go to any
	// version, and is that version's from then on.
	Claim(ctx context.Context, c Claimant, lease time.Duration) (*Run, error)
	// Check returns nil while the epoch's worker may work on the run. Otherwise it
	// returns ErrCancelled or ErrStaleEpoch, like the methods below.
	Check(ctx context.Context, runID string, epoch int64) error
	// Heartbeat extends the lease, or returns ErrStaleEpoch or ErrCancelled.
	Heartbeat(ctx context.Context, runID string, epoch int64, lease time.Duration) error
	// Append adds an entry to the journal. It returns ErrStaleEpoch if the
	// epoch is not the run's current one, and ErrSeqTaken if the seq is used. A
	// cancelled run still takes the entry of the step it was in.
	Append(ctx context.Context, runID string, epoch int64, e Entry) error
	// Load returns the entries after a seq, in seq order. The first seq is 1.
	Load(ctx context.Context, runID string, after int64) ([]Entry, error)
	// LatestSnapshot returns the last entry of KindSnapshot, or nil.
	LatestSnapshot(ctx context.Context, runID string) (*Entry, error)
	// SetStatus hands back or ends a running run, which gives up the lease. It
	// returns ErrStaleEpoch if the worker doesn't have the run any more, and
	// ErrCancelled if it was cancelled.
	SetStatus(ctx context.Context, runID string, epoch int64, s Status, out []byte, errMsg string) error
	// Suspend gives up a running run until what it waits for has come, which can
	// be before the call. It returns the same errors as SetStatus.
	Suspend(ctx context.Context, runID string, epoch int64, w Wait) error
	// CancelRun ends a run that has not ended, whoever has it. It returns
	// ErrRunEnded if the run completed or failed, and ErrRunNotFound.
	CancelRun(ctx context.Context, runID string) error
	// PutSignal saves a signal for a run. It does nothing if the run already has
	// it, and returns ErrSignalTaken if it has another payload under that name.
	PutSignal(ctx context.Context, runID, name string, payload []byte) error
	// GetSignal returns the payload of a signal, and whether there is one.
	GetSignal(ctx context.Context, runID, name string) (payload []byte, ok bool, err error)
	// PutBlob saves data under its SHA-256 hash and returns the hash.
	PutBlob(ctx context.Context, data []byte) (hash []byte, err error)
	// GetBlob returns the data saved under the hash.
	GetBlob(ctx context.Context, hash []byte) ([]byte, error)
}
