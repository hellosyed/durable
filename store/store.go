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
	WakeAt      time.Time // zero when no timer is set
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

// Claimant is a worker that asks for a run, and what it can work on.
type Claimant struct {
	Worker    string
	Workflows []string // the workflows it has
	Version   string   // the version of its code
	Accepts   []string // other versions whose runs it can continue
}

// Store saves runs and their journals. Each method is atomic, and has reached
// stable storage by the time it returns without an error.
type Store interface {
	// CreateRun saves a new pending run. It does nothing if the id exists.
	CreateRun(ctx context.Context, r Run) error
	// GetRun returns the run, or ErrRunNotFound.
	GetRun(ctx context.Context, runID string) (*Run, error)
	// Claim gives one run to the worker, with a new epoch. The run is pending, or
	// running under a lease that has expired. It returns nil if there is none.
	//
	// The worker must have the run's workflow. A run that has been claimed before
	// also needs a code version the worker takes. One that has not can go to any
	// version, and is that version's from then on.
	Claim(ctx context.Context, c Claimant, lease time.Duration) (*Run, error)
	// Heartbeat extends the lease, or returns ErrStaleEpoch.
	Heartbeat(ctx context.Context, runID string, epoch int64, lease time.Duration) error
	// Append adds an entry to the journal. It returns ErrStaleEpoch if the
	// epoch is not the run's current one, and ErrSeqTaken if the seq is used.
	Append(ctx context.Context, runID string, epoch int64, e Entry) error
	// Load returns the journal in seq order.
	Load(ctx context.Context, runID string) ([]Entry, error)
	// SetStatus moves the run to a status, or returns ErrStaleEpoch. Any status
	// but running gives up the lease.
	SetStatus(ctx context.Context, runID string, epoch int64, s Status, out []byte, errMsg string) error
	// PutSignal saves a signal for a run. The first one with a name wins.
	PutSignal(ctx context.Context, runID, name string, payload []byte) error
	// PutBlob saves data under its SHA-256 hash and returns the hash.
	PutBlob(ctx context.Context, data []byte) (hash []byte, err error)
	// GetBlob returns the data saved under the hash.
	GetBlob(ctx context.Context, hash []byte) ([]byte, error)
}
