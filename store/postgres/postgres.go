// Package postgres is the store for workers on several machines. Its tables are
// in a schema of their own, named durable.
package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/syedshariq-a/durable/store"
)

//go:embed schema.sql
var schema string

const (
	schemaVersion = 3
	// migrationLock keeps two workers from creating the tables at the same time.
	// The number only has to differ from other users of advisory locks.
	migrationLock = 0x64757261626c65 // "durable"

	uniqueViolation     = "23505"
	foreignKeyViolation = "23503"
)

// Store is a store.Store in a Postgres database.
type Store struct {
	pool     *pgxpool.Pool
	now      func() *time.Time
	existing bool
}

var _ store.Store = (*Store)(nil)

// Option configures Open.
type Option func(*Store)

// WithClock sets the clock that leases are measured with, for tests. The default
// is the clock of the database, so that the clocks of the workers need not agree.
func WithClock(now func() time.Time) Option {
	return func(s *Store) {
		s.now = func() *time.Time { t := now(); return &t }
	}
}

// WithoutMigration makes Open fail if durable's tables are not there, instead of
// creating them. It is for tools that only look.
func WithoutMigration() Option { return func(s *Store) { s.existing = true } }

// Open connects to a database, given as a URL or a keyword string, and creates
// durable's tables if they are not there. The settings that pgxpool.ParseConfig
// documents, such as pool_max_conns, can be part of the string.
//
// A saved journal entry is only as safe as the server's synchronous_commit
// setting makes it. Leave it on.
func Open(ctx context.Context, connString string, opts ...Option) (*Store, error) {
	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		return nil, fmt.Errorf("postgres: open: %w", err)
	}
	s := &Store{pool: pool, now: func() *time.Time { return nil }}
	for _, o := range opts {
		o(s)
	}
	if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return s.migrate(ctx, tx) }); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres: open: %w", err)
	}
	return s, nil
}

// Close closes the connections.
func (s *Store) Close() error {
	s.pool.Close()
	return nil
}

func (s *Store) migrate(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", int64(migrationLock)); err != nil {
		return err
	}
	var exists bool
	if err := tx.QueryRow(ctx, "SELECT to_regclass('durable.schema_version') IS NOT NULL").Scan(&exists); err != nil {
		return err
	}
	if exists {
		var v int
		if err := tx.QueryRow(ctx, "SELECT version FROM durable.schema_version").Scan(&v); err != nil {
			return err
		}
		if v != schemaVersion {
			return fmt.Errorf("schema version is %d, this build needs %d", v, schemaVersion)
		}
		return nil
	}
	if s.existing {
		return errors.New("the database has no durable tables")
	}
	_, err := tx.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS durable;"+schema+fmt.Sprintf(`
		CREATE TABLE durable.schema_version (version INTEGER NOT NULL);
		INSERT INTO durable.schema_version VALUES (%d);`, schemaVersion))
	return err
}

// The queries take the time as a parameter that is NULL unless a test sets the
// clock, and then use the database's.

// CreateRun implements store.Store.
func (s *Store) CreateRun(ctx context.Context, r store.Run) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO durable.runs (id, workflow, status, input, code_version, created_at, updated_at)
		SELECT $1, $2, 'pending', $3, $4, t, t FROM (SELECT COALESCE($5::timestamptz, now()) AS t)
		ON CONFLICT (id) DO NOTHING`,
		r.ID, r.Workflow, r.Input, r.CodeVersion, s.now())
	if err != nil {
		return fmt.Errorf("postgres: create run %s: %w", r.ID, err)
	}
	return nil
}

const runColumns = `runs.id, workflow, status, input, output, error, worker, epoch,
	lease_until, wake_at, wait_signal, code_version, created_at, updated_at`

func scanRun(row pgx.Row) (*store.Run, error) {
	var (
		r                store.Run
		errMsg, worker   *string
		signal           *string
		leaseUntil, wake *time.Time
	)
	err := row.Scan(&r.ID, &r.Workflow, &r.Status, &r.Input, &r.Output, &errMsg, &worker, &r.Epoch,
		&leaseUntil, &wake, &signal, &r.CodeVersion, &r.CreatedAt, &r.UpdatedAt)
	if err != nil {
		return nil, err
	}
	r.Error, r.Worker, r.WaitSignal = orZero(errMsg), orZero(worker), orZero(signal)
	r.LeaseUntil, r.WakeAt = orZero(leaseUntil).UTC(), orZero(wake).UTC()
	r.CreatedAt, r.UpdatedAt = r.CreatedAt.UTC(), r.UpdatedAt.UTC()
	return &r, nil
}

// GetRun implements store.Store.
func (s *Store) GetRun(ctx context.Context, runID string) (*store.Run, error) {
	r, err := scanRun(s.pool.QueryRow(ctx, "SELECT "+runColumns+" FROM durable.runs WHERE id = $1", runID))
	if errors.Is(err, pgx.ErrNoRows) {
		err = store.ErrRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("postgres: get run %s: %w", runID, err)
	}
	return r, nil
}

// ListRuns implements store.Store.
func (s *Store) ListRuns(ctx context.Context, limit int) ([]store.Run, error) {
	columns := strings.Replace(runColumns, "input, output", "NULL::bytea, NULL::bytea", 1)
	// Query reports its error through CollectRows.
	rows, _ := s.pool.Query(ctx,
		"SELECT "+columns+" FROM durable.runs ORDER BY created_at DESC, id DESC LIMIT $1", limit)
	runs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (store.Run, error) {
		r, err := scanRun(row)
		return orZero(r), err
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: list runs: %w", err)
	}
	return runs, nil
}

// Claim implements store.Store. It takes the oldest run that will do and that no
// other transaction is changing, so workers don't wait for each other.
func (s *Store) Claim(ctx context.Context, c store.Claimant, lease time.Duration) (*store.Run, error) {
	r, err := scanRun(s.pool.QueryRow(ctx, `
		WITH clock AS (SELECT COALESCE($1::timestamptz, now()) AS t),
		next AS MATERIALIZED (
			SELECT id FROM durable.runs
			WHERE status IN ('pending', 'running', 'waiting') AND (
					status = 'pending'
					OR status = 'running' AND lease_until <= (SELECT t FROM clock)
					OR status = 'waiting' AND (wake_at <= (SELECT t FROM clock) OR EXISTS (
						SELECT 1 FROM durable.signals WHERE run_id = runs.id AND name = runs.wait_signal)))
				AND workflow = ANY($2)
				AND (epoch = 0 OR code_version = $3 OR code_version = ANY($4))
			ORDER BY created_at, id
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE durable.runs
		SET status = 'running', worker = $5, epoch = epoch + 1, updated_at = t,
			lease_until = t + $6::interval, wait_signal = NULL,
			code_version = CASE WHEN epoch = 0 THEN $3 ELSE code_version END
		FROM next, clock
		WHERE runs.id = next.id
		RETURNING `+runColumns,
		s.now(), c.Workflows, c.Version, c.Accepts, c.Worker, lease))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil //nolint:nilnil // The interface defines nil as "nothing to do".
	}
	if err != nil {
		return nil, fmt.Errorf("postgres: claim: %w", err)
	}
	return r, nil
}

// Check implements store.Store.
func (s *Store) Check(ctx context.Context, runID string, epoch int64) error {
	if err := s.owned(ctx, runID, epoch); err != nil {
		return fmt.Errorf("postgres: check run %s: %w", runID, err)
	}
	return nil
}

func (s *Store) owned(ctx context.Context, runID string, epoch int64) error {
	var status store.Status
	err := s.pool.QueryRow(ctx, "SELECT status FROM durable.runs WHERE id = $1 AND epoch = $2", runID, epoch).Scan(&status)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return store.ErrStaleEpoch
	case err != nil:
		return err
	case status == store.StatusCancelled:
		return store.ErrCancelled
	case status != store.StatusRunning:
		return store.ErrStaleEpoch
	}
	return nil
}

// Heartbeat implements store.Store.
func (s *Store) Heartbeat(ctx context.Context, runID string, epoch int64, lease time.Duration) error {
	err := s.fenced(ctx, runID, epoch, `
		UPDATE durable.runs SET updated_at = t, lease_until = t + $2::interval
		FROM (SELECT COALESCE($1::timestamptz, now()) AS t)
		WHERE id = $3 AND epoch = $4 AND status = 'running'`,
		s.now(), lease, runID, epoch)
	if err != nil {
		return fmt.Errorf("postgres: heartbeat run %s: %w", runID, err)
	}
	return nil
}

// Append implements store.Store.
//
// The lock on the run is what makes the epoch check hold. Without it, a claim
// could commit after this statement read the epoch and before its row is there,
// and the new worker would load a journal that then changes. Several appends can
// share the lock, but a claim can't be made while one holds it. If a claim came
// first, FOR SHARE waits for it and checks the epoch again.
func (s *Store) Append(ctx context.Context, runID string, epoch int64, e store.Entry) error {
	err := s.fenced(ctx, runID, epoch, `
		INSERT INTO durable.journal
			(run_id, seq, kind, name, input_hash, output, blob_hash, error, epoch, completed_at)
		SELECT id, $3, $4, $5, $6, $7, $8, $9, epoch, $10 FROM durable.runs
		WHERE id = $1 AND epoch = $2
		FOR SHARE`,
		runID, epoch, e.Seq, e.Kind, e.Name, e.InputHash, e.Output, e.BlobHash, orNull(e.Error), e.CompletedAt)
	if hasCode(err, uniqueViolation) {
		err = store.ErrSeqTaken
	}
	if err != nil {
		return fmt.Errorf("postgres: append run %s seq %d: %w", runID, e.Seq, err)
	}
	return nil
}

// Load implements store.Store.
func (s *Store) Load(ctx context.Context, runID string, after int64) ([]store.Entry, error) {
	return s.entries(ctx, runID, "seq > $2 ORDER BY seq", after)
}

// LatestSnapshot implements store.Store.
func (s *Store) LatestSnapshot(ctx context.Context, runID string) (*store.Entry, error) {
	entries, err := s.entries(ctx, runID, "kind = 'snapshot' ORDER BY seq DESC LIMIT 1")
	if err != nil || len(entries) == 0 {
		return nil, err
	}
	return &entries[0], nil
}

func (s *Store) entries(ctx context.Context, runID, where string, args ...any) ([]store.Entry, error) {
	// Query reports its error through CollectRows.
	rows, _ := s.pool.Query(ctx, `
		SELECT seq, kind, name, input_hash, output, blob_hash, error, epoch, completed_at
		FROM durable.journal WHERE run_id = $1 AND `+where, append([]any{runID}, args...)...)
	entries, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (store.Entry, error) {
		var (
			e      store.Entry
			errMsg *string
		)
		err := row.Scan(&e.Seq, &e.Kind, &e.Name, &e.InputHash, &e.Output, &e.BlobHash, &errMsg, &e.Epoch, &e.CompletedAt)
		e.Error, e.CompletedAt = orZero(errMsg), e.CompletedAt.UTC()
		return e, err
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: load run %s: %w", runID, err)
	}
	return entries, nil
}

// SetStatus implements store.Store.
func (s *Store) SetStatus(
	ctx context.Context, runID string, epoch int64, status store.Status, out []byte, errMsg string,
) error {
	err := s.fenced(ctx, runID, epoch, `
		UPDATE durable.runs SET status = $1, output = $2, error = $3, updated_at = COALESCE($4::timestamptz, now()),
			worker = NULL, lease_until = NULL
		WHERE id = $5 AND epoch = $6 AND status = 'running'`,
		string(status), out, orNull(errMsg), s.now(), runID, epoch)
	if err != nil {
		return fmt.Errorf("postgres: set run %s to %s: %w", runID, status, err)
	}
	return nil
}

// Suspend implements store.Store.
func (s *Store) Suspend(ctx context.Context, runID string, epoch int64, w store.Wait) error {
	var wake *time.Time
	if !w.Until.IsZero() {
		wake = &w.Until
	}
	err := s.fenced(ctx, runID, epoch, `
		UPDATE durable.runs SET status = 'waiting', wake_at = $1, wait_signal = $2,
			updated_at = COALESCE($3::timestamptz, now()), worker = NULL, lease_until = NULL
		WHERE id = $4 AND epoch = $5 AND status = 'running'`,
		wake, orNull(w.Signal), s.now(), runID, epoch)
	if err != nil {
		return fmt.Errorf("postgres: suspend run %s: %w", runID, err)
	}
	return nil
}

// CancelRun implements store.Store.
func (s *Store) CancelRun(ctx context.Context, runID string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE durable.runs SET status = 'cancelled', updated_at = COALESCE($1::timestamptz, now()),
			worker = NULL, lease_until = NULL
		WHERE id = $2 AND status IN ('pending', 'running', 'waiting')`, s.now(), runID)
	if err != nil {
		return fmt.Errorf("postgres: cancel run %s: %w", runID, err)
	}
	if tag.RowsAffected() > 0 {
		return nil
	}
	r, err := s.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	if r.Status != store.StatusCancelled {
		return fmt.Errorf("postgres: cancel run %s: %w", runID, store.ErrRunEnded)
	}
	return nil
}

// GetSignal implements store.Store.
func (s *Store) GetSignal(ctx context.Context, runID, name string) (payload []byte, ok bool, err error) {
	err = s.pool.QueryRow(ctx,
		"SELECT payload FROM durable.signals WHERE run_id = $1 AND name = $2", runID, name).Scan(&payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("postgres: get signal %q of run %s: %w", name, runID, err)
	}
	return payload, true, nil
}

// PutSignal implements store.Store.
func (s *Store) PutSignal(ctx context.Context, runID, name string, payload []byte) error {
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO durable.signals (run_id, name, payload, received_at)
		VALUES ($1, $2, $3, COALESCE($4::timestamptz, now()))
		ON CONFLICT (run_id, name) DO NOTHING`,
		runID, name, payload, s.now())
	if hasCode(err, foreignKeyViolation) {
		err = store.ErrRunNotFound
	}
	if err != nil {
		return fmt.Errorf("postgres: signal run %s: %w", runID, err)
	}
	if tag.RowsAffected() > 0 {
		return nil
	}
	// Signals never change, so this can be read afterwards.
	old, _, err := s.GetSignal(ctx, runID, name)
	if err == nil && !bytes.Equal(old, payload) {
		err = fmt.Errorf("postgres: signal run %s: %q: %w", runID, name, store.ErrSignalTaken)
	}
	return err
}

// PutBlob implements store.Store.
func (s *Store) PutBlob(ctx context.Context, data []byte) ([]byte, error) {
	if data == nil {
		data = []byte{} // A nil slice would be stored as NULL.
	}
	hash := sha256.Sum256(data)
	_, err := s.pool.Exec(ctx,
		"INSERT INTO durable.blobs (hash, data) VALUES ($1, $2) ON CONFLICT (hash) DO NOTHING", hash[:], data)
	if err != nil {
		return nil, fmt.Errorf("postgres: put blob: %w", err)
	}
	return hash[:], nil
}

// GetBlob implements store.Store.
func (s *Store) GetBlob(ctx context.Context, hash []byte) ([]byte, error) {
	var data []byte
	if err := s.pool.QueryRow(ctx, "SELECT data FROM durable.blobs WHERE hash = $1", hash).Scan(&data); err != nil {
		return nil, fmt.Errorf("postgres: get blob %x: %w", hash, err)
	}
	return data, nil
}

// fenced runs a statement that matches a row only while the caller's epoch is
// the current one, and says why if it matches none.
func (s *Store) fenced(ctx context.Context, runID string, epoch int64, query string, args ...any) error {
	tag, err := s.pool.Exec(ctx, query, args...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() > 0 {
		return nil
	}
	if err := s.owned(ctx, runID, epoch); err != nil {
		return err
	}
	return store.ErrStaleEpoch
}

func hasCode(err error, code string) bool {
	e, ok := errors.AsType[*pgconn.PgError](err)
	return ok && e.Code == code
}

func orNull(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func orZero[T any](p *T) T {
	var zero T
	if p == nil {
		return zero
	}
	return *p
}
