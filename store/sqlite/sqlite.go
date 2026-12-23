// Package sqlite is the default store: one SQLite file in WAL mode, with a
// driver written in pure Go.
package sqlite

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"github.com/syedshariq-a/durable/store"
)

//go:embed schema.sql
var schema string

// schemaVersion is saved in the file's user_version.
const schemaVersion = 3

// Store is a store.Store in a SQLite file.
type Store struct {
	db  *sql.DB
	now func() time.Time
}

var _ store.Store = (*Store)(nil)

// Option configures Open.
type Option func(*Store)

// WithClock sets the clock that leases are measured with. The default is
// time.Now.
func WithClock(now func() time.Time) Option {
	return func(s *Store) { s.now = now }
}

// Open opens the database at path, creating it if needed.
func Open(ctx context.Context, path string, opts ...Option) (*Store, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("sqlite: %w", err)
	}
	// The pragmas are in the DSN so that every pooled connection gets them.
	// synchronous is FULL because in WAL mode NORMAL can lose the last commits
	// on power loss, and a journal entry must outlive the step it records.
	// Transactions take the write lock when they begin, since one that starts
	// as a read and is upgraded later can fail instead of waiting its turn.
	q := url.Values{
		"_busy_timeout": {"10000"},
		"_pragma":       {"journal_mode(WAL)", "synchronous(FULL)", "foreign_keys(1)"},
		"_txlock":       {"immediate"},
	}
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(abs), RawQuery: q.Encode()}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, fmt.Errorf("sqlite: open %s: %w", path, err)
	}
	s := &Store{db: db, now: time.Now}
	for _, o := range opts {
		o(s)
	}
	if err := s.migrate(ctx); err != nil {
		return nil, errors.Join(fmt.Errorf("sqlite: open %s: %w", path, err), db.Close())
	}
	return s, nil
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

func (s *Store) migrate(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var v int
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&v); err != nil {
		return err
	}
	switch v {
	case schemaVersion:
		return nil
	case 0:
		// The file is new, or it is not ours to add tables to.
		var objects int
		if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_schema").Scan(&objects); err != nil {
			return err
		}
		if objects > 0 {
			return errors.New("the file is another program's database")
		}
	default:
		return fmt.Errorf("schema version is %d, this build needs %d", v, schemaVersion)
	}
	if _, err := tx.ExecContext(ctx, schema); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", schemaVersion)); err != nil {
		return err
	}
	return tx.Commit()
}

// CreateRun implements store.Store.
func (s *Store) CreateRun(ctx context.Context, r store.Run) error {
	now := s.now().UnixMicro()
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO runs (id, workflow, status, input, code_version, created_at, updated_at)
		VALUES (?, ?, 'pending', ?, ?, ?, ?)
		ON CONFLICT (id) DO NOTHING`,
		r.ID, r.Workflow, r.Input, r.CodeVersion, now, now)
	if err != nil {
		return fmt.Errorf("sqlite: create run %s: %w", r.ID, err)
	}
	return nil
}

const runColumns = `id, workflow, status, input, output, error, worker, epoch,
	lease_until, wake_at, wait_signal, code_version, created_at, updated_at`

func scanRun(row interface{ Scan(dest ...any) error }) (*store.Run, error) {
	var (
		r                 store.Run
		errMsg, worker    sql.NullString
		signal            sql.NullString
		leaseUntil, wake  sql.NullInt64
		created, modified int64
	)
	err := row.Scan(&r.ID, &r.Workflow, &r.Status, &r.Input, &r.Output, &errMsg, &worker, &r.Epoch,
		&leaseUntil, &wake, &signal, &r.CodeVersion, &created, &modified)
	if err != nil {
		return nil, err
	}
	r.Error, r.Worker, r.WaitSignal = errMsg.String, worker.String, signal.String
	r.LeaseUntil, r.WakeAt = fromNull(leaseUntil), fromNull(wake)
	r.CreatedAt, r.UpdatedAt = fromMicro(created), fromMicro(modified)
	return &r, nil
}

// GetRun implements store.Store.
func (s *Store) GetRun(ctx context.Context, runID string) (*store.Run, error) {
	r, err := scanRun(s.db.QueryRowContext(ctx, "SELECT "+runColumns+" FROM runs WHERE id = ?", runID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("sqlite: get run %s: %w", runID, store.ErrRunNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("sqlite: get run %s: %w", runID, err)
	}
	return r, nil
}

// ListRuns implements store.Store.
func (s *Store) ListRuns(ctx context.Context, limit int) (_ []store.Run, err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("sqlite: list runs: %w", err)
		}
	}()
	columns := strings.Replace(runColumns, "input, output", "NULL, NULL", 1)
	//nolint:gosec // The columns are constants.
	rows, err := s.db.QueryContext(ctx,
		"SELECT "+columns+" FROM runs ORDER BY created_at DESC, id DESC LIMIT ?", limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var runs []store.Run
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		runs = append(runs, *r)
	}
	return runs, rows.Err()
}

// Claim implements store.Store. It takes the oldest run that will do.
func (s *Store) Claim(ctx context.Context, c store.Claimant, lease time.Duration) (*store.Run, error) {
	workflows, err := json.Marshal(append([]string{}, c.Workflows...))
	if err != nil {
		return nil, fmt.Errorf("sqlite: claim: %w", err)
	}
	versions, err := json.Marshal(append([]string{c.Version}, c.Accepts...))
	if err != nil {
		return nil, fmt.Errorf("sqlite: claim: %w", err)
	}
	now := s.now()
	r, err := scanRun(s.db.QueryRowContext(ctx, `
		UPDATE runs
		SET status = 'running', worker = ?1, epoch = epoch + 1, lease_until = ?2, updated_at = ?3,
			wait_signal = NULL,
			code_version = CASE WHEN epoch = 0 THEN ?4 ELSE code_version END
		WHERE id = (
			SELECT id FROM runs
			WHERE status IN ('pending', 'running', 'waiting') AND (
					status = 'pending'
					OR status = 'running' AND lease_until <= ?3
					OR status = 'waiting' AND (wake_at <= ?3 OR EXISTS (
						SELECT 1 FROM signals WHERE run_id = runs.id AND name = runs.wait_signal)))
				AND workflow IN (SELECT value FROM json_each(?5))
				AND (epoch = 0 OR code_version IN (SELECT value FROM json_each(?6)))
			ORDER BY created_at, id
			LIMIT 1
		)
		RETURNING `+runColumns,
		c.Worker, now.Add(lease).UnixMicro(), now.UnixMicro(), c.Version, string(workflows), string(versions)))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil //nolint:nilnil // The interface defines nil as "nothing to do".
	}
	if err != nil {
		return nil, fmt.Errorf("sqlite: claim: %w", err)
	}
	return r, nil
}

// Check implements store.Store.
func (s *Store) Check(ctx context.Context, runID string, epoch int64) error {
	if err := s.owned(ctx, runID, epoch); err != nil {
		return fmt.Errorf("sqlite: check run %s: %w", runID, err)
	}
	return nil
}

func (s *Store) owned(ctx context.Context, runID string, epoch int64) error {
	var status store.Status
	err := s.db.QueryRowContext(ctx, "SELECT status FROM runs WHERE id = ? AND epoch = ?", runID, epoch).Scan(&status)
	switch {
	case errors.Is(err, sql.ErrNoRows):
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
	now := s.now()
	err := s.fenced(ctx, runID, epoch, `UPDATE runs SET lease_until = ?, updated_at = ?
		WHERE id = ? AND epoch = ? AND status = 'running'`,
		now.Add(lease).UnixMicro(), now.UnixMicro(), runID, epoch)
	if err != nil {
		return fmt.Errorf("sqlite: heartbeat run %s: %w", runID, err)
	}
	return nil
}

// Append implements store.Store. The insert selects from runs, so the epoch
// check and the write are one statement and nothing can come between them.
func (s *Store) Append(ctx context.Context, runID string, epoch int64, e store.Entry) error {
	err := s.fenced(ctx, runID, epoch, `
		INSERT INTO journal (run_id, seq, kind, name, input_hash, output, blob_hash, error, epoch, completed_at)
		SELECT id, ?, ?, ?, ?, ?, ?, ?, epoch, ? FROM runs WHERE id = ? AND epoch = ?`,
		e.Seq, e.Kind, e.Name, e.InputHash, e.Output, e.BlobHash, nullString(e.Error),
		e.CompletedAt.UnixMicro(), runID, epoch)
	if hasCode(err, sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY) {
		err = store.ErrSeqTaken
	}
	if err != nil {
		return fmt.Errorf("sqlite: append run %s seq %d: %w", runID, e.Seq, err)
	}
	return nil
}

// Load implements store.Store.
func (s *Store) Load(ctx context.Context, runID string, after int64) ([]store.Entry, error) {
	return s.entries(ctx, runID, "seq > ? ORDER BY seq", after)
}

// LatestSnapshot implements store.Store.
func (s *Store) LatestSnapshot(ctx context.Context, runID string) (*store.Entry, error) {
	entries, err := s.entries(ctx, runID, "kind = 'snapshot' ORDER BY seq DESC LIMIT 1")
	if err != nil || len(entries) == 0 {
		return nil, err
	}
	return &entries[0], nil
}

func (s *Store) entries(ctx context.Context, runID, where string, args ...any) (_ []store.Entry, err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("sqlite: load run %s: %w", runID, err)
		}
	}()
	//nolint:gosec // The condition is one of the constants above.
	rows, err := s.db.QueryContext(ctx, `
		SELECT seq, kind, name, input_hash, output, blob_hash, error, epoch, completed_at
		FROM journal WHERE run_id = ? AND `+where, append([]any{runID}, args...)...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var entries []store.Entry
	for rows.Next() {
		var (
			e         store.Entry
			errMsg    sql.NullString
			completed int64
		)
		if err := rows.Scan(&e.Seq, &e.Kind, &e.Name, &e.InputHash, &e.Output, &e.BlobHash,
			&errMsg, &e.Epoch, &completed); err != nil {
			return nil, err
		}
		e.Error, e.CompletedAt = errMsg.String, fromMicro(completed)
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// SetStatus implements store.Store.
func (s *Store) SetStatus(
	ctx context.Context, runID string, epoch int64, status store.Status, out []byte, errMsg string,
) error {
	err := s.fenced(ctx, runID, epoch, `
		UPDATE runs SET status = ?, output = ?, error = ?, updated_at = ?, worker = NULL, lease_until = NULL
		WHERE id = ? AND epoch = ? AND status = 'running'`,
		status, out, nullString(errMsg), s.now().UnixMicro(), runID, epoch)
	if err != nil {
		return fmt.Errorf("sqlite: set run %s to %s: %w", runID, status, err)
	}
	return nil
}

// Suspend implements store.Store.
func (s *Store) Suspend(ctx context.Context, runID string, epoch int64, w store.Wait) error {
	wake := sql.NullInt64{Int64: w.Until.UnixMicro(), Valid: !w.Until.IsZero()}
	err := s.fenced(ctx, runID, epoch, `
		UPDATE runs SET status = 'waiting', wake_at = ?, wait_signal = ?, updated_at = ?,
			worker = NULL, lease_until = NULL
		WHERE id = ? AND epoch = ? AND status = 'running'`,
		wake, nullString(w.Signal), s.now().UnixMicro(), runID, epoch)
	if err != nil {
		return fmt.Errorf("sqlite: suspend run %s: %w", runID, err)
	}
	return nil
}

// CancelRun implements store.Store.
func (s *Store) CancelRun(ctx context.Context, runID string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE runs SET status = 'cancelled', updated_at = ?, worker = NULL, lease_until = NULL
		WHERE id = ? AND status IN ('pending', 'running', 'waiting')`, s.now().UnixMicro(), runID)
	if err != nil {
		return fmt.Errorf("sqlite: cancel run %s: %w", runID, err)
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return err
	}
	r, err := s.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	if r.Status != store.StatusCancelled {
		return fmt.Errorf("sqlite: cancel run %s: %w", runID, store.ErrRunEnded)
	}
	return nil
}

// GetSignal implements store.Store.
func (s *Store) GetSignal(ctx context.Context, runID, name string) (payload []byte, ok bool, err error) {
	err = s.db.QueryRowContext(ctx,
		"SELECT payload FROM signals WHERE run_id = ? AND name = ?", runID, name).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("sqlite: get signal %q of run %s: %w", name, runID, err)
	}
	return payload, true, nil
}

// PutSignal implements store.Store.
func (s *Store) PutSignal(ctx context.Context, runID, name string, payload []byte) error {
	res, err := s.db.ExecContext(ctx, `
		INSERT INTO signals (run_id, name, payload, received_at) VALUES (?, ?, ?, ?)
		ON CONFLICT (run_id, name) DO NOTHING`,
		runID, name, payload, s.now().UnixMicro())
	if hasCode(err, sqlite3.SQLITE_CONSTRAINT_FOREIGNKEY) {
		err = store.ErrRunNotFound
	}
	if err != nil {
		return fmt.Errorf("sqlite: signal run %s: %w", runID, err)
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return err
	}
	// Signals never change, so this can be read afterwards.
	old, _, err := s.GetSignal(ctx, runID, name)
	if err == nil && !bytes.Equal(old, payload) {
		err = fmt.Errorf("sqlite: signal run %s: %q: %w", runID, name, store.ErrSignalTaken)
	}
	return err
}

// PutBlob implements store.Store.
func (s *Store) PutBlob(ctx context.Context, data []byte) ([]byte, error) {
	if data == nil {
		data = []byte{} // A nil slice would be stored as NULL.
	}
	hash := sha256.Sum256(data)
	_, err := s.db.ExecContext(ctx,
		"INSERT INTO blobs (hash, data) VALUES (?, ?) ON CONFLICT (hash) DO NOTHING", hash[:], data)
	if err != nil {
		return nil, fmt.Errorf("sqlite: put blob: %w", err)
	}
	return hash[:], nil
}

// GetBlob implements store.Store.
func (s *Store) GetBlob(ctx context.Context, hash []byte) ([]byte, error) {
	var data []byte
	if err := s.db.QueryRowContext(ctx, "SELECT data FROM blobs WHERE hash = ?", hash).Scan(&data); err != nil {
		return nil, fmt.Errorf("sqlite: get blob %x: %w", hash, err)
	}
	return data, nil
}

// fenced runs a statement that matches a row only while the caller's epoch is
// the current one, and says why if it matches none.
func (s *Store) fenced(ctx context.Context, runID string, epoch int64, query string, args ...any) error {
	res, err := s.db.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	if err := s.owned(ctx, runID, epoch); err != nil {
		return err
	}
	return store.ErrStaleEpoch
}

func hasCode(err error, code int) bool {
	var e *sqlite.Error
	return errors.As(err, &e) && e.Code() == code
}

func nullString(s string) sql.NullString { return sql.NullString{String: s, Valid: s != ""} }

func fromMicro(us int64) time.Time { return time.UnixMicro(us).UTC() }

func fromNull(us sql.NullInt64) time.Time {
	if !us.Valid {
		return time.Time{}
	}
	return fromMicro(us.Int64)
}
