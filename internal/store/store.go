package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gliese129/runq-executor/internal/model"
	_ "modernc.org/sqlite"
)

var ErrConflict = errors.New("attempt_id already exists with a different specification")

const schema = `
CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS execution_jobs (
    id TEXT PRIMARY KEY,
    attempt_id TEXT NOT NULL UNIQUE,
    task_id TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS attempts (
    attempt_id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES execution_jobs(id) ON DELETE RESTRICT,
    task_id TEXT NOT NULL,
    spec_json TEXT NOT NULL,
    spec_digest TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('pending','starting','running','unknown','success','failed','canceled')),
    gpu_indices_json TEXT NOT NULL DEFAULT '[]',
    pid INTEGER,
    process_started_at INTEGER,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    termination_reason TEXT NOT NULL DEFAULT '',
    frozen INTEGER NOT NULL DEFAULT 0,
    freeze_mount TEXT NOT NULL DEFAULT '',
    freeze_needed_bytes INTEGER NOT NULL DEFAULT 0,
    exit_code INTEGER,
    failure_detail TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    started_at INTEGER,
    finished_at INTEGER
);

CREATE INDEX IF NOT EXISTS attempts_status_created_idx ON attempts(status, created_at);
`

type Store struct {
	db      *sql.DB
	admitMu sync.Mutex
}

func Open(path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create database directory: %w", err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open runqd database: %w", err)
	}
	db.SetMaxOpenConns(1)
	for _, pragma := range []string{
		"PRAGMA foreign_keys = ON",
		"PRAGMA journal_mode = WAL",
		"PRAGMA busy_timeout = 5000",
		"PRAGMA synchronous = FULL",
	} {
		if _, err := db.Exec(pragma); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("configure runqd database: %w", err)
		}
	}
	if err := migrate(db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

func migrate(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("begin schema migration: %w", err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(schema); err != nil {
		return fmt.Errorf("apply schema: %w", err)
	}
	if _, err := tx.Exec("INSERT OR IGNORE INTO schema_migrations(version, applied_at) VALUES(1, ?)", time.Now().UnixNano()); err != nil {
		return fmt.Errorf("record schema migration: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit schema migration: %w", err)
	}
	return nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) DB() *sql.DB { return s.db }

// Admit atomically persists both the execution job and its immutable attempt.
// It is safe to retry after a lost response: the same normalized specification
// returns the existing attempt, while a different specification conflicts.
func (s *Store) Admit(ctx context.Context, raw model.AttemptSpec) (*model.Attempt, bool, error) {
	spec, err := raw.Normalize()
	if err != nil {
		return nil, false, err
	}
	digest, err := spec.Digest()
	if err != nil {
		return nil, false, err
	}
	specJSON, err := json.Marshal(spec)
	if err != nil {
		return nil, false, fmt.Errorf("encode attempt spec: %w", err)
	}

	// SQLite serializes writers, but this mutex also makes the read/compare/
	// insert intent explicit inside one daemon process.
	s.admitMu.Lock()
	defer s.admitMu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, fmt.Errorf("begin attempt admission: %w", err)
	}
	defer tx.Rollback()

	existing, err := getAttempt(ctx, tx, spec.AttemptID)
	if err != nil {
		return nil, false, err
	}
	if existing != nil {
		if existing.SpecDigest != digest {
			return nil, false, fmt.Errorf("%w: %s", ErrConflict, spec.AttemptID)
		}
		return existing, false, nil
	}

	now := time.Now().UTC()
	jobID := "execution:" + spec.AttemptID
	if _, err := tx.ExecContext(ctx,
		"INSERT INTO execution_jobs(id, attempt_id, task_id, created_at) VALUES(?, ?, ?, ?)",
		jobID, spec.AttemptID, spec.TaskID, now.UnixNano(),
	); err != nil {
		return nil, false, fmt.Errorf("insert execution job: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO attempts(
			attempt_id, job_id, task_id, spec_json, spec_digest, status,
			gpu_indices_json, created_at, updated_at
		) VALUES(?, ?, ?, ?, ?, ?, '[]', ?, ?)`,
		spec.AttemptID, jobID, spec.TaskID, string(specJSON), digest,
		model.StatusPending, now.UnixNano(), now.UnixNano(),
	); err != nil {
		return nil, false, fmt.Errorf("insert execution attempt: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, false, fmt.Errorf("commit attempt admission: %w", err)
	}
	return &model.Attempt{
		Spec: spec, SpecDigest: digest, Status: model.StatusPending,
		CreatedAt: now, UpdatedAt: now,
	}, true, nil
}

type rowQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

const selectAttempt = `SELECT
    spec_json, spec_digest, status, gpu_indices_json, pid, process_started_at,
    cancel_requested, termination_reason, frozen, freeze_mount,
    freeze_needed_bytes, exit_code, failure_detail, created_at, updated_at,
    started_at, finished_at
FROM attempts`

func getAttempt(ctx context.Context, q rowQuerier, id string) (*model.Attempt, error) {
	return scanAttempt(q.QueryRowContext(ctx, selectAttempt+" WHERE attempt_id = ?", id))
}

type scanner interface{ Scan(...any) error }

func scanAttempt(row scanner) (*model.Attempt, error) {
	var (
		specJSON, gpuJSON                                    string
		digest, status                                       string
		pid, processStarted, exitCode, startedAt, finishedAt sql.NullInt64
		cancelRequested, frozen                              int
		terminationReason, freezeMount, failureDetail        string
		freezeNeeded, createdAt, updatedAt                   int64
	)
	if err := row.Scan(
		&specJSON, &digest, &status, &gpuJSON, &pid, &processStarted,
		&cancelRequested, &terminationReason, &frozen, &freezeMount,
		&freezeNeeded, &exitCode, &failureDetail, &createdAt, &updatedAt,
		&startedAt, &finishedAt,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("scan attempt: %w", err)
	}
	var spec model.AttemptSpec
	if err := json.Unmarshal([]byte(specJSON), &spec); err != nil {
		return nil, fmt.Errorf("decode persisted attempt spec: %w", err)
	}
	var gpuIndices []int
	if err := json.Unmarshal([]byte(gpuJSON), &gpuIndices); err != nil {
		return nil, fmt.Errorf("decode persisted GPU indices: %w", err)
	}
	a := &model.Attempt{
		Spec: spec, SpecDigest: digest, Status: model.Status(status), GPUIndices: gpuIndices,
		PID: int(pid.Int64), CancelRequested: cancelRequested != 0,
		TerminationReason: terminationReason, Frozen: frozen != 0,
		FreezeMount: freezeMount, FreezeNeededBytes: freezeNeeded,
		FailureDetail: failureDetail,
		CreatedAt:     time.Unix(0, createdAt).UTC(), UpdatedAt: time.Unix(0, updatedAt).UTC(),
	}
	if processStarted.Valid {
		a.ProcessStartedAt = time.Unix(0, processStarted.Int64).UTC()
	}
	if exitCode.Valid {
		value := int(exitCode.Int64)
		a.ExitCode = &value
	}
	if startedAt.Valid {
		value := time.Unix(0, startedAt.Int64).UTC()
		a.StartedAt = &value
	}
	if finishedAt.Valid {
		value := time.Unix(0, finishedAt.Int64).UTC()
		a.FinishedAt = &value
	}
	return a, nil
}

func (s *Store) Get(ctx context.Context, id string) (*model.Attempt, error) {
	return getAttempt(ctx, s.db, id)
}

func (s *Store) ListActive(ctx context.Context) ([]model.Attempt, error) {
	return s.list(ctx, " WHERE status IN ('pending','starting','running','unknown')")
}

func (s *Store) ListAll(ctx context.Context) ([]model.Attempt, error) {
	return s.list(ctx, "")
}

func (s *Store) list(ctx context.Context, where string) ([]model.Attempt, error) {
	rows, err := s.db.QueryContext(ctx, selectAttempt+where+" ORDER BY created_at ASC")
	if err != nil {
		return nil, fmt.Errorf("list attempts: %w", err)
	}
	defer rows.Close()
	var attempts []model.Attempt
	for rows.Next() {
		a, err := scanAttempt(rows)
		if err != nil {
			return nil, err
		}
		attempts = append(attempts, *a)
	}
	return attempts, rows.Err()
}

func (s *Store) CountByStatus(ctx context.Context, status model.Status) (int, error) {
	var count int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM attempts WHERE status = ?", status).Scan(&count); err != nil {
		return 0, fmt.Errorf("count %s attempts: %w", status, err)
	}
	return count, nil
}

func (s *Store) ClaimPending(ctx context.Context, id string, gpuIndices []int) (bool, error) {
	gpuJSON, err := json.Marshal(gpuIndices)
	if err != nil {
		return false, err
	}
	result, err := s.db.ExecContext(ctx, `UPDATE attempts
		SET status = ?, gpu_indices_json = ?, updated_at = ?
		WHERE attempt_id = ? AND status = ? AND cancel_requested = 0`,
		model.StatusStarting, string(gpuJSON), time.Now().UTC().UnixNano(), id, model.StatusPending,
	)
	if err != nil {
		return false, fmt.Errorf("claim pending attempt: %w", err)
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

func (s *Store) MarkRunning(ctx context.Context, id string, pid int, processStartedAt time.Time) error {
	now := time.Now().UTC().UnixNano()
	return s.updateExpected(ctx, id, model.StatusStarting, model.StatusRunning,
		"pid = ?, process_started_at = ?, started_at = ?, updated_at = ?",
		pid, processStartedAt.UTC().UnixNano(), now, now,
	)
}

func (s *Store) ResetStartingToPending(ctx context.Context, id string) error {
	return s.updateExpected(ctx, id, model.StatusStarting, model.StatusPending,
		"gpu_indices_json = '[]', pid = NULL, process_started_at = NULL, updated_at = ?",
		time.Now().UTC().UnixNano(),
	)
}

func (s *Store) MarkUnknown(ctx context.Context, id, detail string) error {
	result, err := s.db.ExecContext(ctx, `UPDATE attempts
		SET status = ?, failure_detail = ?, updated_at = ?
		WHERE attempt_id = ? AND status IN ('pending','starting','running','unknown')`,
		model.StatusUnknown, detail, time.Now().UTC().UnixNano(), id,
	)
	return requireOne(result, err, "mark attempt unknown")
}

func (s *Store) MarkTerminal(ctx context.Context, id string, status model.Status, exitCode int, detail string) error {
	if !status.Terminal() {
		return fmt.Errorf("terminal status required, got %q", status)
	}
	now := time.Now().UTC().UnixNano()
	result, err := s.db.ExecContext(ctx, `UPDATE attempts
		SET status = ?, exit_code = ?, failure_detail = ?, frozen = 0,
			finished_at = ?, updated_at = ?
		WHERE attempt_id = ? AND status IN ('pending','starting','running','unknown')`,
		status, exitCode, detail, now, now, id,
	)
	if err != nil {
		return fmt.Errorf("mark attempt terminal: %w", err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("mark attempt terminal rows affected: %w", err)
	}
	if n == 1 {
		return nil
	}
	// A caller may lose the successful database response and retry. Treat an
	// identical terminal projection as success so resource release cannot be
	// wedged behind an already-committed state.
	existing, getErr := s.Get(ctx, id)
	if getErr != nil {
		return getErr
	}
	if existing != nil && existing.Status == status && existing.ExitCode != nil && *existing.ExitCode == exitCode && existing.FailureDetail == detail {
		return nil
	}
	return errors.New("mark attempt terminal: transition rejected")
}

func (s *Store) RequestCancel(ctx context.Context, id string) (*model.Attempt, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin cancellation: %w", err)
	}
	defer tx.Rollback()
	a, err := getAttempt(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	if a == nil {
		return nil, nil
	}
	if a.Status.Terminal() {
		return a, nil
	}
	now := time.Now().UTC().UnixNano()
	if a.Status == model.StatusPending {
		if _, err := tx.ExecContext(ctx, `UPDATE attempts SET
			status = ?, cancel_requested = 1, termination_reason = 'cancel',
			exit_code = -1, finished_at = ?, updated_at = ? WHERE attempt_id = ?`,
			model.StatusCanceled, now, now, id,
		); err != nil {
			return nil, fmt.Errorf("cancel pending attempt: %w", err)
		}
	} else {
		if _, err := tx.ExecContext(ctx, `UPDATE attempts SET
			cancel_requested = 1,
			termination_reason = CASE WHEN termination_reason = '' THEN 'cancel' ELSE termination_reason END,
			updated_at = ?
			WHERE attempt_id = ?`, now, id); err != nil {
			return nil, fmt.Errorf("persist cancellation intent: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit cancellation: %w", err)
	}
	return s.Get(ctx, id)
}

func (s *Store) SetTerminationIntent(ctx context.Context, id, reason string) error {
	if strings.TrimSpace(reason) == "" {
		return errors.New("termination reason is required")
	}
	result, err := s.db.ExecContext(ctx, `UPDATE attempts
		SET termination_reason = ?, updated_at = ?
		WHERE attempt_id = ? AND status IN ('starting','running','unknown')
			AND (termination_reason = '' OR termination_reason = ?)`,
		reason, time.Now().UTC().UnixNano(), id, reason,
	)
	return requireOne(result, err, "persist termination intent")
}

func (s *Store) SetFrozen(ctx context.Context, id string, frozen bool, mount string, neededBytes int64) error {
	value := 0
	if frozen {
		value = 1
	}
	result, err := s.db.ExecContext(ctx, `UPDATE attempts SET
		frozen = ?, freeze_mount = ?, freeze_needed_bytes = ?, updated_at = ?
		WHERE attempt_id = ? AND status IN ('running','unknown')`,
		value, mount, neededBytes, time.Now().UTC().UnixNano(), id,
	)
	return requireOne(result, err, "persist freeze transition")
}

func (s *Store) updateExpected(ctx context.Context, id string, from, to model.Status, assignments string, args ...any) error {
	query := "UPDATE attempts SET status = ?, " + assignments + " WHERE attempt_id = ? AND status = ?"
	all := []any{to}
	all = append(all, args...)
	all = append(all, id, from)
	result, err := s.db.ExecContext(ctx, query, all...)
	return requireOne(result, err, fmt.Sprintf("transition %s to %s", from, to))
}

func requireOne(result sql.Result, err error, operation string) error {
	if err != nil {
		return fmt.Errorf("%s: %w", operation, err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("%s rows affected: %w", operation, err)
	}
	if n != 1 {
		return fmt.Errorf("%s: transition rejected", operation)
	}
	return nil
}
