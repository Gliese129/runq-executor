package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/gliese129/runq-executor/internal/model"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	st, err := Open(filepath.Join(t.TempDir(), "runqd.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func testSpec(t *testing.T, id string) model.AttemptSpec {
	t.Helper()
	dir := t.TempDir()
	return model.AttemptSpec{
		AttemptID:  id,
		TaskID:     "task-1",
		Command:    "printf done",
		TaskDir:    dir,
		WorkingDir: dir,
		LogPath:    filepath.Join(dir, "attempt.log"),
	}
}

func TestAdmissionIsAtomicIdempotentAndConflicting(t *testing.T) {
	ctx := context.Background()
	st := testStore(t)
	spec := testSpec(t, "attempt-1")

	first, created, err := st.Admit(ctx, spec)
	if err != nil || !created {
		t.Fatalf("first admission = (%+v, %v, %v), want created", first, created, err)
	}
	second, created, err := st.Admit(ctx, spec)
	if err != nil || created {
		t.Fatalf("replayed admission = (%+v, %v, %v), want existing", second, created, err)
	}
	if first.SpecDigest != second.SpecDigest {
		t.Fatalf("idempotent replay digest changed: %s != %s", first.SpecDigest, second.SpecDigest)
	}

	conflicting := spec
	conflicting.Command = "printf different"
	if _, _, err := st.Admit(ctx, conflicting); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting admission error = %v, want ErrConflict", err)
	}

	var jobs, attempts int
	if err := st.db.QueryRow("SELECT COUNT(*) FROM execution_jobs").Scan(&jobs); err != nil {
		t.Fatal(err)
	}
	if err := st.db.QueryRow("SELECT COUNT(*) FROM attempts").Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if jobs != 1 || attempts != 1 {
		t.Fatalf("atomic rows = jobs:%d attempts:%d, want 1 and 1", jobs, attempts)
	}
}

func TestUnknownIsActiveAndRetained(t *testing.T) {
	ctx := context.Background()
	st := testStore(t)
	spec := testSpec(t, "unknown-attempt")
	if _, _, err := st.Admit(ctx, spec); err != nil {
		t.Fatal(err)
	}
	claimed, err := st.ClaimPending(ctx, spec.AttemptID, nil)
	if err != nil || !claimed {
		t.Fatalf("claim = %v, %v", claimed, err)
	}
	if err := st.MarkRunning(ctx, spec.AttemptID, 1234, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkUnknown(ctx, spec.AttemptID, "observation unavailable"); err != nil {
		t.Fatal(err)
	}

	active, err := st.ListActive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 1 || active[0].Status != model.StatusUnknown || !active[0].Status.Active() {
		t.Fatalf("active unknown projection = %+v", active)
	}

	// This module intentionally exposes no cleanup/delete operation. The row
	// remains durable and active until reconciliation proves a terminal state.
	persisted, err := st.Get(ctx, spec.AttemptID)
	if err != nil || persisted == nil {
		t.Fatalf("unknown attempt was not retained: %+v, %v", persisted, err)
	}
}

func TestUserCancelPersistsDistinctCause(t *testing.T) {
	ctx := context.Background()
	st := testStore(t)
	spec := testSpec(t, "cancel-attempt")
	if _, _, err := st.Admit(ctx, spec); err != nil {
		t.Fatal(err)
	}
	claimed, err := st.ClaimPending(ctx, spec.AttemptID, nil)
	if err != nil || !claimed {
		t.Fatalf("claim = %v, %v", claimed, err)
	}
	if err := st.MarkRunning(ctx, spec.AttemptID, 2222, time.Now()); err != nil {
		t.Fatal(err)
	}
	attempt, err := st.RequestCancel(ctx, spec.AttemptID)
	if err != nil {
		t.Fatal(err)
	}
	if !attempt.CancelRequested || attempt.TerminationReason != "cancel" {
		t.Fatalf("cancel cause = requested:%v reason:%q", attempt.CancelRequested, attempt.TerminationReason)
	}
}

func TestTerminalPersistenceIsIdempotentAfterLostResponse(t *testing.T) {
	ctx := context.Background()
	st := testStore(t)
	spec := testSpec(t, "terminal-replay")
	if _, _, err := st.Admit(ctx, spec); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkTerminal(ctx, spec.AttemptID, model.StatusFailed, 7, "failure"); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkTerminal(ctx, spec.AttemptID, model.StatusFailed, 7, "failure"); err != nil {
		t.Fatalf("identical terminal replay failed: %v", err)
	}
	if err := st.MarkTerminal(ctx, spec.AttemptID, model.StatusSuccess, 0, ""); err == nil {
		t.Fatal("conflicting terminal replay unexpectedly succeeded")
	}
}
