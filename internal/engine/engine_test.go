package engine

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gliese129/runq-executor/internal/model"
	"github.com/gliese129/runq-executor/internal/resource"
	storepkg "github.com/gliese129/runq-executor/internal/store"
)

func testLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func engineStore(t *testing.T) *storepkg.Store {
	t.Helper()
	st, err := storepkg.Open(filepath.Join(t.TempDir(), "runqd.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func runningAttempt(t *testing.T, st *storepkg.Store, id string, pid, gpus int) model.AttemptSpec {
	t.Helper()
	dir := t.TempDir()
	spec := model.AttemptSpec{
		AttemptID:  id,
		TaskID:     id + "-task",
		Command:    "sleep 60",
		TaskDir:    dir,
		WorkingDir: dir,
		LogPath:    filepath.Join(dir, "attempt.log"),
		GPUs:       gpus,
	}
	if _, _, err := st.Admit(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	indices := make([]int, gpus)
	for i := range indices {
		indices[i] = i
	}
	claimed, err := st.ClaimPending(context.Background(), id, indices)
	if err != nil || !claimed {
		t.Fatalf("claim = %v, %v", claimed, err)
	}
	if err := st.MarkRunning(context.Background(), id, pid, time.Now()); err != nil {
		t.Fatal(err)
	}
	return spec
}

type fakeController struct {
	mu             sync.Mutex
	alive          bool
	stopErr        error
	continueErr    error
	terminateErr   error
	killErr        error
	terminateCalls int
}

func (f *fakeController) Alive(int, time.Time) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.alive
}
func (f *fakeController) StopGroup(int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stopErr
}
func (f *fakeController) ContinueGroup(int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.continueErr
}
func (f *fakeController) TerminateGroup(int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.terminateCalls++
	return f.terminateErr
}
func (f *fakeController) KillGroup(int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.killErr
}
func (*fakeController) DiskFree(string) (int64, error) { return 1 << 40, nil }
func (f *fakeController) setAlive(value bool) {
	f.mu.Lock()
	f.alive = value
	f.mu.Unlock()
}

type terminalFailureLedger struct {
	mu     sync.Mutex
	allow  bool
	calls  int
	called chan struct{}
}

type blockingMarkRunningLedger struct {
	*storepkg.Store
	reached chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingMarkRunningLedger) MarkRunning(ctx context.Context, id string, pid int, started time.Time) error {
	b.once.Do(func() { close(b.reached) })
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.release:
	}
	return b.Store.MarkRunning(ctx, id, pid, started)
}

func (*terminalFailureLedger) ListActive(context.Context) ([]model.Attempt, error) { return nil, nil }
func (*terminalFailureLedger) ClaimPending(context.Context, string, []int) (bool, error) {
	return false, nil
}
func (*terminalFailureLedger) MarkRunning(context.Context, string, int, time.Time) error { return nil }
func (*terminalFailureLedger) ResetStartingToPending(context.Context, string) error      { return nil }
func (*terminalFailureLedger) MarkUnknown(context.Context, string, string) error         { return nil }
func (f *terminalFailureLedger) MarkTerminal(context.Context, string, model.Status, int, string) error {
	f.mu.Lock()
	f.calls++
	allow := f.allow
	f.mu.Unlock()
	select {
	case f.called <- struct{}{}:
	default:
	}
	if !allow {
		return errors.New("injected terminal commit failure")
	}
	return nil
}
func (*terminalFailureLedger) Get(context.Context, string) (*model.Attempt, error)        { return nil, nil }
func (*terminalFailureLedger) SetTerminationIntent(context.Context, string, string) error { return nil }
func (*terminalFailureLedger) SetFrozen(context.Context, string, bool, string, int64) error {
	return nil
}

func TestTerminalPersistenceFailureRetainsResourceCapacity(t *testing.T) {
	ledger := &terminalFailureLedger{called: make(chan struct{}, 1)}
	pool := resource.NewMock(1)
	if _, err := pool.Allocate(1, "attempt-1"); err != nil {
		t.Fatal(err)
	}
	eng := New(ledger, pool, testLogger(), Config{TerminalRetry: 10 * time.Millisecond})
	go eng.persistTerminal("attempt-1", model.StatusSuccess, 0, "")

	select {
	case <-ledger.called:
	case <-time.After(time.Second):
		t.Fatal("terminal persistence was not attempted")
	}
	if got := pool.FreeCount(); got != 0 {
		t.Fatalf("free GPUs after failed terminal commit = %d, want 0", got)
	}

	ledger.mu.Lock()
	ledger.allow = true
	ledger.mu.Unlock()
	waitFor(t, time.Second, func() bool { return pool.FreeCount() == 1 })
}

func TestTimeoutAndUserCancelHaveDistinctDurableCauses(t *testing.T) {
	st := engineStore(t)
	controller := &fakeController{alive: false}
	eng := New(st, resource.NewMock(0), testLogger(), Config{
		Controller: controller,
		KillGrace:  5 * time.Millisecond,
	})
	runningAttempt(t, st, "timeout-attempt", 3001, 0)
	runningAttempt(t, st, "cancel-attempt", 3002, 0)

	go eng.timeoutAfter("timeout-attempt", 3001, time.Millisecond)
	waitFor(t, time.Second, func() bool {
		a, err := st.Get(context.Background(), "timeout-attempt")
		return err == nil && a != nil && a.TerminationReason == "timeout"
	})
	timedOut, err := st.Get(context.Background(), "timeout-attempt")
	if err != nil {
		t.Fatal(err)
	}
	if timedOut.CancelRequested {
		t.Fatal("timeout was durably mislabeled as user cancellation")
	}
	if _, err := st.RequestCancel(context.Background(), "timeout-attempt"); err != nil {
		t.Fatal(err)
	}
	timedOut, err = st.Get(context.Background(), "timeout-attempt")
	if err != nil {
		t.Fatal(err)
	}
	if timedOut.TerminationReason != "timeout" {
		t.Fatalf("late user cancellation overwrote timeout cause with %q", timedOut.TerminationReason)
	}

	canceled, err := st.RequestCancel(context.Background(), "cancel-attempt")
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.CancelNow(context.Background(), "cancel-attempt"); err != nil {
		t.Fatal(err)
	}
	if !canceled.CancelRequested || canceled.TerminationReason != "cancel" {
		t.Fatalf("cancel cause = requested:%v reason:%q", canceled.CancelRequested, canceled.TerminationReason)
	}
	if err := st.SetTerminationIntent(context.Background(), "cancel-attempt", "timeout"); err == nil {
		t.Fatal("late timeout unexpectedly overwrote user-cancel cause")
	}
	canceled, err = st.Get(context.Background(), "cancel-attempt")
	if err != nil {
		t.Fatal(err)
	}
	if canceled.TerminationReason != "cancel" {
		t.Fatalf("late timeout changed cancel cause to %q", canceled.TerminationReason)
	}
}

func TestRecoveryReservesCapacityAndMonitorsLiveAttempt(t *testing.T) {
	st := engineStore(t)
	runningAttempt(t, st, "live-attempt", 4001, 1)
	controller := &fakeController{alive: true}
	pool := resource.NewMock(1)
	eng := New(st, pool, testLogger(), Config{
		Controller:    controller,
		ScanInterval:  time.Hour,
		RecoveryPoll:  10 * time.Millisecond,
		TerminalRetry: 10 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := eng.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	if got := pool.FreeCount(); got != 0 {
		t.Fatalf("free GPUs after live recovery = %d, want 0", got)
	}

	controller.setAlive(false)
	waitFor(t, time.Second, func() bool {
		a, err := st.Get(context.Background(), "live-attempt")
		return err == nil && a != nil && a.Status == model.StatusFailed && pool.FreeCount() == 1
	})
}

func TestRecoveryCapacityConflictRollsBackBeforeStartingMonitors(t *testing.T) {
	st := engineStore(t)
	runningAttempt(t, st, "first-live-attempt", 4101, 1)
	runningAttempt(t, st, "conflicting-live-attempt", 4102, 1)
	controller := &fakeController{alive: true}
	pool := resource.NewMock(1)
	eng := New(st, pool, testLogger(), Config{
		Controller:    controller,
		RecoveryPoll:  5 * time.Millisecond,
		TerminalRetry: 5 * time.Millisecond,
	})

	err := eng.recover(context.Background())
	if err == nil || !strings.Contains(err.Error(), "recover GPU lease") {
		t.Fatalf("recover error = %v, want visible lease conflict", err)
	}
	if got := pool.FreeCount(); got != 1 {
		t.Fatalf("free GPUs after rolled-back recovery = %d, want 1", got)
	}

	// No monitor may be published by a partially validated recovery pass.
	controller.setAlive(false)
	time.Sleep(30 * time.Millisecond)
	for _, id := range []string{"first-live-attempt", "conflicting-live-attempt"} {
		a, getErr := st.Get(context.Background(), id)
		if getErr != nil {
			t.Fatal(getErr)
		}
		if a.Status != model.StatusRunning {
			t.Fatalf("%s status after rejected recovery = %s, want running", id, a.Status)
		}
	}
}

func TestRecoveryStartingAttemptsHonorTerminationIntent(t *testing.T) {
	st := engineStore(t)
	makeStarting := func(id string) {
		t.Helper()
		dir := t.TempDir()
		spec := model.AttemptSpec{
			AttemptID: id, TaskID: id + "-task", Command: "true",
			TaskDir: dir, WorkingDir: dir, LogPath: filepath.Join(dir, "attempt.log"),
		}
		if _, _, err := st.Admit(context.Background(), spec); err != nil {
			t.Fatal(err)
		}
		claimed, err := st.ClaimPending(context.Background(), id, nil)
		if err != nil || !claimed {
			t.Fatalf("claim %s = %v, %v", id, claimed, err)
		}
	}

	makeStarting("starting-canceled")
	if _, err := st.RequestCancel(context.Background(), "starting-canceled"); err != nil {
		t.Fatal(err)
	}
	makeStarting("starting-timeout")
	if err := st.SetTerminationIntent(context.Background(), "starting-timeout", "timeout"); err != nil {
		t.Fatal(err)
	}
	makeStarting("starting-requeue")

	eng := New(st, resource.NewMock(0), testLogger(), Config{Controller: &fakeController{}})
	if err := eng.recover(context.Background()); err != nil {
		t.Fatal(err)
	}

	want := map[string]model.Status{
		"starting-canceled": model.StatusCanceled,
		"starting-timeout":  model.StatusFailed,
		"starting-requeue":  model.StatusPending,
	}
	for id, status := range want {
		a, err := st.Get(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if a.Status != status {
			t.Fatalf("%s status = %s, want %s", id, a.Status, status)
		}
	}
}

func TestBuildEnvironmentPublishesSharedRunqContract(t *testing.T) {
	t.Setenv("RUNQ_SOCKET_PATH", "stale")
	t.Setenv("RUNQ_TASK_ID", "stale")
	t.Setenv("RUNQ_TASK_DIR", "stale")
	spec := model.AttemptSpec{AttemptID: "attempt-1", TaskID: "task-1", TaskDir: "/tmp/task-1"}
	got := map[string]string{}
	for _, entry := range buildEnvironment(spec, []int{1, 3}, "/tmp/runqd.sock") {
		key, value, ok := strings.Cut(entry, "=")
		if ok {
			got[key] = value
		}
	}
	for key, want := range map[string]string{
		"RUNQD_ATTEMPT_ID":     "attempt-1",
		"RUNQD_TASK_ID":        "task-1",
		"RUNQD_SOCKET":         "/tmp/runqd.sock",
		"RUNQ_SOCKET_PATH":     "/tmp/runqd.sock",
		"RUNQ_TASK_ID":         "task-1",
		"RUNQ_TASK_DIR":        "/tmp/task-1",
		"CUDA_VISIBLE_DEVICES": "1,3",
	} {
		if got[key] != want {
			t.Errorf("%s = %q, want %q", key, got[key], want)
		}
	}
}

func TestFreezeAndThawFailuresDoNotAdvanceDurableState(t *testing.T) {
	st := engineStore(t)
	runningAttempt(t, st, "freeze-attempt", 5001, 0)
	controller := &fakeController{alive: true, stopErr: errors.New("SIGSTOP denied")}
	eng := New(st, resource.NewMock(0), testLogger(), Config{Controller: controller})

	err := eng.FreezeSelf(context.Background(), model.FreezeRequest{AttemptID: "freeze-attempt", Mount: t.TempDir(), NeededBytes: 1})
	if err == nil {
		t.Fatal("freeze unexpectedly succeeded")
	}
	a, err := st.Get(context.Background(), "freeze-attempt")
	if err != nil {
		t.Fatal(err)
	}
	if a.Frozen {
		t.Fatal("failed SIGSTOP advanced durable frozen state")
	}

	if err := st.SetFrozen(context.Background(), "freeze-attempt", true, t.TempDir(), 1); err != nil {
		t.Fatal(err)
	}
	controller.mu.Lock()
	controller.stopErr = nil
	controller.continueErr = errors.New("SIGCONT denied")
	controller.mu.Unlock()
	result, err := eng.Thaw(context.Background(), model.ThawRequest{Force: true})
	if err == nil || result.Failed["freeze-attempt"] == "" {
		t.Fatalf("thaw result = %+v, %v; want task-level failure", result, err)
	}
	a, err = st.Get(context.Background(), "freeze-attempt")
	if err != nil {
		t.Fatal(err)
	}
	if !a.Frozen {
		t.Fatal("failed SIGCONT cleared durable frozen state")
	}
}

func TestLocalQueueAllocatesSupervisesAndPersistsTerminalState(t *testing.T) {
	st := engineStore(t)
	dir := t.TempDir()
	spec := model.AttemptSpec{
		AttemptID:  "local-execution",
		Command:    "printf supervised-output",
		TaskDir:    dir,
		WorkingDir: dir,
		LogPath:    filepath.Join(dir, "attempt.log"),
	}
	if _, _, err := st.Admit(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	eng := New(st, resource.NewMock(0), testLogger(), Config{
		ScanInterval:  5 * time.Millisecond,
		TerminalRetry: 5 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := eng.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	waitFor(t, 2*time.Second, func() bool {
		a, err := st.Get(context.Background(), spec.AttemptID)
		return err == nil && a != nil && a.Status == model.StatusSuccess && a.StartedAt != nil && a.FinishedAt != nil
	})
	output, err := os.ReadFile(spec.LogPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(output), "supervised-output") {
		t.Fatalf("attempt log = %q", output)
	}
}

func TestCancellationDuringStartingNeverReleasesUserCommand(t *testing.T) {
	st := engineStore(t)
	dir := t.TempDir()
	sentinel := filepath.Join(dir, "must-not-exist")
	spec := model.AttemptSpec{
		AttemptID:  "cancel-during-start",
		Command:    "printf ran > " + sentinel,
		TaskDir:    dir,
		WorkingDir: dir,
		LogPath:    filepath.Join(dir, "attempt.log"),
		GPUs:       1,
	}
	if _, _, err := st.Admit(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	ledger := &blockingMarkRunningLedger{
		Store:   st,
		reached: make(chan struct{}),
		release: make(chan struct{}),
	}
	pool := resource.NewMock(1)
	eng := New(ledger, pool, testLogger(), Config{
		ScanInterval:  5 * time.Millisecond,
		TerminalRetry: 5 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := eng.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	select {
	case <-ledger.reached:
	case <-time.After(time.Second):
		t.Fatal("attempt did not reach the durable starting transition")
	}
	if _, err := st.RequestCancel(context.Background(), spec.AttemptID); err != nil {
		t.Fatal(err)
	}
	close(ledger.release)
	waitFor(t, 2*time.Second, func() bool {
		a, err := st.Get(context.Background(), spec.AttemptID)
		return err == nil && a != nil && a.Status == model.StatusCanceled && pool.FreeCount() == 1
	})
	if _, err := os.Stat(sentinel); !os.IsNotExist(err) {
		t.Fatalf("canceled command was released; stat error = %v", err)
	}
}

func waitFor(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition was not satisfied before timeout")
}
