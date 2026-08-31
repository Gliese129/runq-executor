package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gliese129/runq-executor/internal/model"
	processctl "github.com/gliese129/runq-executor/internal/process"
	"github.com/gliese129/runq-executor/internal/resource"
)

const diskFreeMargin = int64(1024 * 1024)

type Config struct {
	ScanInterval  time.Duration
	KillGrace     time.Duration
	TerminalRetry time.Duration
	RecoveryPoll  time.Duration
	SocketPath    string
	Controller    processctl.Controller
}

type Ledger interface {
	ListActive(context.Context) ([]model.Attempt, error)
	ClaimPending(context.Context, string, []int) (bool, error)
	MarkRunning(context.Context, string, int, time.Time) error
	ResetStartingToPending(context.Context, string) error
	MarkUnknown(context.Context, string, string) error
	MarkTerminal(context.Context, string, model.Status, int, string) error
	Get(context.Context, string) (*model.Attempt, error)
	SetTerminationIntent(context.Context, string, string) error
	SetFrozen(context.Context, string, bool, string, int64) error
}

type Engine struct {
	store  Ledger
	pool   resource.Allocator
	logger *slog.Logger
	cfg    Config
	proc   processctl.Controller

	wake chan struct{}
	stop chan struct{}
	done chan struct{}
	once sync.Once
}

func New(st Ledger, pool resource.Allocator, logger *slog.Logger, cfg Config) *Engine {
	if cfg.ScanInterval <= 0 {
		cfg.ScanInterval = 500 * time.Millisecond
	}
	if cfg.KillGrace <= 0 {
		cfg.KillGrace = 5 * time.Second
	}
	if cfg.TerminalRetry <= 0 {
		cfg.TerminalRetry = time.Second
	}
	if cfg.RecoveryPoll <= 0 {
		cfg.RecoveryPoll = time.Second
	}
	if cfg.Controller == nil {
		cfg.Controller = processctl.UnixController{}
	}
	return &Engine{
		store: st, pool: pool, logger: logger, cfg: cfg, proc: cfg.Controller,
		wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{}),
	}
}

// Start performs recovery synchronously before the daemon can report ready.
func (e *Engine) Start(ctx context.Context) error {
	if err := e.recover(ctx); err != nil {
		return err
	}
	go e.loop(ctx)
	e.Wake()
	return nil
}

func (e *Engine) Close() {
	e.once.Do(func() { close(e.stop) })
	<-e.done
}

func (e *Engine) Wake() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

func (e *Engine) loop(ctx context.Context) {
	defer close(e.done)
	ticker := time.NewTicker(e.cfg.ScanInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.stop:
			return
		case <-ticker.C:
		case <-e.wake:
		}
		if err := e.dispatch(ctx); err != nil && !errors.Is(err, context.Canceled) {
			e.logger.Error("dispatch failed", "error", err)
		}
	}
}

func (e *Engine) dispatch(ctx context.Context) error {
	attempts, err := e.store.ListActive(ctx)
	if err != nil {
		return err
	}
	for i := range attempts {
		a := attempts[i]
		if a.Status != model.StatusPending || a.CancelRequested {
			continue
		}
		indices, err := e.pool.Allocate(a.Spec.GPUs, a.Spec.AttemptID)
		if err != nil {
			continue
		}
		claimed, err := e.store.ClaimPending(ctx, a.Spec.AttemptID, indices)
		if err != nil || !claimed {
			e.pool.Release(a.Spec.AttemptID)
			if err != nil {
				return err
			}
			continue
		}
		if err := e.launch(a.Spec, indices); err != nil {
			// The allocation remains owned until the terminal row commits. The
			// retry loop prevents a transient database failure from making the
			// same capacity visible to a second attempt.
			status := model.StatusFailed
			exitCode := 125
			detail := err.Error()
			if latest, getErr := e.store.Get(context.Background(), a.Spec.AttemptID); getErr == nil && latest != nil {
				switch latest.TerminationReason {
				case "cancel":
					status = model.StatusCanceled
					exitCode = -1
					detail = "canceled before command release"
				case "timeout":
					detail = "attempt timed out before command release"
				}
			}
			go e.persistTerminal(a.Spec.AttemptID, status, exitCode, detail)
		}
	}
	return nil
}

// launch starts a gate process first. The user command is released only after
// the running PID and GPU ownership are durable.
func (e *Engine) launch(spec model.AttemptSpec, gpuIndices []int) error {
	if err := os.MkdirAll(filepath.Dir(spec.LogPath), 0o755); err != nil {
		return fmt.Errorf("create log directory: %w", err)
	}
	logFile, err := os.OpenFile(spec.LogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("open attempt log: %w", err)
	}

	gateRead, gateWrite, err := os.Pipe()
	if err != nil {
		_ = logFile.Close()
		return fmt.Errorf("create start gate: %w", err)
	}
	command := exec.Command("/bin/sh", "-c", `IFS= read -r _ <&3 || exit 125; exec /bin/sh -c "$1"`, "runqd-gate", spec.Command)
	command.Dir = spec.WorkingDir
	command.Stdout = logFile
	command.Stderr = logFile
	command.ExtraFiles = []*os.File{gateRead}
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Env = buildEnvironment(spec, gpuIndices, e.cfg.SocketPath)

	if err := command.Start(); err != nil {
		_ = gateRead.Close()
		_ = gateWrite.Close()
		_ = logFile.Close()
		return fmt.Errorf("start gated process: %w", err)
	}
	_ = gateRead.Close()
	started := time.Now().UTC()
	if err := e.store.MarkRunning(context.Background(), spec.AttemptID, command.Process.Pid, started); err != nil {
		_ = e.proc.KillGroup(command.Process.Pid)
		_ = gateWrite.Close()
		_ = command.Wait()
		_ = logFile.Close()
		_ = e.store.MarkUnknown(context.Background(), spec.AttemptID, "process was stopped before release because running-state persistence failed: "+err.Error())
		return fmt.Errorf("persist running process before release: %w", err)
	}

	latest, err := e.store.Get(context.Background(), spec.AttemptID)
	if err != nil || latest == nil || latest.CancelRequested {
		_ = gateWrite.Close()
		_ = e.proc.KillGroup(command.Process.Pid)
		_ = command.Wait()
		_ = logFile.Close()
		if err != nil {
			return fmt.Errorf("recheck cancellation before command release: %w", err)
		}
		if latest == nil {
			return errors.New("attempt disappeared before command release")
		}
		return errors.New("attempt canceled before command release")
	}
	if _, err := io.WriteString(gateWrite, "run\n"); err != nil {
		_ = gateWrite.Close()
		_ = e.proc.KillGroup(command.Process.Pid)
		_ = command.Wait()
		_ = logFile.Close()
		return fmt.Errorf("release process start gate: %w", err)
	}
	_ = gateWrite.Close()
	go e.monitorStarted(spec.AttemptID, command, logFile)
	if spec.TimeoutSeconds > 0 {
		go e.timeoutAfter(spec.AttemptID, command.Process.Pid, time.Duration(spec.TimeoutSeconds)*time.Second)
	}
	return nil
}

func buildEnvironment(spec model.AttemptSpec, gpuIndices []int, socketPath string) []string {
	values := make(map[string]string)
	for _, entry := range os.Environ() {
		key, value, ok := strings.Cut(entry, "=")
		if ok {
			values[key] = value
		}
	}
	for key, value := range spec.Environment {
		values[key] = value
	}
	indices := make([]string, len(gpuIndices))
	for i, index := range gpuIndices {
		indices[i] = strconv.Itoa(index)
	}
	values["RUNQD_ATTEMPT_ID"] = spec.AttemptID
	values["RUNQD_TASK_ID"] = spec.TaskID
	values["RUNQD_SOCKET"] = socketPath
	// The runq SDK speaks the shared machine protocol through this variable.
	// Keep the RUNQD_* names for native consumers while also publishing the
	// controller-neutral execution contract used by runq-lab wrappers.
	values["RUNQ_SOCKET_PATH"] = socketPath
	values["RUNQ_TASK_ID"] = spec.TaskID
	values["RUNQ_TASK_DIR"] = spec.TaskDir
	values["CUDA_VISIBLE_DEVICES"] = strings.Join(indices, ",")

	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	env := make([]string, 0, len(keys))
	for _, key := range keys {
		env = append(env, key+"="+values[key])
	}
	return env
}

func (e *Engine) monitorStarted(id string, command *exec.Cmd, logFile *os.File) {
	err := command.Wait()
	_ = logFile.Close()
	exitCode := 0
	if err != nil {
		exitCode = 1
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			exitCode = exitErr.ExitCode()
		}
	}
	a, getErr := e.store.Get(context.Background(), id)
	status := model.StatusSuccess
	detail := ""
	if getErr != nil {
		status = model.StatusFailed
		detail = "read termination intent: " + getErr.Error()
	} else if a != nil {
		switch a.TerminationReason {
		case "cancel":
			status = model.StatusCanceled
		case "timeout":
			status = model.StatusFailed
			detail = "attempt timed out"
		default:
			if exitCode != 0 {
				status = model.StatusFailed
				detail = fmt.Sprintf("command exited with code %d", exitCode)
			}
		}
	}
	e.persistTerminal(id, status, exitCode, detail)
}

func (e *Engine) persistTerminal(id string, status model.Status, exitCode int, detail string) {
	for {
		if err := e.store.MarkTerminal(context.Background(), id, status, exitCode, detail); err == nil {
			e.pool.Release(id)
			e.Wake()
			return
		} else {
			e.logger.Error("terminal persistence failed; retaining GPU ownership", "attempt_id", id, "error", err)
		}
		select {
		case <-e.stop:
			return
		case <-time.After(e.cfg.TerminalRetry):
		}
	}
}

func (e *Engine) timeoutAfter(id string, pid int, timeout time.Duration) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-e.stop:
		return
	case <-timer.C:
	}
	a, err := e.store.Get(context.Background(), id)
	if err != nil || a == nil || a.Status.Terminal() {
		return
	}
	if err := e.store.SetTerminationIntent(context.Background(), id, "timeout"); err != nil {
		e.logger.Error("persist timeout intent", "attempt_id", id, "error", err)
		return
	}
	if err := e.proc.TerminateGroup(pid); err != nil {
		_ = e.store.MarkUnknown(context.Background(), id, "timeout signal failed: "+err.Error())
		return
	}
	e.killAfterGrace(id, pid)
}

func (e *Engine) killAfterGrace(id string, pid int) {
	go func() {
		timer := time.NewTimer(e.cfg.KillGrace)
		defer timer.Stop()
		select {
		case <-e.stop:
			return
		case <-timer.C:
		}
		if e.proc.Alive(pid, time.Time{}) {
			if err := e.proc.KillGroup(pid); err != nil {
				_ = e.store.MarkUnknown(context.Background(), id, "SIGKILL failed: "+err.Error())
			}
		}
	}()
}

func (e *Engine) CancelNow(ctx context.Context, id string) error {
	a, err := e.store.Get(ctx, id)
	if err != nil || a == nil || a.Status.Terminal() || a.PID <= 0 {
		return err
	}
	if err := e.proc.TerminateGroup(a.PID); err != nil {
		_ = e.store.MarkUnknown(context.Background(), id, "cancel signal failed: "+err.Error())
		return err
	}
	e.killAfterGrace(id, a.PID)
	return nil
}

func (e *Engine) FreezeSelf(ctx context.Context, req model.FreezeRequest) error {
	a, err := e.store.Get(ctx, req.AttemptID)
	if err != nil {
		return err
	}
	if a == nil {
		return fmt.Errorf("attempt %q not found", req.AttemptID)
	}
	if a.Status != model.StatusRunning || a.PID <= 0 {
		return fmt.Errorf("attempt %q is not a running process", req.AttemptID)
	}
	if a.Frozen {
		return nil
	}
	if err := e.proc.StopGroup(a.PID); err != nil {
		return fmt.Errorf("freeze attempt %s: %w", req.AttemptID, err)
	}
	if err := e.store.SetFrozen(ctx, req.AttemptID, true, req.Mount, req.NeededBytes); err != nil {
		if rollbackErr := e.proc.ContinueGroup(a.PID); rollbackErr != nil {
			_ = e.store.MarkUnknown(context.Background(), req.AttemptID, fmt.Sprintf("freeze persistence failed and SIGCONT compensation failed: %v; %v", err, rollbackErr))
		}
		return fmt.Errorf("persist freeze after SIGSTOP: %w", err)
	}
	return nil
}

func (e *Engine) Thaw(ctx context.Context, req model.ThawRequest) (model.ThawResult, error) {
	active, err := e.store.ListActive(ctx)
	if err != nil {
		return model.ThawResult{}, err
	}
	selected := make(map[string]bool, len(req.AttemptIDs))
	for _, id := range req.AttemptIDs {
		selected[id] = true
	}
	result := model.ThawResult{Blocked: map[string]model.ThawBlock{}, Failed: map[string]string{}}
	for i := range active {
		a := &active[i]
		if !a.Frozen || (len(selected) > 0 && !selected[a.Spec.AttemptID]) {
			continue
		}
		if !req.Force && a.FreezeMount != "" {
			free, statErr := e.proc.DiskFree(a.FreezeMount)
			if statErr != nil || free < a.FreezeNeededBytes+diskFreeMargin {
				if statErr != nil {
					free = -1
				}
				result.Blocked[a.Spec.AttemptID] = model.ThawBlock{Mount: a.FreezeMount, FreeBytes: free, NeededBytes: a.FreezeNeededBytes}
				continue
			}
		}
		if err := e.proc.ContinueGroup(a.PID); err != nil {
			result.Failed[a.Spec.AttemptID] = err.Error()
			continue
		}
		if err := e.store.SetFrozen(ctx, a.Spec.AttemptID, false, "", 0); err != nil {
			if rollbackErr := e.proc.StopGroup(a.PID); rollbackErr != nil {
				_ = e.store.MarkUnknown(context.Background(), a.Spec.AttemptID, fmt.Sprintf("thaw persistence failed and SIGSTOP compensation failed: %v; %v", err, rollbackErr))
			}
			result.Failed[a.Spec.AttemptID] = "persist thaw after SIGCONT: " + err.Error()
			continue
		}
		result.Thawed = append(result.Thawed, a.Spec.AttemptID)
	}
	if len(result.Blocked) == 0 {
		result.Blocked = nil
	}
	if len(result.Failed) == 0 {
		result.Failed = nil
		return result, nil
	}
	return result, fmt.Errorf("one or more thaw transitions failed")
}

func (e *Engine) GPUStatus() []resource.GPUState { return e.pool.Status() }

func (e *Engine) FreeGPUCount() int { return e.pool.FreeCount() }

func (e *Engine) recover(ctx context.Context) error {
	attempts, err := e.store.ListActive(ctx)
	if err != nil {
		return fmt.Errorf("load active attempts for recovery: %w", err)
	}
	live := make([]model.Attempt, 0, len(attempts))
	for i := range attempts {
		a := attempts[i]
		switch a.Status {
		case model.StatusPending:
			continue
		case model.StatusStarting:
			// A gated child cannot outlive the daemon before MarkRunning: the
			// inherited pipe closes and the gate exits without running user code.
			// A durable termination intent therefore wins; otherwise this claim is
			// safe to put back in the queue.
			if a.CancelRequested || a.TerminationReason != "" {
				status, detail := recoveredTerminalProjection(a, "attempt stopped while starting during daemon recovery")
				if err := e.store.MarkTerminal(ctx, a.Spec.AttemptID, status, -1, detail); err != nil {
					return fmt.Errorf("finish terminated starting attempt %s: %w", a.Spec.AttemptID, err)
				}
				continue
			}
			if err := e.store.ResetStartingToPending(ctx, a.Spec.AttemptID); err != nil {
				return fmt.Errorf("recover starting attempt %s: %w", a.Spec.AttemptID, err)
			}
		case model.StatusRunning, model.StatusUnknown:
			if a.PID <= 0 {
				if a.Status == model.StatusRunning {
					if err := e.store.MarkUnknown(ctx, a.Spec.AttemptID, "recovery found running state without a PID"); err != nil {
						return err
					}
				}
				continue
			}
			if !e.proc.Alive(a.PID, a.ProcessStartedAt) {
				status, detail := recoveredTerminalProjection(a, "process was not alive during daemon recovery")
				if err := e.store.MarkTerminal(ctx, a.Spec.AttemptID, status, -1, detail); err != nil {
					return err
				}
				continue
			}
			live = append(live, a)
		}
	}

	// Capacity reconstruction is one startup transaction. Starting monitors
	// before every persisted lease has been validated can leave the daemon
	// partially ready, while continuing after a conflict makes one GPU appear
	// available even though a recovered process still owns it.
	reserved := make([]string, 0, len(live))
	for i := range live {
		a := &live[i]
		if err := e.pool.Reserve(a.GPUIndices, a.Spec.AttemptID); err != nil {
			for _, id := range reserved {
				e.pool.Release(id)
			}
			return fmt.Errorf("recover GPU lease for attempt %s: %w", a.Spec.AttemptID, err)
		}
		reserved = append(reserved, a.Spec.AttemptID)
	}

	// Only publish recovery monitors after the complete lease projection is
	// valid. Persisted termination intent is then replayed against the live
	// process; the monitor remains responsible for the terminal commit/release.
	for i := range live {
		a := live[i]
		go e.monitorRecovered(a)
	}
	for i := range live {
		a := live[i]
		if !a.CancelRequested && a.TerminationReason == "" {
			continue
		}
		if err := e.proc.TerminateGroup(a.PID); err != nil {
			detail := "replay termination intent during recovery: " + err.Error()
			if markErr := e.store.MarkUnknown(context.Background(), a.Spec.AttemptID, detail); markErr != nil {
				e.logger.Error("recovery termination signal and unknown-state persistence failed", "attempt_id", a.Spec.AttemptID, "signal_error", err, "persistence_error", markErr)
			}
			continue
		}
		e.killAfterGrace(a.Spec.AttemptID, a.PID)
	}
	return nil
}

func recoveredTerminalProjection(a model.Attempt, fallback string) (model.Status, string) {
	switch a.TerminationReason {
	case "cancel":
		return model.StatusCanceled, "process exited after cancellation"
	case "timeout":
		return model.StatusFailed, "attempt timed out"
	default:
		if a.CancelRequested {
			return model.StatusCanceled, "process exited after cancellation"
		}
		if a.TerminationReason != "" {
			return model.StatusFailed, "process exited after termination request: " + a.TerminationReason
		}
		return model.StatusFailed, fallback
	}
}

func (e *Engine) monitorRecovered(a model.Attempt) {
	ticker := time.NewTicker(e.cfg.RecoveryPoll)
	defer ticker.Stop()
	for {
		select {
		case <-e.stop:
			return
		case <-ticker.C:
			if e.proc.Alive(a.PID, a.ProcessStartedAt) {
				continue
			}
			latest, err := e.store.Get(context.Background(), a.Spec.AttemptID)
			status, detail := recoveredTerminalProjection(a, "recovered process exited; exit status is unavailable")
			if err == nil && latest != nil {
				status, detail = recoveredTerminalProjection(*latest, detail)
			} else if err != nil {
				detail = "read recovered termination intent: " + err.Error()
			}
			e.persistTerminal(a.Spec.AttemptID, status, -1, detail)
			return
		}
	}
}
