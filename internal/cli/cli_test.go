package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gliese129/runq-executor/internal/daemon"
	"github.com/gliese129/runq-executor/internal/model"
	"github.com/gliese129/runq-executor/internal/paths"
	"github.com/gliese129/runq-executor/internal/resource"
)

func TestResolveAttemptIDUsesRunqSubmitHandle(t *testing.T) {
	t.Setenv("RUNQD_ATTEMPT_ID", "")
	t.Setenv("RUNQ_SUBMIT_HANDLE", "stable-handle")
	id, err := resolveAttemptID("")
	if err != nil {
		t.Fatal(err)
	}
	if id != "stable-handle" {
		t.Fatalf("attempt id = %q, want stable-handle", id)
	}
	if id, err = resolveAttemptID("flag-wins"); err != nil || id != "flag-wins" {
		t.Fatalf("flag precedence = %q, %v", id, err)
	}
}

func TestRunqAdapterVocabulary(t *testing.T) {
	for status, want := range map[model.Status]string{
		model.StatusPending: "PENDING", model.StatusStarting: "PENDING",
		model.StatusRunning: "RUNNING", model.StatusUnknown: "UNKNOWN",
		model.StatusSuccess: "SUCCESS", model.StatusFailed: "FAILED",
		model.StatusCanceled: "KILLED",
	} {
		if got := adapterStatus(status); got != want {
			t.Errorf("adapterStatus(%s) = %q, want %q", status, got, want)
		}
	}
}

func TestGPUCompatibilityProjection(t *testing.T) {
	got := gpuCompatibility([]resource.GPUState{{
		Index: 1, Name: "GPU", MemTotal: 1000, MemFree: 250,
		UtilPct: 80, AttemptID: "attempt-1",
	}})
	if len(got) != 1 || got[0].MemTotalMB != 1000 || got[0].MemUsedMB != 750 ||
		got[0].UtilPercent != 80 || got[0].TaskID != "attempt-1" {
		t.Fatalf("compatibility projection = %+v", got)
	}
}

func TestShellQuotePreservesRunScriptPathAsOneArgument(t *testing.T) {
	if got, want := shellQuote("/tmp/a b/it's run.sh"), "'/tmp/a b/it'\"'\"'s run.sh'"; got != want {
		t.Fatalf("shellQuote = %q, want %q", got, want)
	}
}

func TestRunqLabAdapterEndToEnd(t *testing.T) {
	tempBase := "/private/tmp"
	if info, statErr := os.Stat(tempBase); statErr != nil || !info.IsDir() {
		tempBase = ""
	}
	dataDir, err := os.MkdirTemp(tempBase, "runqd-e2e-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dataDir) })
	t.Setenv("RUNQD_DATA_DIR", dataDir)
	// Keep the Unix socket below the platform path-length limit; t.TempDir's
	// test-name component can itself exceed that limit on macOS.
	socketPath := filepath.Join(dataDir, "s")
	t.Setenv("RUNQD_SOCKET", socketPath)
	t.Setenv("RUNQD_ATTEMPT_ID", "")
	t.Setenv("RUNQ_SUBMIT_HANDLE", "task-1-a0")
	resolved, err := paths.Resolve()
	if err != nil {
		t.Fatal(err)
	}
	d, err := daemon.New(resolved)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- d.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-errCh:
			if err != nil && !errors.Is(err, syscall.EPERM) {
				t.Errorf("daemon shutdown: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Error("daemon did not stop")
		}
	})
	waitCLI(t, 3*time.Second, func() bool {
		select {
		case err := <-errCh:
			errCh <- err
			if errors.Is(err, syscall.EPERM) {
				t.Skip("sandbox does not permit Unix-socket listeners")
			}
			t.Fatalf("daemon exited before readiness: %v", err)
		default:
		}
		conn, err := net.DialTimeout("unix", resolved.SocketPath, 25*time.Millisecond)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	})

	taskDir := filepath.Join(t.TempDir(), "task dir")
	if err := os.MkdirAll(taskDir, 0o755); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(taskDir, "released")
	runSH := filepath.Join(taskDir, "run script.sh")
	script := "#!/bin/sh\nprintf released > " + shellQuote(marker) + "\nwhile :; do sleep 1; done\n"
	if err := os.WriteFile(runSH, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(taskDir, "attempt.log")
	args := []string{
		"submit", "--gpus", "0", "--task-id", "task-1", "--task-dir", taskDir,
		"--name", "display", "--project", "project", "--log", logPath, runSH,
	}
	for i := 0; i < 2; i++ {
		var stdout, stderr bytes.Buffer
		if err := Run(context.Background(), args, &stdout, &stderr); err != nil {
			t.Fatalf("submit #%d: %v (stderr %q)", i+1, err, stderr.String())
		}
		if got := strings.TrimSpace(stdout.String()); got != "submitted task-1-a0" {
			t.Fatalf("submit receipt #%d = %q", i+1, got)
		}
	}
	waitCLI(t, 3*time.Second, func() bool {
		_, err := os.Stat(marker)
		return err == nil
	})

	var listOut bytes.Buffer
	if err := Run(context.Background(), []string{"list"}, &listOut, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	fields := strings.Fields(listOut.String())
	if len(fields) != 2 || fields[0] != "task-1-a0" || (fields[1] != "PENDING" && fields[1] != "RUNNING") {
		t.Fatalf("adapter list = %q", listOut.String())
	}

	var gpuOut bytes.Buffer
	if err := Run(context.Background(), []string{"gpu", "--json"}, &gpuOut, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	var gpuRows []compatibilityGPU
	if err := json.Unmarshal(gpuOut.Bytes(), &gpuRows); err != nil {
		t.Fatalf("GPU JSON = %q: %v", gpuOut.String(), err)
	}

	if err := Run(context.Background(), []string{"cancel", "task-1-a0"}, &bytes.Buffer{}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	waitCLI(t, 3*time.Second, func() bool {
		var out bytes.Buffer
		if err := Run(context.Background(), []string{"list", "--all"}, &out, &bytes.Buffer{}); err != nil {
			return false
		}
		return strings.TrimSpace(out.String()) == "task-1-a0 KILLED"
	})
}

func waitCLI(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition was not satisfied before timeout")
}
