package cli

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gliese129/runq-executor/internal/api"
	"github.com/gliese129/runq-executor/internal/daemon"
	"github.com/gliese129/runq-executor/internal/model"
	"github.com/gliese129/runq-executor/internal/paths"
	"github.com/gliese129/runq-executor/internal/resource"
	"github.com/gliese129/runq-executor/internal/version"
)

func Run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	resolved, err := paths.Resolve()
	if err != nil {
		return err
	}
	if len(args) == 0 || args[0] == "serve" {
		if len(args) > 1 {
			return fmt.Errorf("usage: runqd serve")
		}
		d, err := daemon.New(resolved)
		if err != nil {
			return err
		}
		return d.Run(ctx)
	}

	client := api.NewClient(resolved.SocketPath)
	switch args[0] {
	case "submit":
		return submit(ctx, client, args[1:], stdout, stderr)
	case "list":
		return list(ctx, client, args[1:], stdout, stderr)
	case "cancel":
		if len(args) != 2 {
			return fmt.Errorf("usage: runqd cancel <attempt_id>")
		}
		return client.Cancel(ctx, args[1])
	case "gpu":
		return gpu(ctx, client, args[1:], stdout)
	case "health":
		if len(args) != 1 {
			return fmt.Errorf("usage: runqd health")
		}
		health, err := client.Health(ctx)
		if err != nil {
			return err
		}
		return json.NewEncoder(stdout).Encode(health)
	case "capabilities":
		if len(args) != 1 {
			return fmt.Errorf("usage: runqd capabilities")
		}
		capabilities, err := client.Capabilities(ctx)
		if err != nil {
			return err
		}
		return json.NewEncoder(stdout).Encode(capabilities)
	case "version":
		if len(args) != 1 {
			return fmt.Errorf("usage: runqd version")
		}
		_, err := fmt.Fprintf(stdout, "runqd %s (commit %s, built %s)\n", version.Version, version.Commit, version.Date)
		return err
	default:
		return fmt.Errorf("unknown command %q (want serve, submit, list, cancel, gpu, health, capabilities, or version)", args[0])
	}
}

func submit(ctx context.Context, client *api.Client, args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("submit", flag.ContinueOnError)
	flags.SetOutput(stderr)
	attemptID := flags.String("attempt-id", "", "immutable idempotency key")
	taskID := flags.String("task-id", "", "business task identifier")
	taskDir := flags.String("task-dir", "", "attempt artifact directory")
	workingDir := flags.String("workdir", "", "process working directory")
	logPath := flags.String("log", "", "combined stdout/stderr path")
	gpus := flags.Int("gpus", 0, "number of GPUs")
	timeout := flags.Int("timeout", 0, "timeout in seconds")
	// Accepted for the runq-lab adapter. These are controller metadata, not
	// execution authority, so runqd deliberately does not persist them.
	_ = flags.String("name", "", "controller display name (compatibility)")
	_ = flags.String("project", "", "controller project label (compatibility)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 1 || *taskDir == "" {
		return fmt.Errorf("usage: runqd submit --task-dir <dir> [flags] <run.sh>")
	}
	resolvedID, err := resolveAttemptID(*attemptID)
	if err != nil {
		return err
	}
	if *taskID == "" {
		*taskID = os.Getenv("RUNQD_TASK_ID")
	}
	attempt, created, err := client.Admit(ctx, model.AttemptSpec{
		AttemptID: resolvedID, TaskID: *taskID, Command: "sh " + shellQuote(flags.Arg(0)),
		WorkingDir: *workingDir, TaskDir: *taskDir, LogPath: *logPath,
		GPUs: *gpus, TimeoutSeconds: *timeout,
	})
	if err != nil {
		return err
	}
	_ = created // both new admission and idempotent replay use the parse-stable receipt
	_, err = fmt.Fprintf(stdout, "submitted %s\n", attempt.Spec.AttemptID)
	return err
}

func list(ctx context.Context, client *api.Client, args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("list", flag.ContinueOnError)
	flags.SetOutput(stderr)
	all := flags.Bool("all", false, "include terminal attempts")
	jsonOutput := flags.Bool("json", false, "print JSON")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("usage: runqd list [--all] [--json]")
	}
	attempts, err := client.List(ctx, !*all)
	if err != nil {
		return err
	}
	if *jsonOutput {
		return json.NewEncoder(stdout).Encode(attempts)
	}
	for _, attempt := range attempts {
		_, _ = fmt.Fprintf(stdout, "%s %s\n",
			attempt.Spec.AttemptID, adapterStatus(attempt.Status))
	}
	return nil
}

func gpu(ctx context.Context, client *api.Client, args []string, stdout io.Writer) error {
	if len(args) > 1 || (len(args) == 1 && args[0] != "--json") {
		return fmt.Errorf("usage: runqd gpu [--json]")
	}
	states, err := client.GPUs(ctx)
	if err != nil {
		return err
	}
	if len(args) == 1 {
		return json.NewEncoder(stdout).Encode(gpuCompatibility(states))
	}
	for _, gpu := range states {
		owner := gpu.AttemptID
		if owner == "" {
			owner = "free"
		}
		_, _ = fmt.Fprintf(stdout, "%d\t%s\t%s\t%d MiB free\t%d%%\n", gpu.Index, gpu.Name, owner, gpu.MemFree, gpu.UtilPct)
	}
	return nil
}

func newAttemptID() (string, error) {
	random := make([]byte, 8)
	if _, err := rand.Read(random); err != nil {
		return "", fmt.Errorf("generate attempt id: %w", err)
	}
	return fmt.Sprintf("attempt-%d-%s", time.Now().UTC().UnixMilli(), hex.EncodeToString(random)), nil
}

func resolveAttemptID(flagValue string) (string, error) {
	for _, value := range []string{flagValue, os.Getenv("RUNQD_ATTEMPT_ID"), os.Getenv("RUNQ_SUBMIT_HANDLE")} {
		if value = strings.TrimSpace(value); value != "" {
			return value, nil
		}
	}
	return newAttemptID()
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'"
}

func adapterStatus(status model.Status) string {
	switch status {
	case model.StatusStarting:
		return "PENDING"
	case model.StatusCanceled:
		return "KILLED"
	default:
		return strings.ToUpper(string(status))
	}
}

type compatibilityGPU struct {
	Index       int    `json:"index"`
	Name        string `json:"name"`
	MemTotalMB  int    `json:"mem_total_mb"`
	MemUsedMB   int    `json:"mem_used_mb"`
	UtilPercent int    `json:"util_percent"`
	TaskID      string `json:"task_id,omitempty"`
}

func gpuCompatibility(states []resource.GPUState) []compatibilityGPU {
	out := make([]compatibilityGPU, 0, len(states))
	for _, state := range states {
		out = append(out, compatibilityGPU{
			Index: state.Index, Name: state.Name, MemTotalMB: state.MemTotal,
			MemUsedMB:   state.MemTotal - state.MemFree,
			UtilPercent: state.UtilPct, TaskID: state.AttemptID,
		})
	}
	return out
}

func joinInts(values []int) string {
	parts := make([]string, len(values))
	for i, value := range values {
		parts[i] = strconv.Itoa(value)
	}
	return strings.Join(parts, ",")
}
