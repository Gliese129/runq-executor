package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gliese129/runq-executor/internal/model"
	"github.com/gliese129/runq-executor/internal/resource"
	"github.com/gliese129/runq-executor/internal/service"
	"github.com/gliese129/runq-executor/internal/store"
)

const (
	ProtocolHeader = "X-Runqd-Protocol"
	canonicalBase  = "/api/v1"
)

var ErrAlreadyRunning = errors.New("runqd is already accepting connections")

type Backend interface {
	Admit(context.Context, model.AttemptSpec) (*model.Attempt, bool, error)
	List(context.Context, bool) ([]model.Attempt, error)
	Cancel(context.Context, string) (*model.Attempt, error)
	GPUs(context.Context) ([]resource.GPUState, error)
	Health(context.Context) (model.Health, error)
	Capabilities(context.Context) (model.Capabilities, error)
	FreezeSelf(context.Context, model.FreezeRequest) error
	Thaw(context.Context, model.ThawRequest) (model.ThawResult, error)
}

type Server struct {
	backend Backend
	logger  *slog.Logger
	http    *http.Server

	mu       sync.Mutex
	listener net.Listener
	socket   string
	pidPath  string
}

func NewServer(backend Backend, logger *slog.Logger) *Server {
	s := &Server{backend: backend, logger: logger}
	s.http = &http.Server{
		Handler:           s,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set(ProtocolHeader, service.ProtocolVersion)
	path := r.URL.Path

	if path == canonicalBase+"/health" && r.Method == http.MethodGet {
		s.handleHealth(w, r)
		return
	}
	if path == canonicalBase+"/capabilities" && r.Method == http.MethodGet {
		s.handleCapabilities(w, r)
		return
	}
	if strings.HasPrefix(path, canonicalBase+"/") && !s.negotiate(w, r) {
		return
	}
	switch {
	case path == canonicalBase+"/attempts" && r.Method == http.MethodPost:
		s.handleAdmission(w, r, false)
	case path == canonicalBase+"/attempts" && r.Method == http.MethodGet:
		s.handleList(w, r, false)
	case strings.HasPrefix(path, canonicalBase+"/attempts/") && strings.HasSuffix(path, "/cancel") && r.Method == http.MethodPost:
		s.handleCancel(w, r, canonicalBase+"/attempts/")
	case path == canonicalBase+"/resources/gpus" && r.Method == http.MethodGet:
		s.handleGPUs(w, r)
	case path == canonicalBase+"/thaw" && r.Method == http.MethodPost:
		s.handleThaw(w, r)
	case path == canonicalBase+"/internal/freeze-self" && r.Method == http.MethodPost:
		s.handleFreezeSelf(w, r)

	// Migration shims for the mixed-repository protocol.
	case path == "/api/sbatch" && r.Method == http.MethodPost:
		s.handleAdmission(w, r, true)
	case path == "/api/squeue" && r.Method == http.MethodGet:
		s.handleList(w, r, true)
	case strings.HasPrefix(path, "/api/tasks/") && strings.HasSuffix(path, "/kill") && r.Method == http.MethodPost:
		s.handleCancel(w, r, "/api/tasks/")
	case path == "/api/gpu" && r.Method == http.MethodGet:
		s.handleGPUs(w, r)
	case path == "/api/status" && r.Method == http.MethodGet:
		s.handleHealth(w, r)
	case path == "/api/thaw" && r.Method == http.MethodPost:
		s.handleThaw(w, r)
	case path == "/api/internal/freeze-self" && r.Method == http.MethodPost:
		s.handleFreezeSelf(w, r)
	default:
		writeError(w, http.StatusNotFound, "route not found")
	}
}

func (s *Server) negotiate(w http.ResponseWriter, r *http.Request) bool {
	requested := strings.TrimSpace(r.Header.Get(ProtocolHeader))
	if requested == "" || requested == service.ProtocolVersion {
		return true
	}
	writeJSON(w, http.StatusUpgradeRequired, map[string]any{
		"error":     "unsupported runqd protocol version",
		"requested": requested,
		"supported": []string{service.ProtocolVersion},
	})
	return false
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	health, err := s.backend.Health(r.Context())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, health)
}

func (s *Server) handleCapabilities(w http.ResponseWriter, r *http.Request) {
	capabilities, err := s.backend.Capabilities(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, capabilities)
}

type admissionWire struct {
	AttemptID      string            `json:"attempt_id"`
	SubmitHandle   string            `json:"submit_handle"`
	Handle         string            `json:"handle"`
	TaskID         string            `json:"task_id"`
	RunSH          string            `json:"run_sh"`
	Command        string            `json:"command"`
	WorkingDir     string            `json:"working_dir"`
	TaskDir        string            `json:"task_dir"`
	LogPath        string            `json:"log_path"`
	GPUs           int               `json:"gpus"`
	Timeout        int               `json:"timeout"`
	TimeoutSeconds int               `json:"timeout_seconds"`
	Environment    map[string]string `json:"environment"`
	Name           string            `json:"name"`
	Project        string            `json:"project"`
}

func (s *Server) handleAdmission(w http.ResponseWriter, r *http.Request, _ bool) {
	var input admissionWire
	if err := decodeJSON(r, &input); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	id := input.AttemptID
	if id == "" {
		id = input.SubmitHandle
	}
	if id == "" {
		id = input.Handle
	}
	command := input.Command
	if command == "" && input.RunSH != "" {
		command = "sh " + shellQuote(input.RunSH)
	}
	timeout := input.TimeoutSeconds
	if timeout == 0 {
		timeout = input.Timeout
	}
	spec := model.AttemptSpec{
		AttemptID: id, TaskID: input.TaskID, Command: command,
		WorkingDir: input.WorkingDir, TaskDir: input.TaskDir,
		LogPath: input.LogPath, GPUs: input.GPUs,
		TimeoutSeconds: timeout, Environment: input.Environment,
	}
	attempt, created, err := s.backend.Admit(r.Context(), spec)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, store.ErrConflict) {
			status = http.StatusConflict
		}
		writeError(w, status, err.Error())
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, map[string]any{
		"attempt_id": attempt.Spec.AttemptID,
		"task_id":    attempt.Spec.TaskID,
		"created":    created,
		"attempt":    attempt,
	})
}

func (s *Server) handleList(w http.ResponseWriter, r *http.Request, _ bool) {
	active := true
	if value := r.URL.Query().Get("active"); value == "false" || value == "0" {
		active = false
	}
	attempts, err := s.backend.List(r.Context(), active)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	type item struct {
		ID              string       `json:"id"`
		AttemptID       string       `json:"attempt_id"`
		TaskID          string       `json:"task_id"`
		Status          model.Status `json:"status"`
		PID             int          `json:"pid,omitempty"`
		GPUIndices      []int        `json:"gpu_indices,omitempty"`
		Frozen          bool         `json:"frozen"`
		CancelRequested bool         `json:"cancel_requested"`
	}
	items := make([]item, 0, len(attempts))
	for _, attempt := range attempts {
		items = append(items, item{
			ID: attempt.Spec.AttemptID, AttemptID: attempt.Spec.AttemptID,
			TaskID: attempt.Spec.TaskID, Status: attempt.Status, PID: attempt.PID,
			GPUIndices: attempt.GPUIndices, Frozen: attempt.Frozen,
			CancelRequested: attempt.CancelRequested,
		})
	}
	writeJSON(w, http.StatusOK, items)
}

func (s *Server) handleCancel(w http.ResponseWriter, r *http.Request, prefix string) {
	escaped := r.URL.EscapedPath()
	escapedPrefix := prefix
	escapedSuffix := "/cancel"
	if strings.HasSuffix(prefix, "/tasks/") {
		escapedSuffix = "/kill"
	}
	rawID := strings.TrimSuffix(strings.TrimPrefix(escaped, escapedPrefix), escapedSuffix)
	id, err := url.PathUnescape(rawID)
	if err != nil || id == "" {
		writeError(w, http.StatusBadRequest, "invalid attempt id")
		return
	}
	attempt, err := s.backend.Cancel(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if attempt == nil {
		writeError(w, http.StatusNotFound, "attempt not found")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"attempt_id":       id,
		"status":           attempt.Status,
		"cancel_requested": attempt.CancelRequested,
	})
}

func (s *Server) handleGPUs(w http.ResponseWriter, r *http.Request) {
	gpus, err := s.backend.GPUs(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	// Publish the native runqd fields and the runq-lab adapter fields together.
	// Each client ignores the vocabulary it does not consume, so the split can
	// be rolled out independently without an intermediate compatibility binary.
	type gpuWire struct {
		Index       int    `json:"index"`
		Name        string `json:"name"`
		MemTotal    int    `json:"mem_total"`
		MemFree     int    `json:"mem_free"`
		UtilPct     int    `json:"util_pct"`
		AttemptID   string `json:"attempt_id,omitempty"`
		MemTotalMB  int    `json:"mem_total_mb"`
		MemUsedMB   int    `json:"mem_used_mb"`
		UtilPercent int    `json:"util_percent"`
		TaskID      string `json:"task_id,omitempty"`
	}
	items := make([]gpuWire, 0, len(gpus))
	for _, gpu := range gpus {
		items = append(items, gpuWire{
			Index: gpu.Index, Name: gpu.Name,
			MemTotal: gpu.MemTotal, MemFree: gpu.MemFree, UtilPct: gpu.UtilPct,
			AttemptID: gpu.AttemptID, MemTotalMB: gpu.MemTotal,
			MemUsedMB: gpu.MemTotal - gpu.MemFree, UtilPercent: gpu.UtilPct,
			TaskID: gpu.AttemptID,
		})
	}
	writeJSON(w, http.StatusOK, items)
}

func (s *Server) handleFreezeSelf(w http.ResponseWriter, r *http.Request) {
	var req model.FreezeRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.AttemptID == "" {
		req.AttemptID = req.LegacyTaskID
	}
	if req.NeededBytes == 0 {
		req.NeededBytes = req.LegacyNeededEst
	}
	if req.AttemptID == "" {
		writeError(w, http.StatusBadRequest, "attempt_id is required")
		return
	}
	if err := s.backend.FreezeSelf(r.Context(), req); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"attempt_id": req.AttemptID, "frozen": true})
}

func (s *Server) handleThaw(w http.ResponseWriter, r *http.Request) {
	var req model.ThawRequest
	if r.ContentLength != 0 {
		if err := decodeJSON(r, &req); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	if r.URL.Query().Get("force") == "true" {
		req.Force = true
	}
	result, err := s.backend.Thaw(r.Context(), req)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error(), "result": thawWire(result)})
		return
	}
	writeJSON(w, http.StatusOK, thawWire(result))
}

func thawWire(result model.ThawResult) map[string]any {
	type blockedWire struct {
		Mount       string `json:"mount"`
		FreeBytes   int64  `json:"free_bytes"`
		NeededBytes int64  `json:"needed_bytes"`
		Threshold   int64  `json:"threshold"`
	}
	blocked := make(map[string]blockedWire, len(result.Blocked))
	for id, item := range result.Blocked {
		blocked[id] = blockedWire{
			Mount: item.Mount, FreeBytes: item.FreeBytes,
			NeededBytes: item.NeededBytes, Threshold: item.NeededBytes,
		}
	}
	out := map[string]any{"thawed": result.Thawed}
	if len(blocked) > 0 {
		out["blocked"] = blocked
	}
	if len(result.Failed) > 0 {
		out["failed"] = result.Failed
	}
	return out
}

func decodeJSON(r *http.Request, target any) error {
	decoder := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("decode request: %w", err)
	}
	return nil
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'"
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func (s *Server) ListenUnix(socketPath, pidPath string) error {
	if err := os.MkdirAll(filepath.Dir(socketPath), 0o755); err != nil {
		return fmt.Errorf("create socket directory: %w", err)
	}
	if info, err := os.Lstat(socketPath); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return fmt.Errorf("refuse to replace non-socket path %s", socketPath)
		}
		conn, dialErr := net.DialTimeout("unix", socketPath, 250*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			return ErrAlreadyRunning
		}
		if err := os.Remove(socketPath); err != nil {
			return fmt.Errorf("remove stale socket: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("inspect socket path: %w", err)
	}
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		return fmt.Errorf("listen on unix socket: %w", err)
	}
	if err := os.Chmod(socketPath, 0o660); err != nil {
		_ = listener.Close()
		_ = os.Remove(socketPath)
		return fmt.Errorf("set socket permissions: %w", err)
	}
	if err := writePID(pidPath); err != nil {
		_ = listener.Close()
		_ = os.Remove(socketPath)
		return err
	}
	s.mu.Lock()
	s.listener = listener
	s.socket = socketPath
	s.pidPath = pidPath
	s.mu.Unlock()
	go func() {
		if err := s.http.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.logger.Error("HTTP server stopped", "error", err)
		}
	}()
	return nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	err := s.http.Shutdown(ctx)
	s.mu.Lock()
	socket, pidPath := s.socket, s.pidPath
	s.mu.Unlock()
	if socket != "" {
		_ = os.Remove(socket)
	}
	if pidPath != "" {
		_ = os.Remove(pidPath)
	}
	return err
}

func writePID(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create PID directory: %w", err)
	}
	temporary, err := os.CreateTemp(filepath.Dir(path), ".runqd-pid-")
	if err != nil {
		return fmt.Errorf("create PID file: %w", err)
	}
	name := temporary.Name()
	defer os.Remove(name)
	if _, err := fmt.Fprintf(temporary, "%d\n", os.Getpid()); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("write PID file: %w", err)
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("sync PID file: %w", err)
	}
	if err := temporary.Close(); err != nil {
		return fmt.Errorf("close PID file: %w", err)
	}
	if err := os.Chmod(name, 0o644); err != nil {
		return fmt.Errorf("set PID file permissions: %w", err)
	}
	if err := os.Rename(name, path); err != nil {
		return fmt.Errorf("publish PID file: %w", err)
	}
	return nil
}
