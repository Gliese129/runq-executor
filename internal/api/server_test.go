package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gliese129/runq-executor/internal/model"
	"github.com/gliese129/runq-executor/internal/resource"
	"github.com/gliese129/runq-executor/internal/service"
)

type protocolBackend struct{}

func (protocolBackend) Admit(context.Context, model.AttemptSpec) (*model.Attempt, bool, error) {
	return nil, false, nil
}

type captureBackend struct {
	protocolBackend
	spec model.AttemptSpec
}

type gpuBackend struct {
	protocolBackend
	states []resource.GPUState
}

func (b gpuBackend) GPUs(context.Context) ([]resource.GPUState, error) { return b.states, nil }

func (b *captureBackend) Admit(_ context.Context, spec model.AttemptSpec) (*model.Attempt, bool, error) {
	b.spec = spec
	return &model.Attempt{Spec: spec, Status: model.StatusPending}, true, nil
}
func (protocolBackend) List(context.Context, bool) ([]model.Attempt, error)    { return nil, nil }
func (protocolBackend) Cancel(context.Context, string) (*model.Attempt, error) { return nil, nil }
func (protocolBackend) GPUs(context.Context) ([]resource.GPUState, error)      { return nil, nil }
func (protocolBackend) Health(context.Context) (model.Health, error) {
	return model.Health{Ready: true, ProtocolVersion: service.ProtocolVersion}, nil
}
func (protocolBackend) Capabilities(context.Context) (model.Capabilities, error) {
	return model.Capabilities{ProtocolVersion: service.ProtocolVersion, MinClientProtocol: service.ProtocolVersion}, nil
}
func (protocolBackend) FreezeSelf(context.Context, model.FreezeRequest) error { return nil }
func (protocolBackend) Thaw(context.Context, model.ThawRequest) (model.ThawResult, error) {
	return model.ThawResult{}, nil
}

func TestProtocolNegotiation(t *testing.T) {
	server := NewServer(protocolBackend{}, slog.Default())

	request := httptest.NewRequest(http.MethodGet, "/api/v1/attempts", nil)
	request.Header.Set(ProtocolHeader, "999")
	response := httptest.NewRecorder()
	server.ServeHTTP(response, request)
	if response.Code != http.StatusUpgradeRequired {
		t.Fatalf("unsupported protocol status = %d, want 426", response.Code)
	}
	if got := response.Header().Get(ProtocolHeader); got != service.ProtocolVersion {
		t.Fatalf("response protocol header = %q", got)
	}

	request = httptest.NewRequest(http.MethodGet, "/api/v1/capabilities", nil)
	response = httptest.NewRecorder()
	server.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("capabilities status = %d: %s", response.Code, response.Body.String())
	}
	if got := response.Header().Get(ProtocolHeader); got != service.ProtocolVersion {
		t.Fatalf("capabilities protocol header = %q", got)
	}
}

func TestV1AdmissionAcceptsCurrentRunqMigrationShape(t *testing.T) {
	backend := &captureBackend{}
	server := NewServer(backend, slog.Default())
	dir := t.TempDir()
	body, err := json.Marshal(map[string]any{
		"attempt_id": "task-1-a1",
		"handle":     "old-handle",
		"run_sh":     filepath.Join(dir, "run.sh"),
		"gpus":       1,
		"name":       "display name",
		"project":    "project label",
		"task_dir":   dir,
		"log_path":   filepath.Join(dir, "attempt.log"),
	})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/api/v1/attempts", strings.NewReader(string(body)))
	request.Header.Set(ProtocolHeader, service.ProtocolVersion)
	response := httptest.NewRecorder()
	server.ServeHTTP(response, request)
	if response.Code != http.StatusCreated {
		t.Fatalf("admission status = %d: %s", response.Code, response.Body.String())
	}
	if backend.spec.AttemptID != "task-1-a1" {
		t.Fatalf("attempt id = %q", backend.spec.AttemptID)
	}
	if !strings.HasPrefix(backend.spec.Command, "sh '") {
		t.Fatalf("legacy run_sh was not adapted safely: %q", backend.spec.Command)
	}
}

func TestGPUResponseCarriesNativeAndRunqLabFields(t *testing.T) {
	server := NewServer(gpuBackend{states: []resource.GPUState{{
		Index: 2, Name: "GPU", MemTotal: 1000, MemFree: 400, UtilPct: 75,
		AttemptID: "attempt-1",
	}}}, slog.Default())
	request := httptest.NewRequest(http.MethodGet, "/api/v1/resources/gpus", nil)
	request.Header.Set(ProtocolHeader, service.ProtocolVersion)
	response := httptest.NewRecorder()
	server.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("GPU status = %d: %s", response.Code, response.Body.String())
	}
	var body []map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body) != 1 {
		t.Fatalf("GPU rows = %d, want 1", len(body))
	}
	for key, want := range map[string]any{
		"mem_total": float64(1000), "mem_free": float64(400), "util_pct": float64(75),
		"attempt_id": "attempt-1", "mem_total_mb": float64(1000),
		"mem_used_mb": float64(600), "util_percent": float64(75), "task_id": "attempt-1",
	} {
		if got := body[0][key]; got != want {
			t.Errorf("%s = %#v, want %#v", key, got, want)
		}
	}
}

func TestListenUnixRefusesToReplaceRegularFile(t *testing.T) {
	dir := t.TempDir()
	socketPath := filepath.Join(dir, "runqd.sock")
	if err := os.WriteFile(socketPath, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	server := NewServer(protocolBackend{}, slog.Default())
	err := server.ListenUnix(socketPath, filepath.Join(dir, "runqd.pid"))
	if err == nil || !strings.Contains(err.Error(), "refuse to replace non-socket") {
		t.Fatalf("ListenUnix error = %v", err)
	}
	contents, readErr := os.ReadFile(socketPath)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if string(contents) != "keep" {
		t.Fatalf("regular file was modified: %q", contents)
	}
}

func TestThawWireKeepsRunqLabThresholdAlias(t *testing.T) {
	result := model.ThawResult{Blocked: map[string]model.ThawBlock{
		"attempt-1": {Mount: "/data", FreeBytes: 10, NeededBytes: 20},
	}}
	wire := thawWire(result)
	encoded, err := json.Marshal(wire)
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		Blocked map[string]struct {
			NeededBytes int64 `json:"needed_bytes"`
			Threshold   int64 `json:"threshold"`
		} `json:"blocked"`
	}
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	block := decoded.Blocked["attempt-1"]
	if block.NeededBytes != 20 || block.Threshold != 20 {
		t.Fatalf("thaw block = %+v, want both threshold vocabularies", block)
	}
}
