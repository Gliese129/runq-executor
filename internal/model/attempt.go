package model

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"
)

type Status string

const (
	StatusPending  Status = "pending"
	StatusStarting Status = "starting"
	StatusRunning  Status = "running"
	StatusUnknown  Status = "unknown"
	StatusSuccess  Status = "success"
	StatusFailed   Status = "failed"
	StatusCanceled Status = "canceled"
)

func (s Status) Active() bool {
	switch s {
	case StatusPending, StatusStarting, StatusRunning, StatusUnknown:
		return true
	default:
		return false
	}
}

func (s Status) Terminal() bool { return !s.Active() }

type AttemptSpec struct {
	AttemptID      string            `json:"attempt_id"`
	TaskID         string            `json:"task_id"`
	Command        string            `json:"command"`
	WorkingDir     string            `json:"working_dir"`
	TaskDir        string            `json:"task_dir"`
	LogPath        string            `json:"log_path"`
	GPUs           int               `json:"gpus"`
	TimeoutSeconds int               `json:"timeout_seconds,omitempty"`
	Environment    map[string]string `json:"environment,omitempty"`
}

func (s AttemptSpec) Normalize() (AttemptSpec, error) {
	s.AttemptID = strings.TrimSpace(s.AttemptID)
	s.TaskID = strings.TrimSpace(s.TaskID)
	s.Command = strings.TrimSpace(s.Command)
	if s.AttemptID == "" {
		return AttemptSpec{}, errors.New("attempt_id is required")
	}
	if len(s.AttemptID) > 256 || strings.ContainsAny(s.AttemptID, "\x00\r\n") {
		return AttemptSpec{}, errors.New("attempt_id must be at most 256 characters and contain no control line breaks")
	}
	if s.TaskID == "" {
		s.TaskID = s.AttemptID
	}
	if s.Command == "" {
		return AttemptSpec{}, errors.New("command is required")
	}
	if s.GPUs < 0 {
		return AttemptSpec{}, errors.New("gpus must be non-negative")
	}
	if s.TimeoutSeconds < 0 {
		return AttemptSpec{}, errors.New("timeout_seconds must be non-negative")
	}
	if s.TaskDir == "" {
		return AttemptSpec{}, errors.New("task_dir is required")
	}
	var err error
	s.TaskDir, err = cleanAbsolute("task_dir", s.TaskDir)
	if err != nil {
		return AttemptSpec{}, err
	}
	if s.WorkingDir == "" {
		s.WorkingDir = s.TaskDir
	}
	s.WorkingDir, err = cleanAbsolute("working_dir", s.WorkingDir)
	if err != nil {
		return AttemptSpec{}, err
	}
	if s.LogPath == "" {
		s.LogPath = filepath.Join(s.TaskDir, "runqd.log")
	}
	s.LogPath, err = cleanAbsolute("log_path", s.LogPath)
	if err != nil {
		return AttemptSpec{}, err
	}
	if s.Environment == nil {
		s.Environment = map[string]string{}
	}
	for key := range s.Environment {
		if key == "" || strings.ContainsAny(key, "=\x00") {
			return AttemptSpec{}, fmt.Errorf("invalid environment key %q", key)
		}
	}
	return s, nil
}

func cleanAbsolute(name, value string) (string, error) {
	abs, err := filepath.Abs(value)
	if err != nil {
		return "", fmt.Errorf("resolve %s: %w", name, err)
	}
	return filepath.Clean(abs), nil
}

func (s AttemptSpec) Digest() (string, error) {
	normalized, err := s.Normalize()
	if err != nil {
		return "", err
	}
	b, err := json.Marshal(normalized)
	if err != nil {
		return "", fmt.Errorf("encode normalized attempt spec: %w", err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

type Attempt struct {
	Spec              AttemptSpec `json:"spec"`
	SpecDigest        string      `json:"spec_digest"`
	Status            Status      `json:"status"`
	GPUIndices        []int       `json:"gpu_indices,omitempty"`
	PID               int         `json:"pid,omitempty"`
	ProcessStartedAt  time.Time   `json:"process_started_at,omitempty"`
	CancelRequested   bool        `json:"cancel_requested"`
	TerminationReason string      `json:"termination_reason,omitempty"`
	Frozen            bool        `json:"frozen"`
	FreezeMount       string      `json:"freeze_mount,omitempty"`
	FreezeNeededBytes int64       `json:"freeze_needed_bytes,omitempty"`
	ExitCode          *int        `json:"exit_code,omitempty"`
	FailureDetail     string      `json:"failure_detail,omitempty"`
	CreatedAt         time.Time   `json:"created_at"`
	UpdatedAt         time.Time   `json:"updated_at"`
	StartedAt         *time.Time  `json:"started_at,omitempty"`
	FinishedAt        *time.Time  `json:"finished_at,omitempty"`
}

type Health struct {
	Ready           bool   `json:"ready"`
	ProtocolVersion string `json:"protocol_version"`
	Pending         int    `json:"pending"`
	Running         int    `json:"running"`
	Unknown         int    `json:"unknown"`
	GPUsFree        int    `json:"gpus_free"`
}

type Capabilities struct {
	ProtocolVersion   string   `json:"protocol_version"`
	MinClientProtocol string   `json:"min_client_protocol"`
	Features          []string `json:"features"`
}

type FreezeRequest struct {
	AttemptID       string `json:"attempt_id"`
	LegacyTaskID    string `json:"task_id,omitempty"`
	FreeBytes       int64  `json:"free_bytes,omitempty"`
	NeededBytes     int64  `json:"needed_bytes,omitempty"`
	LegacyNeededEst int64  `json:"needed_est,omitempty"`
	Mount           string `json:"mount,omitempty"`
}

type ThawRequest struct {
	AttemptIDs []string `json:"attempt_ids,omitempty"`
	Force      bool     `json:"force,omitempty"`
}

type ThawBlock struct {
	Mount       string `json:"mount"`
	FreeBytes   int64  `json:"free_bytes"`
	NeededBytes int64  `json:"needed_bytes"`
}

type ThawResult struct {
	Thawed  []string             `json:"thawed"`
	Blocked map[string]ThawBlock `json:"blocked,omitempty"`
	Failed  map[string]string    `json:"failed,omitempty"`
}
