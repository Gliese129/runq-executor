package service

import (
	"context"
	"fmt"

	"github.com/gliese129/runq-executor/internal/model"
	"github.com/gliese129/runq-executor/internal/resource"
)

const ProtocolVersion = "1"

type Ledger interface {
	Admit(context.Context, model.AttemptSpec) (*model.Attempt, bool, error)
	Get(context.Context, string) (*model.Attempt, error)
	ListActive(context.Context) ([]model.Attempt, error)
	ListAll(context.Context) ([]model.Attempt, error)
	RequestCancel(context.Context, string) (*model.Attempt, error)
	CountByStatus(context.Context, model.Status) (int, error)
}

type Runtime interface {
	Wake()
	CancelNow(context.Context, string) error
	FreezeSelf(context.Context, model.FreezeRequest) error
	Thaw(context.Context, model.ThawRequest) (model.ThawResult, error)
	GPUStatus() []resource.GPUState
	FreeGPUCount() int
}

type Service struct {
	ledger  Ledger
	runtime Runtime
}

func New(ledger Ledger, runtime Runtime) *Service {
	return &Service{ledger: ledger, runtime: runtime}
}

func (s *Service) Admit(ctx context.Context, spec model.AttemptSpec) (*model.Attempt, bool, error) {
	attempt, created, err := s.ledger.Admit(ctx, spec)
	if err != nil {
		return nil, false, err
	}
	// Persistence is the publication boundary. The queue is notified only
	// after the atomic job+attempt transaction committed successfully.
	if created {
		s.runtime.Wake()
	}
	return attempt, created, nil
}

func (s *Service) List(ctx context.Context, active bool) ([]model.Attempt, error) {
	if active {
		return s.ledger.ListActive(ctx)
	}
	return s.ledger.ListAll(ctx)
}

func (s *Service) Cancel(ctx context.Context, id string) (*model.Attempt, error) {
	attempt, err := s.ledger.RequestCancel(ctx, id)
	if err != nil || attempt == nil {
		return attempt, err
	}
	if attempt.Status.Active() {
		if err := s.runtime.CancelNow(ctx, id); err != nil {
			return nil, fmt.Errorf("cancellation intent persisted but process signal failed: %w", err)
		}
	}
	return s.ledger.Get(ctx, id)
}

func (s *Service) FreezeSelf(ctx context.Context, req model.FreezeRequest) error {
	return s.runtime.FreezeSelf(ctx, req)
}

func (s *Service) Thaw(ctx context.Context, req model.ThawRequest) (model.ThawResult, error) {
	return s.runtime.Thaw(ctx, req)
}

func (s *Service) GPUs(context.Context) ([]resource.GPUState, error) {
	return s.runtime.GPUStatus(), nil
}

func (s *Service) Health(ctx context.Context) (model.Health, error) {
	pending, err := s.ledger.CountByStatus(ctx, model.StatusPending)
	if err != nil {
		return model.Health{}, err
	}
	starting, err := s.ledger.CountByStatus(ctx, model.StatusStarting)
	if err != nil {
		return model.Health{}, err
	}
	running, err := s.ledger.CountByStatus(ctx, model.StatusRunning)
	if err != nil {
		return model.Health{}, err
	}
	unknown, err := s.ledger.CountByStatus(ctx, model.StatusUnknown)
	if err != nil {
		return model.Health{}, err
	}
	return model.Health{
		Ready: true, ProtocolVersion: ProtocolVersion,
		Pending: pending + starting, Running: running, Unknown: unknown,
		GPUsFree: s.runtime.FreeGPUCount(),
	}, nil
}

func (s *Service) Capabilities(context.Context) (model.Capabilities, error) {
	return model.Capabilities{
		ProtocolVersion:   ProtocolVersion,
		MinClientProtocol: ProtocolVersion,
		Features: []string{
			"immutable_attempt_admission",
			"idempotent_admission",
			"active_attempt_list",
			"cancel_intent",
			"freeze_thaw",
			"gpu_resources",
			"restart_recovery",
		},
	}, nil
}
