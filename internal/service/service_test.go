package service

import (
	"context"
	"errors"
	"testing"

	"github.com/gliese129/runq-executor/internal/model"
	"github.com/gliese129/runq-executor/internal/resource"
)

type fakeLedger struct {
	attempt *model.Attempt
	created bool
	err     error
}

func (f *fakeLedger) Admit(context.Context, model.AttemptSpec) (*model.Attempt, bool, error) {
	return f.attempt, f.created, f.err
}
func (*fakeLedger) Get(context.Context, string) (*model.Attempt, error)           { return nil, nil }
func (*fakeLedger) ListActive(context.Context) ([]model.Attempt, error)           { return nil, nil }
func (*fakeLedger) ListAll(context.Context) ([]model.Attempt, error)              { return nil, nil }
func (*fakeLedger) RequestCancel(context.Context, string) (*model.Attempt, error) { return nil, nil }
func (*fakeLedger) CountByStatus(context.Context, model.Status) (int, error)      { return 0, nil }

type fakeRuntime struct{ wakes int }

func (f *fakeRuntime) Wake()                                               { f.wakes++ }
func (*fakeRuntime) CancelNow(context.Context, string) error               { return nil }
func (*fakeRuntime) FreezeSelf(context.Context, model.FreezeRequest) error { return nil }
func (*fakeRuntime) Thaw(context.Context, model.ThawRequest) (model.ThawResult, error) {
	return model.ThawResult{}, nil
}
func (*fakeRuntime) GPUStatus() []resource.GPUState { return nil }
func (*fakeRuntime) FreeGPUCount() int              { return 0 }

func TestAdmissionNotPublishedBeforePersistence(t *testing.T) {
	runtime := &fakeRuntime{}
	ledger := &fakeLedger{err: errors.New("commit failed")}
	svc := New(ledger, runtime)
	if _, _, err := svc.Admit(context.Background(), model.AttemptSpec{}); err == nil {
		t.Fatal("admission unexpectedly succeeded")
	}
	if runtime.wakes != 0 {
		t.Fatalf("queue wakes = %d, want 0 after persistence failure", runtime.wakes)
	}

	ledger.err = nil
	ledger.created = true
	ledger.attempt = &model.Attempt{Spec: model.AttemptSpec{AttemptID: "a1"}}
	if _, _, err := svc.Admit(context.Background(), model.AttemptSpec{}); err != nil {
		t.Fatal(err)
	}
	if runtime.wakes != 1 {
		t.Fatalf("queue wakes = %d, want 1 after commit", runtime.wakes)
	}

	ledger.created = false
	if _, _, err := svc.Admit(context.Background(), model.AttemptSpec{}); err != nil {
		t.Fatal(err)
	}
	if runtime.wakes != 1 {
		t.Fatalf("idempotent replay woke queue; wakes = %d", runtime.wakes)
	}
}
