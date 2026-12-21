package core

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/storage"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

type blockedPauseVM struct {
	*captureVM

	attempts int
}

func (v *blockedPauseVM) DestroyInstance(context.Context, runtime.DestroyTarget) error {
	v.attempts++
	return runtime.ErrReleaseBlocked
}

// Lose the seal reply after publication and block the first reclamation.
type interruptedSleepStorage struct {
	storage.Manager

	sealed string
}

func (m *interruptedSleepStorage) SealSnapshot(ctx context.Context, req storage.SealSnapshotRequest) (storage.SnapshotArtifact, error) {
	art, err := m.Manager.SealSnapshot(ctx, req)
	if err != nil {
		return art, err
	}
	m.sealed = art.SnapshotID
	return storage.SnapshotArtifact{}, context.DeadlineExceeded
}

func (m *interruptedSleepStorage) RemoveSnapshot(context.Context, string) error {
	return os.ErrPermission
}

func TestInterruptedPauseRetainsChargeUntilRemoval(t *testing.T) {
	s, vm, _ := captureFixture(t)
	s.cfg.Runtime = &blockedPauseVM{
		captureVM: vm,
	}
	host := &interruptedSleepStorage{
		Manager: s.cfg.Storage,
	}
	s.cfg.Storage = host
	ctx := t.Context()
	before := s.ledger.Snapshot().StaticDiskBytes
	_, err := s.PauseSandbox(ctx, "a", "pause", types.PauseSandboxRequest{
		SandboxID: "parent",
	})
	sourceCode(t, err, types.ErrCodeOutcomeUnknown)
	box, err := s.sandboxRecord(ctx, "a", "parent")
	sourceOK(t, err)
	if box.Sandbox.State != types.SandboxStateFailed || box.SleepSnapshotID != "" || box.PendingOp != store.PendingOpNone {
		t.Fatal("interrupted pause left a live or bound sandbox")
	}
	dir, err := host.Layout().SnapshotDir(host.sealed)
	sourceOK(t, err)
	_, err = os.Stat(dir)
	sourceOK(t, err)
	if s.ledger.Snapshot().StaticDiskBytes <= before {
		t.Fatal("returned capacity for an undeleted sleep snapshot")
	}
	s.cfg.Storage = host.Manager
	sourceOK(t, s.reclaimSnapshot(ctx, host.sealed))
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) || s.ledger.Snapshot().StaticDiskBytes != before {
		t.Fatal("reclamation left sleep files or a durable charge")
	}
}
