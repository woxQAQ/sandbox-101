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

func TestPauseCommitsDespiteBlockedRelease(t *testing.T) {
	s, vm, parent := captureFixture(t)
	blocked := &blockedPauseVM{
		captureVM: vm,
	}
	s.cfg.Runtime = blocked
	ctx := t.Context()
	before := s.ledger.Snapshot()
	ticket, err := s.gates.GetOrCreate("parent").Admit(ctx, "parent")
	sourceOK(t, err)
	defer ticket.Release()
	vm.save = func() error {
		if !vm.revoked || ticket.Context.Err() == nil {
			return errors.New("saving a reachable VM")
		}
		return nil
	}
	req := types.PauseSandboxRequest{
		SandboxID:        "parent",
		ExpectedRevision: parent.Sandbox.Revision,
	}
	paused, err := s.PauseSandbox(ctx, "a", "pause", req)
	sourceOK(t, err)
	replay, err := s.PauseSandbox(ctx, "a", "pause", req)
	sourceOK(t, err)
	if paused.State != types.SandboxStatePaused || !vm.paused {
		t.Fatal("pause returned before stopping the VM")
	}
	if paused.Revision != req.ExpectedRevision+1 || replay.Revision != paused.Revision || blocked.attempts != 1 {
		t.Fatal("pause did not commit exactly once with the VM stopped")
	}
	box, err := s.sandboxRecord(ctx, "a", "parent")
	sourceOK(t, err)
	t.Cleanup(func() {
		sourceOK(t, s.cfg.Storage.RemoveSnapshot(context.Background(), box.SleepSnapshotID))
	})
	_, err = s.GetSnapshot(ctx, "a", box.SleepSnapshotID)
	sourceCode(t, err, types.ErrCodeNotFound)
	var sleep store.SnapshotRecord
	sourceOK(t, s.db.ReadTx(ctx, func(r store.Reader) error {
		inst, err := r.GetInstance("instance")
		if err != nil {
			return err
		}
		if inst.State != store.InstanceStateReleasing {
			return errors.New("lost blocked instance")
		}
		sleep, err = r.GetInternalSnapshot(box.SleepSnapshotID)
		return err
	}))
	want := before.Committed
	want.DiskBytes += sleep.Snapshot.SizeBytes
	if sleep.Snapshot.State != types.SnapshotStateReady || s.ledger.Snapshot().Committed != want {
		t.Fatal("sleep snapshot and blocked instance must both remain charged")
	}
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
