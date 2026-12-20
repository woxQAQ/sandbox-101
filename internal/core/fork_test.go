package core

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

func TestForkPrivateBackingLifetime(t *testing.T) {
	ctx := t.Context()
	s, h, req := newLifecycle(t)
	parent := coldSandbox(t, s, h, req)
	before := s.ledger.Snapshot()
	fork := types.ForkSandboxRequest{
		ParentSandboxID: parent.ID,
		TTLSeconds:      90,
	}
	_, err := s.ForkSandbox(ctx, "other", "fork", fork)
	sourceCode(t, err, types.ErrCodeNotFound)
	// Leave room for the writable disk but not the private memory image.
	hold, err := s.ledger.Reserve(types.Capacity{
		DiskBytes: before.RawFree.DiskBytes - shapeCapacity(parent.Shape).DiskBytes,
	})
	sourceOK(t, err)
	_, err = s.ForkSandbox(ctx, "a", "fork", fork)
	sourceCode(t, err, types.ErrCodeExhausted)
	h.expect(t)
	s.ledger.Release(hold)
	child, err := s.ForkSandbox(ctx, "a", "fork", fork)
	sourceOK(t, err)
	var inst store.InstanceRecord
	sourceOK(t, s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		inst, err = r.GetLiveInstanceForSandbox(child.ID)
		return err
	}))
	disk, err := h.Layout().InstanceWritablePath(inst.ID)
	sourceOK(t, err)
	dir := filepath.Join(filepath.Dir(disk), "backing")
	files, err := os.ReadDir(dir)
	sourceOK(t, err)
	var size uint64
	for _, file := range files {
		info, err := file.Info()
		sourceOK(t, err)
		size += uint64(info.Size())
	}
	if size == 0 || inst.BackingBytes != size || inst.SourceSnapshotID != "" {
		t.Fatalf("inconsistent fork backing: %+v, files %d bytes", inst, size)
	}
	charged := s.ledger.Snapshot()
	if charged.Committed.DiskBytes-before.Committed.DiskBytes != size+shapeCapacity(parent.Shape).DiskBytes {
		t.Fatal("private backing not charged")
	}
	host := &startupHost{
		lifecycleHost: h,
		blocked:       inst.ID,
	}
	s.cfg.Runtime = host
	sourceOK(t, s.DestroySandbox(ctx, "a", "", types.DestroySandboxRequest{
		SandboxID: child.ID,
	}))
	if s.ledger.Snapshot() != charged {
		t.Fatal("blocked release returned quota")
	}
	host.blocked = ""
	_, err = s.RetryReleasingInstances(ctx)
	sourceOK(t, err)
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) || s.ledger.Snapshot() != before {
		t.Fatal("fork storage or charge survived teardown")
	}
}

type forkFailure struct {
	*lifecycleHost
}

func (f forkFailure) SaveState(context.Context, runtime.InstanceReceipt, string) (runtime.SaveStateResult, error) {
	return runtime.SaveStateResult{}, context.Canceled
}

func TestForkSaveFailureThawsAndPreservesParent(t *testing.T) {
	s, h, req := newLifecycle(t)
	parent := coldSandbox(t, s, h, req)
	ticket := liveTicket(t, s, h, parent.ID)
	before := s.ledger.Snapshot()
	s.cfg.Runtime = forkFailure{h}
	_, err := s.ForkSandbox(t.Context(), "a", "retry", types.ForkSandboxRequest{
		ParentSandboxID: parent.ID,
		TTLSeconds:      60,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected save result: %v", err)
	}
	h.expect(t, "freeze", "pause", "clone", "resume", "thaw", "revoke", "destroy", "remove-volume")
	checkTicket(t, ticket, h, parent.ID)
	h.checkTransition(t, parent, types.SandboxStateRunning, parent.Revision)
	if before != s.ledger.Snapshot() {
		t.Fatal("failed fork leaked capacity")
	}
}
