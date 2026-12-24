package core

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/storage"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

func sourceOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func sourceCode(t *testing.T, err error, code types.ErrorCode) {
	t.Helper()
	if e, ok := types.AsDomainError(err); !ok || e.Code != code {
		t.Fatalf("expected %s, got %v", code, err)
	}
}

// Freeze and resume are controlled fault points. Sealing, disk cloning, file
// removal, and persistence run against real directories and SQLite.
type captureVM struct {
	runtime.Manager
	EgressClient

	disk      string
	save      func() error
	resumeErr error
	frozen    bool
	paused    bool
	revoked   bool
}

func (v *captureVM) QuiesceGuest(_ context.Context, _ runtime.InstanceReceipt, freeze bool) (protocol.ControlQuiesceResponse, error) {
	v.frozen = freeze
	return protocol.ControlQuiesceResponse{
		Frozen:    freeze,
		Quiescent: true,
	}, nil
}

func (v *captureVM) PauseVM(context.Context, runtime.InstanceReceipt) error {
	v.paused = v.frozen
	return nil
}

func (v *captureVM) SaveState(_ context.Context, _ runtime.InstanceReceipt, dir string) (runtime.SaveStateResult, error) {
	if !v.paused {
		return runtime.SaveStateResult{}, errors.New("save outside freeze window")
	}
	if v.save != nil {
		if err := v.save(); err != nil {
			return runtime.SaveStateResult{}, err
		}
	}
	var total uint64
	for _, name := range []string{"config.json", "state.json", "memory-ranges"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0o600); err != nil {
			return runtime.SaveStateResult{}, err
		}
		total += uint64(len(name))
	}
	return runtime.SaveStateResult{
		ConfigPath: filepath.Join(dir, "config.json"),
		StatePath:  filepath.Join(dir, "state.json"),
		MemoryPath: filepath.Join(dir, "memory-ranges"),
		SizeBytes:  total,
	}, nil
}

func (v *captureVM) ResumeVM(ctx context.Context, _ runtime.InstanceReceipt) error {
	if ctx.Err() != nil || v.resumeErr != nil {
		return errors.Join(ctx.Err(), v.resumeErr)
	}
	v.paused = false
	return nil
}

func (v *captureVM) UnquiesceGuest(ctx context.Context, _ runtime.InstanceReceipt) (protocol.ControlUnquiesceResponse, error) {
	if v.paused || ctx.Err() != nil {
		return protocol.ControlUnquiesceResponse{}, errors.New("cannot thaw")
	}
	v.frozen = false
	return protocol.ControlUnquiesceResponse{}, os.WriteFile(v.disk, []byte("later"), 0o600)
}

func (v *captureVM) RevokeEgress(_ context.Context, req protocol.RevokeEgressRequest) (protocol.RevokeEgressResponse, error) {
	v.revoked = req.SandboxID == "parent" && req.InstanceID == "instance"
	return protocol.RevokeEgressResponse{
		Revoked: v.revoked,
	}, nil
}

func sourceService(t *testing.T, host storage.Manager, vm *captureVM) *Service {
	t.Helper()
	s, err := NewService(Config{
		StorePath:               filepath.Join(t.TempDir(), "core.db"),
		Storage:                 host,
		Runtime:                 vm,
		Egress:                  vm,
		HostArch:                "amd64",
		ImageImportReserveBytes: 1024,
		TotalCapacity: types.Capacity{
			VCPUs:     4,
			MemoryMiB: 256,
			DiskBytes: 128 << 20,
		},
	})
	sourceOK(t, err)
	t.Cleanup(func() {
		sourceOK(t, s.Close())
	})
	return s
}

func captureReceipt() runtime.InstanceReceipt {
	return runtime.InstanceReceipt{
		InstanceID:        "instance",
		PID:               123,
		StartTime:         1,
		BootID:            "boot",
		CgroupPath:        "/cg/instance",
		RunDir:            "/run/instance",
		NetNSPath:         "/run/instance/netns",
		CompatFingerprint: "host",
		Endpoints: runtime.Endpoints{
			VsockSocketPath: "/run/instance/io/vsock",
			APISocketPath:   "/run/instance/io/api.sock",
		},
	}
}

func captureFixture(t *testing.T) (*Service, *captureVM, store.SandboxRecord) {
	t.Helper()
	host, err := storage.NewHostManager(storage.Config{
		DataDir:           t.TempDir(),
		HostArch:          "amd64",
		CompatFingerprint: "host",
	})
	sourceOK(t, err)
	disk, err := host.Layout().InstanceWritablePath("instance")
	sourceOK(t, err)
	sourceOK(t, os.MkdirAll(filepath.Dir(disk), 0o700))
	sourceOK(t, os.WriteFile(disk, []byte("frozen"), 0o600))
	vm := &captureVM{
		disk: disk,
	}
	s := sourceService(t, host, vm)
	digest := "sha256:" + strings.Repeat("a", 64)
	now := time.Now().UTC()
	receipt := captureReceipt()
	raw, err := json.Marshal(receipt)
	sourceOK(t, err)
	parent := store.SandboxRecord{
		BaseImageDigest: digest,
		TTLSeconds:      3600,
		Sandbox: types.Sandbox{
			ID:        "parent",
			Namespace: "a",
			State:     types.SandboxStateRunning,
			Revision:  1,
			Source: types.SandboxSource{
				Kind: types.SandboxSourceImage,
				ID:   digest,
			},
			Shape: types.Shape{
				VCPUs:     1,
				MemoryMiB: 32,
				DiskMiB:   4,
			},
			Lifecycle: types.LifecyclePolicy{
				OnExpire: types.ExpireActionDestroy,
			},
			CreatedAt: now,
			UpdatedAt: now,
			ExpiresAt: now.Add(time.Hour),
		},
	}
	sourceOK(t, s.ledger.write(t.Context(), s.db, nil, func(tx store.Tx) error {
		if err := tx.CreateImage(store.ImageRecord{
			Image: types.Image{
				Digest:    digest,
				State:     types.ImageStateReady,
				Arch:      "amd64",
				CreatedAt: now,
			},
			UpdatedAt: now,
		}); err != nil {
			return err
		}
		if err := tx.CreateSandbox(parent); err != nil {
			return err
		}
		return tx.CreateInstance(store.InstanceRecord{
			ID:          receipt.InstanceID,
			State:       store.InstanceStateActive,
			SandboxID:   "parent",
			ImageDigest: digest,
			Shape:       parent.Sandbox.Shape,
			CgroupPath:  receipt.CgroupPath,
			BootID:      receipt.BootID,
			Receipt:     raw,
			CreatedAt:   now,
			UpdatedAt:   now,
		})
	}))
	s.gates.GetOrCreate("parent").Open(receipt.InstanceID, receipt.Endpoints.VsockSocketPath)
	return s, vm, parent
}

func TestCaptureSealsBeforeThawAndPreservesRevision(t *testing.T) {
	s, vm, parent := captureFixture(t)
	ctx := t.Context()
	gate := s.gates.GetOrCreate("parent")
	ticket, err := gate.Admit(ctx, "parent")
	sourceOK(t, err)
	defer ticket.Release()
	req := types.CaptureSnapshotRequest{
		SandboxID: "parent",
	}
	_, err = s.CaptureSnapshot(ctx, "other", "same", req)
	sourceCode(t, err, types.ErrCodeNotFound)
	sourceCode(t, s.DeleteImage(ctx, types.DeleteImageRequest{
		Digest: parent.BaseImageDigest,
	}), types.ErrCodeConflict)
	vm.save = func() error {
		pending, err := s.ListSnapshots(ctx, "a", types.ListSnapshotsRequest{})
		if err != nil {
			return err
		}
		if len(pending.Snapshots) != 1 || pending.Snapshots[0].State != types.SnapshotStateCapturing || s.ledger.Snapshot().StaticDiskBytes == 0 {
			return errors.New("missing durable capture reservation")
		}
		sourceCode(t, s.DeleteSnapshot(ctx, "a", "del", types.DeleteSnapshotRequest{
			SnapshotID: pending.Snapshots[0].ID,
		}), types.ErrCodeConflict)
		wait, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
		defer cancel()
		if _, err := gate.Admit(wait, "parent"); !errors.Is(err, context.DeadlineExceeded) {
			return errors.New("admission escaped hold")
		}
		return ticket.Context.Err()
	}
	snap, err := s.CaptureSnapshot(ctx, "a", "same", req)
	sourceOK(t, err)
	if vm.frozen || vm.paused || ticket.Context.Err() != nil || s.ledger.Snapshot().StaticDiskBytes != snap.SizeBytes {
		t.Fatal("capture leaked a hold or interrupted parent")
	}
	dir, err := s.cfg.Storage.(*storage.HostManager).Layout().SnapshotDir(snap.ID)
	sourceOK(t, err)
	data, err := os.ReadFile(filepath.Join(dir, "writable.ext4"))
	sourceOK(t, err)
	if string(data) != "frozen" {
		t.Fatal("snapshot contains writes after thaw")
	}
	vm.save = func() error {
		return errors.New("repeated physical capture")
	}
	replay, err := s.CaptureSnapshot(ctx, "a", "same", req)
	sourceOK(t, err)
	if replay != snap {
		t.Fatal("capture replay changed")
	}
	sourceOK(t, s.db.ReadTx(ctx, func(r store.Reader) error {
		rec, err := r.GetSandbox("a", "parent")
		if err != nil {
			return err
		}
		if rec.Sandbox.Revision != parent.Sandbox.Revision || !rec.Sandbox.ExpiresAt.Equal(parent.Sandbox.ExpiresAt) || rec.PendingOp != "" {
			return errors.New("capture changed parent")
		}
		return nil
	}))
	checkSnapshotReferences(t, s, snap, parent)
}

func checkSnapshotReferences(t *testing.T, s *Service, snap types.Snapshot, parent store.SandboxRecord) {
	t.Helper()
	ctx := t.Context()
	del := types.DeleteSnapshotRequest{
		SnapshotID: snap.ID,
	}
	sourceCode(t, s.DeleteSnapshot(ctx, "b", "del", del), types.ErrCodeNotFound)
	parent.Sandbox.Source = types.SandboxSource{
		Kind: types.SandboxSourceSnapshot,
		ID:   snap.ID,
	}
	parent.Sandbox.ID = "child"
	sourceOK(t, s.db.WriteTx(ctx, func(tx store.Tx) error {
		return tx.CreateSandbox(parent)
	}))
	sourceCode(t, s.DeleteSnapshot(ctx, "a", "del", del), types.ErrCodeConflict)
	sourceOK(t, s.db.WriteTx(ctx, func(tx store.Tx) error {
		_, err := tx.CommitSandboxTransition(store.SandboxTransitionUpdate{
			Namespace: "a",
			SandboxID: "child",
			NextState: types.SandboxStateDestroyed,
			UpdatedAt: time.Now(),
		})
		return err
	}))
	sourceOK(t, s.DeleteSnapshot(ctx, "a", "del", del))
	sourceOK(t, s.DeleteSnapshot(ctx, "a", "del", del))
	if s.ledger.Snapshot().StaticDiskBytes != 0 {
		t.Fatal("removed snapshot still charged")
	}
}

func TestCaptureRecoveryIgnoresCancellationAndFailsClosed(t *testing.T) {
	for _, fail := range []bool{false, true} {
		s, vm, _ := captureFixture(t)
		ctx, cancel := context.WithCancel(t.Context())
		gate := s.gates.GetOrCreate("parent")
		ticket, err := gate.Admit(t.Context(), "parent")
		sourceOK(t, err)
		defer ticket.Release()
		vm.save = func() error {
			cancel()
			return context.Canceled
		}
		if fail {
			vm.resumeErr = errors.New("resume failed")
			s.cfg.Runtime = &releaseRuntime{
				Manager: vm,
			}
		}
		req := types.CaptureSnapshotRequest{
			SandboxID: "parent",
		}
		_, err = s.CaptureSnapshot(ctx, "a", "cancel", req)
		sourceCode(t, err, types.ErrCodeOutcomeUnknown)
		e, _ := types.AsDomainError(err)
		if e.TargetID == "" {
			t.Fatal("missing interrupted target")
		}
		_, err = s.CaptureSnapshot(t.Context(), "a", "cancel", req)
		sourceCode(t, err, types.ErrCodeOutcomeUnknown)
		if !fail && (vm.frozen || vm.paused) {
			t.Fatal("caller cancellation stranded parent")
		}
		if vm.revoked != fail || (ticket.Context.Err() != nil) != fail || s.ledger.Snapshot().StaticDiskBytes != 0 {
			t.Fatal("incorrect flow or capacity recovery")
		}
		sourceOK(t, s.db.ReadTx(t.Context(), func(r store.Reader) error {
			p, err := r.GetSandbox("a", "parent")
			if err != nil {
				return err
			}
			if fail && (p.Sandbox.State != types.SandboxStateFailed || p.Sandbox.Revision != 2) {
				return errors.New("failed resume left usable parent")
			}
			if fail {
				inst, err := r.GetInstance("instance")
				if err != nil {
					return err
				}
				if inst.State != store.InstanceStateReleased {
					return errors.New("failed capture stranded instance")
				}
			}
			if !fail && (p.Sandbox.State != types.SandboxStateRunning || p.Sandbox.Revision != 1) {
				return errors.New("successful recovery changed parent")
			}
			return nil
		}))
	}
}
