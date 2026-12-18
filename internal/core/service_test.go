package core

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/storage"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

type releaseRuntime struct {
	runtime.Manager

	blocked   string
	destroyed []runtime.DestroyTarget
}

func (r *releaseRuntime) DestroyInstance(_ context.Context, target runtime.DestroyTarget) error {
	r.destroyed = append(r.destroyed, target)
	if target.InstanceID == r.blocked {
		return runtime.ErrReleaseBlocked
	}
	return nil
}

func (*releaseRuntime) CompatFingerprint() (string, error) {
	return "test-host", nil
}

type releaseStorage struct {
	storage.Manager

	removed []string
	err     error
}

func (v *releaseStorage) RemoveInstanceVolume(_ context.Context, id string) error {
	v.removed = append(v.removed, id)
	return v.err
}

type releaseEgress struct {
	EgressClient
}

func (releaseEgress) Ping(context.Context) (protocol.EgressPingResponse, error) {
	return protocol.EgressPingResponse{
		Ready:        true,
		AuditHealthy: true,
	}, nil
}

func releaseService(t *testing.T, instances ...store.InstanceRecord) (*Service, *releaseRuntime, *releaseStorage) {
	t.Helper()
	db, err := store.Open(t.Context(), store.Config{
		Path: filepath.Join(t.TempDir(), "state.db"),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	now := time.Now().UTC()
	err = db.WriteTx(t.Context(), func(tx store.Tx) error {
		if err := tx.UpsertNodeState(store.NodeState{
			BootID:    "host",
			UpdatedAt: now,
		}); err != nil {
			return err
		}
		for _, inst := range instances {
			image := types.Image{
				Digest:    inst.ImageDigest,
				State:     types.ImageStateReady,
				Arch:      "amd64",
				CreatedAt: now,
				SizeBytes: 1024,
			}
			if err := tx.CreateImage(store.ImageRecord{
				Image:     image,
				UpdatedAt: now,
			}); err != nil {
				return err
			}
			inst.Shape = types.Shape{
				VCPUs:     1,
				MemoryMiB: 64,
				DiskMiB:   2,
			}
			inst.CreatedAt, inst.UpdatedAt = now, now
			inst.CgroupPath, inst.BootID = "/leaf/"+inst.ID, "host"
			if err := tx.CreateInstance(inst); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	rt, vol := &releaseRuntime{}, &releaseStorage{}
	s := openReleaseService(t, Config{
		Store:   db,
		Runtime: rt,
		Storage: vol,
	})
	return s, rt, vol
}

func openReleaseService(t *testing.T, cfg Config) *Service {
	t.Helper()
	cfg.HostArch = "amd64"
	cfg.Egress = releaseEgress{}
	cfg.TotalCapacity = types.Capacity{
		VCPUs:     2,
		MemoryMiB: 128,
		DiskBytes: 16 << 20,
	}
	s, err := NewService(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func checkReleaseState(t *testing.T, db *store.Store, id string, want store.InstanceState) {
	t.Helper()
	if err := db.ReadTx(t.Context(), func(r store.Reader) error {
		rec, err := r.GetInstance(id)
		if err == nil && rec.State != want {
			t.Errorf("instance %s state %s, want %s", id, rec.State, want)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestReleaseRequiresRuntimeAndVolumeRemoval(t *testing.T) {
	inst := store.InstanceRecord{
		ID:          "vm",
		ImageDigest: "image",
		State:       store.InstanceStateReleasing,
	}
	s, rt, vol := releaseService(t, inst)
	before := s.ledger.Snapshot()
	rt.blocked = inst.ID
	if err := s.TeardownReleasingInstance(t.Context(), inst); !errors.Is(err, runtime.ErrReleaseBlocked) {
		t.Fatalf("blocked release: %v", err)
	}
	if len(vol.removed) != 0 || s.ledger.Snapshot() != before {
		t.Fatal("blocked cgroup lost its volume or charge")
	}
	checkReleaseState(t, s.db, inst.ID, store.InstanceStateReleasing)
	rt.blocked = ""
	vol.err = errors.New("volume busy")
	if err := s.TeardownReleasingInstance(t.Context(), inst); !errors.Is(err, vol.err) {
		t.Fatalf("volume failure: %v", err)
	}
	if s.ledger.Snapshot() != before {
		t.Fatal("returned capacity before volume removal")
	}
	checkReleaseState(t, s.db, inst.ID, store.InstanceStateReleasing)
	vol.err = nil
	if err := s.TeardownReleasingInstance(t.Context(), inst); err != nil {
		t.Fatal(err)
	}
	checkReleaseState(t, s.db, inst.ID, store.InstanceStateReleased)
	if got := s.ledger.Snapshot().RawFree; got.VCPUs != before.RawFree.VCPUs+1 || got.MemoryMiB != before.RawFree.MemoryMiB+64 || got.DiskBytes != before.RawFree.DiskBytes+(2<<20) {
		t.Fatalf("incorrect capacity after release: %+v", got)
	}
	if rt.destroyed[0].CgroupPath != "/leaf/vm" || rt.destroyed[0].BootID != "host" {
		t.Fatal("lost persisted teardown identity")
	}
}

func TestDrainingInvalidatesCacheAndRetriesBlockedInstance(t *testing.T) {
	s, rt, vol := releaseService(t,
		store.InstanceRecord{
			ID:          "a",
			ImageDigest: "one",
			State:       store.InstanceStateStarting,
		},
		store.InstanceRecord{
			ID:          "b",
			ImageDigest: "two",
			State:       store.InstanceStateStandby,
		},
	)
	rt.blocked = "a"
	drain := types.SetDrainingRequest{
		Draining: true,
	}
	status, err := s.SetDraining(t.Context(), drain)
	if err != nil {
		t.Fatal(err)
	}
	if !status.Draining || status.AvailableCapacity.VCPUs != 1 || len(vol.removed) != 1 || vol.removed[0] != "b" {
		t.Fatalf("draining status %+v, removed %v", status, vol.removed)
	}
	checkReleaseState(t, s.db, "a", store.InstanceStateReleasing)
	checkReleaseState(t, s.db, "b", store.InstanceStateReleased)
	rt.blocked = ""
	status, err = s.SetDraining(t.Context(), drain)
	if err != nil || status.AvailableCapacity.VCPUs != 2 {
		t.Fatalf("retry: %+v, %v", status, err)
	}
	status, err = s.SetDraining(t.Context(), types.SetDrainingRequest{})
	if err != nil || status.Draining {
		t.Fatalf("resume scheduling: %+v, %v", status, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.db.ReadTx(t.Context(), func(r store.Reader) error {
		state, err := r.GetNodeState()
		if state.BootID != "host" || state.Draining {
			t.Errorf("unexpected node state %+v", state)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestServiceRestartPreservesDrainingAndSeversAdmission(t *testing.T) {
	cfg := Config{
		StorePath: filepath.Join(t.TempDir(), "node.db"),
		Runtime:   &releaseRuntime{},
		Storage:   &releaseStorage{},
	}
	s := openReleaseService(t, cfg)
	gate := s.gates.GetOrCreate("sandbox")
	gate.Open("instance", "/vsock")
	ticket, err := gate.Admit(t.Context(), "sandbox")
	if err != nil {
		t.Fatal(err)
	}
	defer ticket.Release()
	if _, err := s.SetDraining(t.Context(), types.SetDrainingRequest{
		Draining: true,
	}); err != nil {
		t.Fatal(err)
	}
	if ticket.Context.Err() != nil {
		t.Fatal("draining severed an active sandbox")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if ticket.Context.Err() == nil {
		t.Fatal("ticket survived shutdown")
	}
	if err := s.db.ReadTx(t.Context(), func(store.Reader) error {
		return nil
	}); err == nil {
		t.Fatal("owned store remained open")
	}
	reopened := openReleaseService(t, cfg)
	status, err := reopened.GetNodeStatus(t.Context())
	if err != nil || !status.Draining {
		t.Fatalf("draining lost on restart: %+v, %v", status, err)
	}
}

func TestReleaseStandbyFiltersImage(t *testing.T) {
	s, _, _ := releaseService(t,
		store.InstanceRecord{
			ID:          "a",
			ImageDigest: "one",
			State:       store.InstanceStateReleasing,
		},
		store.InstanceRecord{
			ID:          "b",
			ImageDigest: "two",
			State:       store.InstanceStateReleasing,
		},
	)
	if err := s.releaseStandby(t.Context(), "two"); err != nil {
		t.Fatal(err)
	}
	checkReleaseState(t, s.db, "a", store.InstanceStateReleasing)
	checkReleaseState(t, s.db, "b", store.InstanceStateReleased)
}
