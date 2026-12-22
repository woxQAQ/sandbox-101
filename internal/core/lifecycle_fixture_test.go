package core

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/storage"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

// A single trace spans the three host boundaries. Gate state is sampled inside
// the callbacks, while a premature admission would still be observable.
type lifecycleHost struct {
	*storage.HostManager
	runtime.Manager

	service     *Service
	ping        protocol.EgressPingResponse
	fingerprint string
	mu          sync.Mutex
	events      []string
	binding     protocol.BindEgressRequest
	update      protocol.UpdateEgressRequest
	activation  protocol.ControlActivateRequest
	streams     []*WorkloadTicket
	bindErr     error
	activateErr error
}

func lifecycleMkfs(t *testing.T) string {
	t.Helper()
	// HostManager still stages and publishes a full-size sparse disk when
	// e2fsprogs is unavailable. The simulated VMM never mounts it.
	mkfs, err := exec.LookPath("mkfs.ext4")
	if errors.Is(err, exec.ErrNotFound) {
		mkfs, err = exec.LookPath("true")
	}
	sourceOK(t, err)
	return mkfs
}

func newLifecycle(t *testing.T) (*Service, *lifecycleHost, types.CreateSandboxRequest) {
	t.Helper()
	h := &lifecycleHost{
		fingerprint: "amd64-ch-test",
		ping:        lifecyclePing(t),
	}
	var err error
	h.HostManager, err = storage.NewHostManager(storage.Config{
		DataDir:           t.TempDir(),
		HostArch:          "amd64",
		CompatFingerprint: h.fingerprint,
		MkfsExt4Binary:    lifecycleMkfs(t),
	})
	sourceOK(t, err)
	s, err := NewService(Config{
		StorePath: filepath.Join(t.TempDir(), "core.db"),
		HostArch:  "amd64",
		Storage:   h,
		Runtime:   h,
		Egress:    h,
		TotalCapacity: types.Capacity{
			VCPUs:     8,
			MemoryMiB: 1024,
			DiskBytes: 1 << 30,
		},
		MonitorInterval: time.Hour,
	})
	sourceOK(t, err)
	t.Cleanup(func() {
		sourceOK(t, s.Close())
		// Sealed directories are read-only, including snapshots left live by a test.
		entries, err := os.ReadDir(h.Layout().SnapshotsDir())
		sourceOK(t, err)
		for _, entry := range entries {
			sourceOK(t, h.RemoveSnapshot(context.Background(), entry.Name()))
		}
	})
	h.service = s
	return s, h, types.CreateSandboxRequest{
		Source: types.SandboxSource{
			Kind: types.SandboxSourceImage,
			ID:   lifecycleImage(t, s),
		},
		Shape: types.Shape{
			VCPUs:     1,
			MemoryMiB: 64,
			DiskMiB:   4,
		},
		TTLSeconds: 3600,
		Lifecycle: types.LifecyclePolicy{
			OnExpire:     types.ExpireActionDestroy,
			WakeOnAccess: true,
		},
	}
}

func lifecyclePing(t *testing.T) protocol.EgressPingResponse {
	t.Helper()
	public, _, err := types.GenerateEgressKeyPair("lifecycle")
	sourceOK(t, err)
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	sourceOK(t, err)
	ca := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	sourceOK(t, err)
	return protocol.EgressPingResponse{
		Ready:        true,
		AuditHealthy: true,
		PublicKey:    public,
		CAPEM: string(pem.EncodeToMemory(&pem.Block{
			Type:  "CERTIFICATE",
			Bytes: der,
		})),
	}
}

func lifecycleImage(t *testing.T, s *Service) string {
	t.Helper()
	layout := s.cfg.Storage.(*lifecycleHost).Layout()
	digest := "sha256:" + strings.Repeat("b", 64)
	dir, err := layout.ImageDir(digest)
	sourceOK(t, err)
	sourceOK(t, os.MkdirAll(filepath.Join(dir, "boot"), 0o700))
	rel, err := filepath.Rel(layout.DataDir, dir)
	sourceOK(t, err)
	meta := storage.ImageStorageMeta{
		RootEROFS:     filepath.Join(rel, "root.erofs"),
		KernelPath:    filepath.Join(rel, "boot/vmlinux"),
		InitramfsPath: filepath.Join(rel, "boot/initramfs"),
	}
	for _, path := range []string{meta.RootEROFS, meta.KernelPath, meta.InitramfsPath} {
		sourceOK(t, os.WriteFile(filepath.Join(layout.DataDir, path), []byte{1}, 0o400))
	}
	raw, err := json.Marshal(meta)
	sourceOK(t, err)
	now := s.cfg.Clock()
	sourceOK(t, s.ledger.write(t.Context(), s.db, nil, func(tx store.Tx) error {
		return tx.CreateImage(store.ImageRecord{
			Image: types.Image{
				Digest:    digest,
				State:     types.ImageStateReady,
				Arch:      s.cfg.HostArch,
				SizeBytes: 3,
				CreatedAt: now,
			},
			StorageMeta: raw,
			UpdatedAt:   now,
		})
	}))
	return digest
}

func (h *lifecycleHost) record(event string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.events = append(h.events, event)
}

func (h *lifecycleHost) expect(t *testing.T, want ...string) {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	if !slices.Equal(h.events, want) {
		t.Fatalf("host effects %v, want %v", h.events, want)
	}
	h.events = nil
}

func (h *lifecycleHost) closed(id string) error {
	if gate, ok := h.service.gates.Get(id); ok {
		if _, open := gate.InstanceID(); open {
			return errors.New("admission open during isolation transition")
		}
	}
	return nil
}

func (h *lifecycleHost) PrepareWritableVolume(ctx context.Context, id string, size uint32) (storage.WritableVolume, error) {
	h.record("prepare")
	return h.HostManager.PrepareWritableVolume(ctx, id, size)
}

func (h *lifecycleHost) CloneInstanceVolume(ctx context.Context, targetID, sourceID string) (storage.WritableVolume, error) {
	h.record("clone")
	return h.HostManager.CloneInstanceVolume(ctx, targetID, sourceID)
}

func (h *lifecycleHost) CloneSnapshotVolume(ctx context.Context, targetID, snapshotID string) (storage.WritableVolume, error) {
	h.record("clone")
	return h.HostManager.CloneSnapshotVolume(ctx, targetID, snapshotID)
}

type lifecycleSnapshotStage struct {
	storage.SnapshotStage

	host *lifecycleHost
}

func (s lifecycleSnapshotStage) Seal(ctx context.Context, r storage.SealSnapshotRequest) (storage.SnapshotArtifact, error) {
	s.host.record("seal")
	return s.SnapshotStage.Seal(ctx, r)
}

func (h *lifecycleHost) BeginSnapshot(ctx context.Context, sourceInstanceID string) (storage.SnapshotStage, error) {
	stage, err := h.HostManager.BeginSnapshot(ctx, sourceInstanceID)
	if err != nil {
		return nil, err
	}
	return lifecycleSnapshotStage{
		SnapshotStage: stage,
		host:          h,
	}, nil
}

func (h *lifecycleHost) RemoveInstanceVolume(ctx context.Context, id string) error {
	h.record("remove-volume")
	return h.HostManager.RemoveInstanceVolume(ctx, id)
}

func (h *lifecycleHost) CompatFingerprint() (string, error) {
	return h.fingerprint, nil
}

func (h *lifecycleHost) PlanInstance(id string) (runtime.DestroyTarget, error) {
	dir := filepath.Join("/run/silo", id)
	target := runtime.DestroyTarget{
		InstanceID: id,
		BootID:     "boot",
		RunDir:     dir,
		NetNSPath:  filepath.Join(dir, "netns"),
		CgroupPath: filepath.Join("/sys/fs/cgroup/silo", "inst-"+id),
	}
	return target, target.Validate()
}

func (h *lifecycleHost) launch(id string, boot runtime.ImageBootSpec, validation error) (*runtime.InstanceReceipt, error) {
	if validation != nil {
		return nil, validation
	}
	for _, path := range []string{
		boot.KernelPath,
		boot.InitramfsPath,
		boot.RootEROFSPath,
		boot.WritableDiskPath,
	} {
		if _, err := os.Stat(path); err != nil {
			return nil, err
		}
	}
	target, err := h.PlanInstance(id)
	if err != nil {
		return nil, err
	}
	receipt := &runtime.InstanceReceipt{
		InstanceID:        id,
		PID:               123,
		StartTime:         1,
		BootID:            target.BootID,
		CgroupPath:        target.CgroupPath,
		NetNSPath:         target.NetNSPath,
		RunDir:            target.RunDir,
		CompatFingerprint: h.fingerprint,
		Endpoints: runtime.Endpoints{
			APISocketPath:   filepath.Join(target.RunDir, "io/api.sock"),
			VsockSocketPath: filepath.Join(target.RunDir, "io/vsock"),
		},
	}
	return receipt, receipt.Validate()
}

func (h *lifecycleHost) StartInstance(_ context.Context, r runtime.StartRequest) (*runtime.InstanceReceipt, error) {
	h.record("start")
	return h.launch(r.InstanceID, r.Boot, r.Validate())
}

func (h *lifecycleHost) RestoreInstance(_ context.Context, r runtime.RestoreRequest) (*runtime.InstanceReceipt, error) {
	h.record("restore")
	if _, err := os.Stat(filepath.Join(r.RestoreDir, "config.json")); err != nil {
		return nil, err
	}
	return h.launch(r.InstanceID, r.Boot, r.Validate())
}

func (h *lifecycleHost) DestroyInstance(_ context.Context, r runtime.DestroyTarget) error {
	h.record("destroy")
	return r.Validate()
}

func (h *lifecycleHost) PingControl(context.Context, runtime.InstanceReceipt) (protocol.ControlPingResponse, error) {
	return protocol.ControlPingResponse{
		Protocol: protocol.ProtocolVersion,
		Service:  "sandbox-agent",
		Portal:   "control",
	}, nil
}

func (h *lifecycleHost) SyncClock(context.Context, runtime.InstanceReceipt, time.Time) error {
	h.record("clock")
	return nil
}

func (h *lifecycleHost) ReseedCRNG(_ context.Context, _ runtime.InstanceReceipt, b []byte) (protocol.ControlReseedResponse, error) {
	h.record("reseed")
	return protocol.ControlReseedResponse{
		EntropyBytes: len(b),
		ReseedIoctl:  true,
	}, nil
}

func (h *lifecycleHost) ActivateGuest(_ context.Context, _ runtime.InstanceReceipt, r protocol.ControlActivateRequest) (protocol.ControlActivateResponse, error) {
	h.record("activate")
	h.mu.Lock()
	h.activation = r
	h.mu.Unlock()
	return protocol.ControlActivateResponse{
		SandboxID:  r.SandboxID,
		Hostname:   r.Hostname,
		Generation: 1,
	}, errors.Join(r.Validate(), h.closed(r.SandboxID), h.activateErr)
}

func (h *lifecycleHost) QuiesceGuest(_ context.Context, _ runtime.InstanceReceipt, freeze bool) (protocol.ControlQuiesceResponse, error) {
	h.record("freeze")
	return protocol.ControlQuiesceResponse{
		Quiescent: true,
		Frozen:    freeze,
	}, nil
}

func (h *lifecycleHost) PauseVM(context.Context, runtime.InstanceReceipt) error {
	h.record("pause")
	return nil
}

func (h *lifecycleHost) SaveState(ctx context.Context, r runtime.InstanceReceipt, dir string) (runtime.SaveStateResult, error) {
	h.record("save")
	return (&captureVM{
		paused: true,
	}).SaveState(ctx, r, dir)
}

func (h *lifecycleHost) ResumeVM(_ context.Context, r runtime.InstanceReceipt) error {
	h.record("resume")
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.binding.InstanceID != r.InstanceID {
		return errors.New("resume without matching egress binding")
	}
	return nil
}

func (h *lifecycleHost) UnquiesceGuest(context.Context, runtime.InstanceReceipt) (protocol.ControlUnquiesceResponse, error) {
	h.record("thaw")
	return protocol.ControlUnquiesceResponse{
		Quiescent: true,
	}, nil
}

func (h *lifecycleHost) Ping(context.Context) (protocol.EgressPingResponse, error) {
	return h.ping, nil
}

func (h *lifecycleHost) BindEgress(_ context.Context, r protocol.BindEgressRequest) (protocol.BindEgressResponse, error) {
	h.record("bind")
	h.mu.Lock()
	defer h.mu.Unlock()
	h.binding = r
	err := errors.Join(r.Validate(), h.closed(r.SandboxID), h.bindErr)
	return protocol.BindEgressResponse{
		Bound: err == nil,
	}, err
}

func (h *lifecycleHost) UpdateEgress(_ context.Context, r protocol.UpdateEgressRequest) (protocol.UpdateEgressResponse, error) {
	h.record("update")
	h.mu.Lock()
	defer h.mu.Unlock()
	h.update = r
	return protocol.UpdateEgressResponse{
		Updated: true,
	}, r.Validate()
}

func (h *lifecycleHost) RevokeEgress(_ context.Context, r protocol.RevokeEgressRequest) (protocol.RevokeEgressResponse, error) {
	h.record("revoke")
	for _, stream := range h.streams {
		if stream.SandboxID != r.SandboxID || stream.InstanceID != r.InstanceID || stream.Context.Err() == nil {
			return protocol.RevokeEgressResponse{}, errors.New("revoke before sever or wrong instance")
		}
	}
	return protocol.RevokeEgressResponse{
		Revoked: true,
	}, errors.Join(r.Validate(), h.closed(r.SandboxID))
}
