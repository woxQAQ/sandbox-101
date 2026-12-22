package core

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/storage"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

type launchSource struct {
	image         store.ImageRecord
	snapshot      *store.SnapshotRecord
	resetIdentity bool
	standby       bool
	backing       string
	writableDisk  string
}

// launch runs after reservation. The caller owns revocation and teardown even
// when a failed RPC leaves the physical outcome uncertain.
func (s *Service) launch(ctx context.Context, plan provisionPlan) (runtime.InstanceReceipt, error) {
	box, inst, src := plan.box, plan.instance, plan.source
	var zero runtime.InstanceReceipt
	if inst.SandboxID == "" || inst.SandboxID != box.Sandbox.ID || inst.Shape != box.Sandbox.Shape {
		return zero, errors.New("sandbox does not match reservation")
	}
	var snapshotID string
	if src.snapshot != nil {
		snapshotID = src.snapshot.Snapshot.ID
	}
	if inst.SourceSnapshotID != snapshotID || inst.ImageDigest != box.BaseImageDigest || inst.ImageDigest != src.image.Image.Digest {
		return zero, errors.New("launch source does not match reservation")
	}
	r, err := s.obtainVM(ctx, inst, src)
	if err != nil {
		return zero, err
	}
	if r == nil || r.InstanceID != inst.ID || r.CgroupPath != inst.CgroupPath || r.BootID != inst.BootID {
		return zero, errors.New("VMM receipt does not match reservation")
	}
	if err := r.Validate(); err != nil {
		return zero, err
	}
	activation, err := s.bindLaunchEgress(ctx, box, *r, src)
	if err != nil {
		return zero, err
	}
	// A restored workload can execute as soon as vCPUs resume. Cold guests
	// become usable on activation. Record the boundary before either RPC.
	if box.Sandbox.State == types.SandboxStateCreating {
		if err := plan.execution.CrossedEffect(ctx); err != nil {
			return zero, err
		}
	}
	if src.standby || src.restored() {
		if err := s.cfg.Runtime.ResumeVM(ctx, *r); err != nil {
			return zero, err
		}
	}
	if err := s.activateVM(ctx, *r, activation); err != nil {
		return zero, err
	}
	return *r, nil
}

func (src launchSource) restored() bool {
	return src.snapshot != nil || src.backing != ""
}

func (s *Service) obtainVM(ctx context.Context, inst store.InstanceRecord, src launchSource) (*runtime.InstanceReceipt, error) {
	if src.standby {
		receipt := watchReceipt(inst)
		if receipt == nil {
			return nil, types.NewError(types.ErrCodeUnavailable, "standby.receipt", "", nil)
		}
		adopted, err := s.cfg.Runtime.VerifyAndAdopt(ctx, *receipt)
		if err != nil || adopted.State != runtime.VMStatePaused {
			return nil, types.NewError(types.ErrCodeUnavailable, "standby.adopt", "", err)
		}
		return &adopted.Receipt, nil
	}
	return s.startVM(ctx, inst, src)
}

func (s *Service) resolveImageBoot(ctx context.Context, img store.ImageRecord) (storage.ImageBootFiles, error) {
	var meta storage.ImageStorageMeta
	if err := json.Unmarshal(img.StorageMeta, &meta); err != nil {
		return storage.ImageBootFiles{}, err
	}
	return s.cfg.Storage.ResolveImageBoot(ctx, meta)
}

func (s *Service) prepareStartVolume(ctx context.Context, inst store.InstanceRecord, src launchSource) (string, string, error) {
	if src.backing != "" {
		if src.writableDisk == "" {
			return "", "", errors.New("writable volume does not match reservation")
		}
		return src.backing, src.writableDisk, nil
	}
	var restoreDir string
	var vol storage.WritableVolume
	var err error
	if src.snapshot == nil {
		vol, err = s.cfg.Storage.PrepareWritableVolume(ctx, inst.ID, inst.Shape.DiskMiB)
	} else {
		var meta storage.SnapshotStorageMeta
		if err := json.Unmarshal(src.snapshot.StorageMeta, &meta); err != nil {
			return "", "", err
		}
		restored, err := s.cfg.Storage.ResolveSnapshotRestore(ctx, src.snapshot.Snapshot.ID, meta)
		if err != nil {
			return "", "", err
		}
		restoreDir = restored.RestoreDir
		vol, err = s.cfg.Storage.CloneSnapshotVolume(ctx, inst.ID, src.snapshot.Snapshot.ID)
		if err != nil {
			return "", "", err
		}
	}
	if err != nil {
		return "", "", err
	}
	if vol.InstanceID != inst.ID || vol.DiskPath == "" {
		return "", "", errors.New("writable volume does not match reservation")
	}
	return restoreDir, vol.DiskPath, nil
}

func (s *Service) startVM(ctx context.Context, inst store.InstanceRecord, src launchSource) (*runtime.InstanceReceipt, error) {
	files, err := s.resolveImageBoot(ctx, src.image)
	if err != nil {
		return nil, err
	}
	dir, disk, err := s.prepareStartVolume(ctx, inst, src)
	if err != nil {
		return nil, err
	}
	boot := runtime.ImageBootSpec{
		KernelPath:       files.KernelPath,
		InitramfsPath:    files.InitramfsPath,
		RootEROFSPath:    files.RootEROFSPath,
		DataLayerPaths:   files.DataLayerPaths,
		WritableDiskPath: disk,
	}
	if err := boot.Validate(); err != nil {
		return nil, err
	}
	if dir != "" {
		return s.cfg.Runtime.RestoreInstance(ctx, runtime.RestoreRequest{
			InstanceID: inst.ID,
			Shape:      inst.Shape,
			Boot:       boot,
			RestoreDir: dir,
		})
	}
	return s.cfg.Runtime.StartInstance(ctx, runtime.StartRequest{
		InstanceID: inst.ID,
		Shape:      inst.Shape,
		Boot:       boot,
	})
}

func (s *Service) launchCA(ctx context.Context) (string, error) {
	ping, err := s.cfg.Egress.Ping(ctx)
	if err != nil {
		return "", err
	}
	if !ping.Ready || !ping.AuditHealthy || len(ping.CAPEM) > protocol.MaxCAPEMBytes {
		return "", types.NewError(types.ErrCodeUnavailable, "launch.egress", "", nil)
	}
	if _, err := ping.PublicKey.ECDH(); err != nil {
		return "", types.NewError(types.ErrCodeUnavailable, "launch.egress", "", err)
	}
	block, rest := pem.Decode([]byte(ping.CAPEM))
	if block == nil || block.Type != "CERTIFICATE" || len(rest) != 0 {
		return "", types.NewError(types.ErrCodeUnavailable, "launch.ca", "", nil)
	}
	ca, err := x509.ParseCertificate(block.Bytes)
	now := s.cfg.Clock()
	if err != nil || !ca.IsCA || now.Before(ca.NotBefore) || !now.Before(ca.NotAfter) {
		return "", types.NewError(types.ErrCodeUnavailable, "launch.ca", "", err)
	}
	return ping.CAPEM, nil
}

func (s *Service) bindLaunchEgress(ctx context.Context, box store.SandboxRecord, r runtime.InstanceReceipt, src launchSource) (protocol.ControlActivateRequest, error) {
	ca, err := s.launchCA(ctx)
	if err != nil {
		return protocol.ControlActivateRequest{}, err
	}
	b := box.Sandbox
	req := protocol.ControlActivateRequest{
		SandboxID:      b.ID,
		Env:            b.Guest.Env,
		Workdir:        b.Guest.Workdir,
		User:           b.Guest.User,
		CAPEM:          ca,
		ResetIdentity:  src.resetIdentity,
		ResetWorkloads: src.restored(),
	}
	if src.resetIdentity {
		// Sandbox IDs need not be valid DNS labels.
		digest := sha256.Sum256([]byte(b.ID))
		req.Hostname = fmt.Sprintf("silo-%x", digest[:16])
	}
	if err := req.Validate(); err != nil {
		return req, err
	}
	binding, err := s.cfg.Egress.BindEgress(ctx, protocol.BindEgressRequest{
		Namespace:  b.Namespace,
		SandboxID:  b.ID,
		InstanceID: r.InstanceID,
		Endpoint:   r.Endpoints.EgressEndpoint(),
		Egress: types.EgressSpec{
			AllowedHosts: b.AllowedHosts,
			SealedBlob:   box.SealedBlob,
		},
	})
	if err != nil {
		return req, err
	}
	if !binding.Bound {
		return req, types.NewError(types.ErrCodeUnavailable, "launch.bind", "", nil)
	}
	return req, nil
}

func (s *Service) activateVM(ctx context.Context, r runtime.InstanceReceipt, req protocol.ControlActivateRequest) error {
	if err := s.cfg.Runtime.SyncClock(ctx, r, s.cfg.Clock()); err != nil {
		return err
	}
	entropy := make([]byte, protocol.MinReseedBytes)
	if _, err := rand.Read(entropy); err != nil {
		return err
	}
	if _, err := s.cfg.Runtime.ReseedCRNG(ctx, r, entropy); err != nil {
		return err
	}
	_, err := s.cfg.Runtime.ActivateGuest(ctx, r, req)
	return err
}
