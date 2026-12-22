package core

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

// The unique live instance index excludes older releasing carriers. Those
// still pin their sources and are collected independently after reconciliation.
type startupSandbox struct {
	box       store.SandboxRecord
	live      store.InstanceRecord
	sleep     store.SnapshotRecord
	vsockPath string
}

// ReconcileStartup reconciles persisted intent and host state before listeners open.
func (s *Service) ReconcileStartup(ctx context.Context) error {
	raw, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return err
	}
	bootID := strings.TrimSpace(string(raw))
	if bootID == "" {
		return errors.New("empty host boot ID")
	}
	if err := s.cfg.Storage.CleanStaging(ctx); err != nil {
		return err
	}
	if err := s.prepareRecovery(ctx, bootID); err != nil {
		return err
	}
	ping, err := s.cfg.Egress.Ping(ctx)
	if err != nil {
		return err
	}
	if !ping.Ready || !ping.AuditHealthy {
		return types.NewError(types.ErrCodeUnavailable, "startup.egress", "", nil)
	}
	boxes, err := s.startupSandboxes(ctx)
	if err != nil {
		return err
	}
	for _, binding := range ping.Bindings {
		b := boxes[binding.SandboxID]
		if b != nil && b.live.ID == binding.InstanceID && b.box.Sandbox.Namespace == binding.Namespace {
			continue
		}
		if err := s.revokeStartup(ctx, binding.SandboxID, binding.InstanceID); err != nil {
			return err
		}
	}
	var adopted []*startupSandbox
	for _, b := range boxes {
		if s.adoptRunning(ctx, b) {
			adopted = append(adopted, b)
			continue
		}
		if err := s.recoverSandbox(ctx, b); err != nil {
			return err
		}
	}
	if err := s.collectStartup(ctx); err != nil {
		return err
	}
	// Publish admission only after all revocations and accounting succeeded.
	for _, b := range adopted {
		id := b.box.Sandbox.ID
		s.gates.GetOrCreate(id).Open(b.live.ID, b.vsockPath)
		s.monitor.Watch(id, b.live)
	}
	return nil
}

func (s *Service) startupSandboxes(ctx context.Context) (map[string]*startupSandbox, error) {
	boxes := make(map[string]*startupSandbox)
	err := s.db.ReadTx(ctx, func(r store.Reader) error {
		paused, err := r.ListPausedSandboxes()
		if err != nil {
			return err
		}
		pending, err := r.ListPendingSandboxes()
		if err != nil {
			return err
		}
		running, err := r.ListRunningSandboxes()
		if err != nil {
			return err
		}
		for _, group := range [][]store.SandboxRecord{paused, running, pending} {
			for _, box := range group {
				boxes[box.Sandbox.ID] = &startupSandbox{
					box: box,
				}
			}
		}
		instances, err := r.ListUnreleasedInstances()
		if err != nil {
			return err
		}
		for _, inst := range instances {
			if inst.SandboxID == "" || inst.State == store.InstanceStateReleasing {
				continue
			}
			b := boxes[inst.SandboxID]
			if b == nil {
				box, err := r.GetSandboxByID(inst.SandboxID)
				if err != nil {
					return err
				}
				b = &startupSandbox{
					box: box,
				}
				boxes[inst.SandboxID] = b
			}
			b.live = inst
		}
		return nil
	})
	return boxes, err
}

func (s *Service) adoptRunning(ctx context.Context, b *startupSandbox) bool {
	v, inst := b.box.Sandbox, b.live
	if v.State != types.SandboxStateRunning || b.box.PendingOp != store.PendingOpNone {
		return false
	}
	if inst.State != store.InstanceStateActive || inst.Shape != v.Shape || inst.ImageDigest != b.box.BaseImageDigest {
		return false
	}
	r, err := decodeReceipt(inst)
	if err != nil || !instanceRunning(ctx, s.cfg.Runtime, r) {
		return false
	}
	// Capture and fork can leave FIFREEZE in effect with vCPUs running.
	if _, err := s.cfg.Runtime.UnquiesceGuest(ctx, *r); err != nil {
		return false
	}
	bound, err := s.cfg.Egress.BindEgress(ctx, protocol.BindEgressRequest{
		Namespace:  v.Namespace,
		SandboxID:  v.ID,
		InstanceID: inst.ID,
		Endpoint:   r.Endpoints.EgressEndpoint(),
		Egress: types.EgressSpec{
			AllowedHosts: v.AllowedHosts,
			SealedBlob:   b.box.SealedBlob,
		},
	})
	b.vsockPath = r.Endpoints.VsockSocketPath
	return err == nil && bound.Bound
}

func (s *Service) revokeStartup(ctx context.Context, sandboxID, instanceID string) error {
	revoke, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, err := s.cfg.Egress.RevokeEgress(revoke, protocol.RevokeEgressRequest{
		SandboxID:  sandboxID,
		InstanceID: instanceID,
	})
	return err
}

func (s *Service) recoverSandbox(ctx context.Context, b *startupSandbox) error {
	v := b.box.Sandbox
	if b.live.ID != "" {
		if err := s.revokeStartup(ctx, v.ID, b.live.ID); err != nil {
			return err
		}
	}
	next, err := s.startupState(ctx, b)
	if err != nil {
		return err
	}
	if next == v.State && b.live.ID == "" && b.box.PendingOp == store.PendingOpNone {
		return nil
	}
	now := s.cfg.Clock()
	return s.db.WriteTx(ctx, func(tx store.Tx) error {
		if b.live.ID != "" {
			if err := tx.MarkInstanceReleasing(b.live.ID, now); err != nil {
				return err
			}
		}
		if next == v.State {
			if b.box.PendingOp != store.PendingOpNone {
				return tx.ClearSandboxPending(v.ID, now)
			}
			return nil
		}
		update := store.SandboxTransitionUpdate{
			Namespace:        v.Namespace,
			SandboxID:        v.ID,
			ExpectedRevision: v.Revision,
			NextState:        next,
			UpdatedAt:        now,
		}
		if next == types.SandboxStateFailed {
			update.FailureReason = "startup recovery failed"
		}
		if _, err := tx.CommitSandboxTransition(update); err != nil {
			return err
		}
		if b.sleep.InternalSandboxID == v.ID && b.sleep.Snapshot.State != types.SnapshotStateDeleting {
			return tx.MarkInternalSnapshotDeleting(b.sleep.Snapshot.ID, now)
		}
		return nil
	})
}

func (s *Service) startupState(ctx context.Context, b *startupSandbox) (types.SandboxState, error) {
	v, op := b.box.Sandbox, b.box.PendingOp
	var image store.ImageRecord
	if v.State == types.SandboxStatePaused {
		err := s.db.ReadTx(ctx, func(r store.Reader) error {
			var err error
			b.sleep, err = r.GetInternalSnapshot(b.box.SleepSnapshotID)
			if err != nil || op == store.PendingOpDestroy {
				return err
			}
			image, err = r.GetImage(b.box.BaseImageDigest)
			return err
		})
		if err != nil && !isMissing(err) {
			return "", err
		}
	}
	switch {
	case op == store.PendingOpDestroy || v.State == types.SandboxStateCreating:
		return types.SandboxStateDestroyed, nil
	case v.State.Terminal():
		return v.State, nil
	case v.State == types.SandboxStatePaused && (op == store.PendingOpNone || op == store.PendingOpResume):
		snap := b.sleep.Snapshot
		if b.sleep.InternalSandboxID != v.ID || snap.Namespace != v.Namespace || snap.State != types.SnapshotStateReady {
			break
		}
		if snap.Shape != v.Shape || snap.ImageDigest != b.box.BaseImageDigest || image.Image.State != types.ImageStateReady {
			break
		}
		if err := s.verifySource(ctx, launchSource{
			image:    image,
			snapshot: &b.sleep,
		}); err == nil {
			return types.SandboxStatePaused, nil
		}
	}
	return types.SandboxStateFailed, ctx.Err()
}

func (s *Service) collectStartup(ctx context.Context) error {
	// This write refreshes the ledger even when there is nothing to collect.
	// Each confirmed teardown or source deletion synchronizes it again.
	now := s.cfg.Clock()
	if err := s.ledger.write(ctx, s.db, nil, func(tx store.Tx) error {
		_, err := tx.MarkAllStandbyReleasing(now)
		return err
	}); err != nil {
		return err
	}
	_, err := s.RetryReleasingInstances(ctx)
	return errors.Join(err, s.ReclaimDeletingSources(ctx))
}

// There are no live writers before the listeners open. Only here can we safely
// abandon all pre-effect reservations, unfinished captures, and residual
// importing images (transitioned to deleting via MarkImportingImagesDeleting).
func (s *Service) prepareRecovery(ctx context.Context, bootID string) error {
	now := s.cfg.Clock()
	return s.db.WriteTx(ctx, func(tx store.Tx) error {
		node, err := tx.GetNodeState()
		if err != nil {
			return err
		}
		node.BootID = bootID
		node.UpdatedAt = now
		if err := tx.UpsertNodeState(node); err != nil {
			return err
		}
		if _, err := tx.SealCrossedEffectIdempotency(now); err != nil {
			return err
		}
		if err := tx.DeleteAllPreEffectIdempotency(); err != nil {
			return err
		}
		if _, err := tx.MarkImportingImagesDeleting(now); err != nil {
			return err
		}
		return tx.DiscardCapturingSnapshots(now)
	})
}

// RunPeriodicMaintenance advances expiration, teardown, cache and source reclamation.
func (s *Service) RunPeriodicMaintenance(ctx context.Context) error {
	expired := s.ReconcileExpiredSandboxes(ctx)
	_, released := s.RetryReleasingInstances(ctx)
	standby := s.ReplenishStandbyCache(ctx)
	sources := s.ReclaimDeletingSources(ctx)
	cutoff := s.cfg.Clock().Add(-s.cfg.ReleasedRetention)
	archive := s.db.WriteTx(ctx, func(tx store.Tx) error {
		_, err := tx.DeleteReleasedInstancesBefore(cutoff)
		return err
	})
	return errors.Join(expired, released, standby, sources, archive)
}
