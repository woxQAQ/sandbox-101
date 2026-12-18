package core

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// ForkSandbox pins a paused parent's sleep snapshot or saves live state
// directly in the child's volume. Neither path publishes a new snapshot.
func (s *Service) ForkSandbox(ctx context.Context, namespace, key string, req types.ForkSandboxRequest) (types.Sandbox, error) {
	return s.writeSandbox(ctx, namespace, key, sandboxWrite{
		op:      "fork",
		request: req,
		apply: func(ctx context.Context, _ store.SandboxRecord, e *IdempotencyExecution) (json.RawMessage, error) {
			if req.ParentSandboxID == e.TargetID() {
				return nil, types.NewError(types.ErrCodeConflict, "fork.id", "", nil)
			}
			s.foreground.Add(1)
			defer s.foreground.Add(-1)
			p, err := s.prepareFork(ctx, namespace, req, e)
			if err != nil {
				return nil, err
			}
			return s.executePlan(ctx, p)
		},
	})
}

// The child's lock protects publication. Release the parent's lock once
// the child owns its backing or pins the sleep snapshot.
func (s *Service) prepareFork(ctx context.Context, ns string, req types.ForkSandboxRequest, e *IdempotencyExecution) (provisionPlan, error) {
	var p provisionPlan
	unlock, err := s.locks.Acquire(ctx, req.ParentSandboxID)
	if err != nil {
		return p, err
	}
	defer unlock()
	var parent store.SandboxRecord
	err = s.db.ReadTx(ctx, func(r store.Reader) error {
		if err := checkDraining(r); err != nil {
			return err
		}
		var err error
		parent, err = r.GetSandbox(ns, req.ParentSandboxID)
		if err != nil {
			return err
		}
		v := parent.Sandbox
		if parent.PendingOp != store.PendingOpNone || (v.State != types.SandboxStateRunning && v.State != types.SandboxStatePaused) {
			return types.NewError(types.ErrCodeConflict, "fork.parent", "", nil)
		}
		if v.State == types.SandboxStatePaused {
			p.box = parent
			return p.readSource(r)
		}
		p.source.image, err = r.GetImage(parent.BaseImageDigest)
		return err
	})
	if err != nil {
		return p, err
	}
	delta := shapeCapacity(parent.Sandbox.Shape)
	if parent.Sandbox.State == types.SandboxStateRunning {
		p.backingBytes = delta.MemoryMiB << 20
		delta.DiskBytes += p.backingBytes
	}
	res, err := s.AcquireCapacityWithPreemption(ctx, delta)
	if err != nil {
		return p, err
	}
	defer s.ledger.Release(res)
	if err := s.verifySource(ctx, p.source); err != nil {
		return p, err
	}
	p.source.resetIdentity = true
	p.execution = e
	p.box = forkChild(parent, req, e.TargetID(), s.cfg.Clock())
	if err := s.reserveInstance(ctx, &p, res); err != nil {
		return p, err
	}
	if p.source.snapshot == nil {
		p.source.backing, err = s.forkBacking(ctx, parent.Sandbox, p.instance.ID)
		if err == nil {
			err = s.accountBacking(ctx, p)
		}
		if err != nil {
			return p, errors.Join(err, s.rollbackInstance(ctx, p))
		}
	}
	return p, nil
}

func forkChild(parent store.SandboxRecord, req types.ForkSandboxRequest, id string, now time.Time) store.SandboxRecord {
	v := parent.Sandbox
	child := store.SandboxRecord{
		BaseImageDigest: parent.BaseImageDigest,
		PendingOp:       store.PendingOpFork,
		TTLSeconds:      req.TTLSeconds,
		SealedBlob:      parent.SealedBlob,
		Sandbox: types.Sandbox{
			ID:           id,
			Namespace:    v.Namespace,
			State:        types.SandboxStateCreating,
			Revision:     1,
			Source:       v.Source,
			Shape:        v.Shape,
			Guest:        v.Guest,
			Lifecycle:    v.Lifecycle,
			AllowedHosts: v.AllowedHosts,
			Labels:       req.Labels,
			CreatedAt:    now,
			UpdatedAt:    now,
			ExpiresAt:    now.Add(time.Duration(req.TTLSeconds) * time.Second),
		},
	}
	if req.Guest != nil {
		child.Sandbox.Guest = *req.Guest
	}
	if req.Lifecycle != nil {
		child.Sandbox.Lifecycle = *req.Lifecycle
	}
	if req.Egress != nil {
		child.Sandbox.AllowedHosts = req.Egress.AllowedHosts
		child.SealedBlob = req.Egress.SealedBlob
	}
	return child
}

func (s *Service) forkBacking(ctx context.Context, parent types.Sandbox, id string) (string, error) {
	src, err := s.captureSource(ctx, parent.Namespace, parent.ID, "")
	if err != nil {
		return "", err
	}
	disk, err := s.cfg.Storage.Layout().InstanceWritablePath(src.receipt.InstanceID)
	if err != nil {
		return "", err
	}
	var dir string
	err = s.withFrozenParent(ctx, src, func() error {
		vol, err := s.cfg.Storage.CloneWritableVolume(ctx, id, disk)
		if err != nil {
			return err
		}
		expected, err := s.cfg.Storage.Layout().InstanceWritablePath(id)
		if err != nil {
			return err
		}
		if vol.InstanceID != id || vol.DiskPath != expected || vol.Dir != filepath.Dir(expected) {
			return errors.New("fork volume does not match reservation")
		}
		dir = filepath.Join(vol.Dir, "backing")
		if err := os.Mkdir(dir, 0o700); err != nil {
			return err
		}
		_, err = s.cfg.Runtime.SaveState(ctx, src.receipt, dir)
		return err
	})
	return dir, err
}

// The memory image dominates the up-front reservation. Include CH device
// state and configuration in the final charge before starting the child.
func (s *Service) accountBacking(ctx context.Context, p provisionPlan) error {
	var size uint64
	for _, name := range []string{"memory-ranges", "config.json", "state.json"} {
		info, err := os.Stat(filepath.Join(p.source.backing, name))
		if err != nil {
			return err
		}
		size += uint64(info.Size())
	}
	res, err := s.AcquireCapacityWithPreemption(ctx, types.Capacity{
		DiskBytes: size - min(size, p.backingBytes),
	})
	if err != nil {
		return err
	}
	defer s.ledger.Release(res)
	return s.ledger.write(ctx, s.db, res, func(tx store.Tx) error {
		return tx.SetInstanceBackingBytes(p.instance.ID, size)
	})
}
