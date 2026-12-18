package core

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

type startupHost struct {
	*lifecycleHost

	state   runtime.VMState
	thawErr error
	blocked string
	revoked []protocol.RevokeEgressRequest
}

func (h *startupHost) VerifyAndAdopt(_ context.Context, r runtime.InstanceReceipt) (runtime.AdoptResult, error) {
	h.record("verify")
	return runtime.AdoptResult{
		State:   h.state,
		Receipt: r,
	}, nil
}

func (h *startupHost) UnquiesceGuest(context.Context, runtime.InstanceReceipt) (protocol.ControlUnquiesceResponse, error) {
	h.record("thaw")
	return protocol.ControlUnquiesceResponse{}, h.thawErr
}

func (h *startupHost) DestroyInstance(ctx context.Context, target runtime.DestroyTarget) error {
	if target.InstanceID == h.blocked {
		return runtime.ErrReleaseBlocked
	}
	return h.lifecycleHost.DestroyInstance(ctx, target)
}

func (h *startupHost) RevokeEgress(ctx context.Context, req protocol.RevokeEgressRequest) (protocol.RevokeEgressResponse, error) {
	h.revoked = append(h.revoked, req)
	if req.InstanceID == h.binding.InstanceID {
		box, err := h.service.sandboxRecord(ctx, h.binding.Namespace, req.SandboxID)
		if err != nil || box.Sandbox.State.Terminal() {
			return protocol.RevokeEgressResponse{}, errors.New("lost running baseline before revoke")
		}
	}
	return h.lifecycleHost.RevokeEgress(ctx, req)
}

func restartForStartup(t *testing.T, h *lifecycleHost) (*Service, *startupHost) {
	t.Helper()
	cfg := h.service.cfg
	sourceOK(t, h.service.Close())
	cfg.Store = nil
	host := &startupHost{
		lifecycleHost: h,
		state:         runtime.VMStateRunning,
	}
	cfg.Runtime, cfg.Egress = host, host
	s, err := NewService(cfg)
	sourceOK(t, err)
	t.Cleanup(func() {
		sourceOK(t, s.Close())
	})
	h.service = s
	return s, host
}

func TestStartupAdoption(t *testing.T) {
	s, h, req := newLifecycle(t)
	box := coldSandbox(t, s, h, req)
	stage, err := h.Layout().NewStagingDir("interrupted-")
	sourceOK(t, err)
	binding := h.binding
	h.ping.Bindings = []protocol.EgressBindingSummary{
		{
			Namespace:  box.Namespace,
			SandboxID:  box.ID,
			InstanceID: binding.InstanceID,
		},
		{
			Namespace:  box.Namespace,
			SandboxID:  box.ID,
			InstanceID: "previous",
		},
	}
	s, host := restartForStartup(t, h)
	sourceOK(t, s.ReconcileStartup(t.Context()))
	h.expect(t, "revoke", "verify", "thaw", "bind")
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staging survived recovery: %v", err)
	}
	if len(host.revoked) != 1 || host.revoked[0].InstanceID != "previous" {
		t.Fatalf("unexpected revocations %v", host.revoked)
	}
	h.checkTransition(t, box, types.SandboxStateRunning, box.Revision)
	ticket := liveTicket(t, s, h, box.ID)
	s.monitor.mu.Lock()
	defer s.monitor.mu.Unlock()
	watch := s.monitor.watches[box.ID]
	if watch == nil || watch.id != binding.InstanceID || ticket.InstanceID != watch.id {
		t.Fatal("admission and liveness watch must follow the adopted instance")
	}
}

func interruptStartup(t *testing.T, s *Service, box store.SandboxRecord, op store.PendingOp) {
	t.Helper()
	sourceOK(t, s.db.WriteTx(t.Context(), func(tx store.Tx) error {
		_, err := tx.SetSandboxPending(store.SandboxPendingUpdate{
			Namespace:        box.Sandbox.Namespace,
			SandboxID:        box.Sandbox.ID,
			ExpectedRevision: box.Sandbox.Revision,
			PendingOp:        op,
			UpdatedAt:        s.cfg.Clock(),
		})
		if err != nil || op != store.PendingOpResume {
			return err
		}
		return tx.CreateInstance(startupInstance(box, "partial"))
	}))
}

func TestStartupInterruptedRunning(t *testing.T) {
	for _, tc := range []struct {
		name         string
		op           store.PendingOp
		fault        func(*startupHost)
		beforeRevoke []string
	}{
		{
			name: "paused VMM",
			fault: func(h *startupHost) {
				h.state = runtime.VMStatePaused
			},
			beforeRevoke: []string{"verify"},
		},
		{
			name: "thaw failed",
			fault: func(h *startupHost) {
				h.thawErr = errors.New("frozen")
			},
			beforeRevoke: []string{"verify", "thaw"},
		},
		{
			name: "bind failed",
			fault: func(h *startupHost) {
				h.bindErr = errors.New("unbound")
			},
			beforeRevoke: []string{"verify", "thaw", "bind"},
		},
		{
			name: "interrupted pause",
			op:   store.PendingOpPause,
		},
		{
			name: "uncertain policy",
			op:   store.PendingOpSetEgress,
		},
		{
			name: "destroy",
			op:   store.PendingOpDestroy,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, h, req := newLifecycle(t)
			box := coldSandbox(t, s, h, req)
			if tc.op != store.PendingOpNone {
				interruptStartup(t, s, persistedBox(t, s, box.ID), tc.op)
			}
			s, host := restartForStartup(t, h)
			if tc.fault != nil {
				tc.fault(host)
			}
			sourceOK(t, s.ReconcileStartup(t.Context()))
			h.expect(t, append(tc.beforeRevoke, "revoke", "destroy", "remove-volume")...)
			sourceOK(t, h.closed(box.ID))
			want := types.SandboxStateFailed
			if tc.op == store.PendingOpDestroy {
				want = types.SandboxStateDestroyed
			}
			got := persistedBox(t, s, box.ID).Sandbox
			h.checkTransition(t, got, want, box.Revision+1)
		})
	}
}

func TestStartupRunningWithoutLiveInstance(t *testing.T) {
	s, h, req := newLifecycle(t)
	box := coldSandbox(t, s, h, req)
	id := h.binding.InstanceID
	h.ping.Bindings = []protocol.EgressBindingSummary{
		{
			Namespace:  box.Namespace,
			SandboxID:  box.ID,
			InstanceID: id,
		},
	}
	sourceOK(t, s.db.WriteTx(t.Context(), func(tx store.Tx) error {
		return tx.MarkInstanceReleasing(id, s.cfg.Clock())
	}))
	s, _ = restartForStartup(t, h)
	sourceOK(t, s.ReconcileStartup(t.Context()))
	h.expect(t, "revoke", "destroy", "remove-volume")
	checkReleaseState(t, s.db, id, store.InstanceStateReleased)
	got := persistedBox(t, s, box.ID).Sandbox
	h.checkTransition(t, got, types.SandboxStateFailed, box.Revision+1)
}

func TestStartupSleepRecovery(t *testing.T) {
	for _, tc := range []struct {
		name string
		op   store.PendingOp
		want types.SandboxState
	}{
		{
			name: "draining",
			want: types.SandboxStatePaused,
		},
		{
			name: "resume",
			op:   store.PendingOpResume,
			want: types.SandboxStatePaused,
		},
		{
			name: "missing files",
			want: types.SandboxStateFailed,
		},
		{
			name: "destroy",
			op:   store.PendingOpDestroy,
			want: types.SandboxStateDestroyed,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, h, req := newLifecycle(t)
			paused := pauseBox(t, s, h, coldSandbox(t, s, h, req))
			ctx, box := t.Context(), paused.Sandbox
			before := s.ledger.Snapshot()
			switch tc.name {
			case "draining":
				_, err := s.SetDraining(ctx, types.SetDrainingRequest{
					Draining: true,
				})
				sourceOK(t, err)
			case "missing files":
				sourceOK(t, h.RemoveSnapshot(ctx, paused.SleepSnapshotID))
			default:
				interruptStartup(t, s, paused, tc.op)
			}
			s, _ = restartForStartup(t, h)
			sourceOK(t, s.ReconcileStartup(ctx))
			sourceOK(t, h.closed(box.ID))
			got := persistedBox(t, s, box.ID)
			if tc.want == types.SandboxStatePaused {
				h.checkTransition(t, got.Sandbox, tc.want, box.Revision)
				if got.SleepSnapshotID != paused.SleepSnapshotID || before != s.ledger.Snapshot() {
					t.Fatal("rollback lost the sleep snapshot or leaked a replacement")
				}
				return
			}
			h.checkTransition(t, got.Sandbox, tc.want, box.Revision+1)
			if got.SleepSnapshotID != "" || s.ledger.Snapshot().StaticDiskBytes >= before.StaticDiskBytes {
				t.Fatal("terminal sandbox retained its sleep snapshot")
			}
		})
	}
}

func startupInstance(box store.SandboxRecord, id string) store.InstanceRecord {
	return store.InstanceRecord{
		ID:               id,
		State:            store.InstanceStateStarting,
		SandboxID:        box.Sandbox.ID,
		ImageDigest:      box.BaseImageDigest,
		SourceSnapshotID: box.SleepSnapshotID,
		Shape:            box.Sandbox.Shape,
		CgroupPath:       "/leaf/" + id,
		BootID:           "boot",
		CreatedAt:        box.Sandbox.CreatedAt,
		UpdatedAt:        box.Sandbox.UpdatedAt,
	}
}

func TestStartupUnpublishedForkAndStandby(t *testing.T) {
	s, h, req := newLifecycle(t)
	parent := coldSandbox(t, s, h, req)
	child := persistedBox(t, s, parent.ID)
	child.Sandbox.ID = "child"
	child.Sandbox.State = types.SandboxStateCreating
	child.PendingOp = store.PendingOpFork
	cache := startupInstance(child, "cache")
	cache.SandboxID = ""
	cache.State = store.InstanceStateStandby
	sourceOK(t, s.db.WriteTx(t.Context(), func(tx store.Tx) error {
		if err := tx.CreateSandbox(child); err != nil {
			return err
		}
		if err := tx.CreateInstance(startupInstance(child, "blocked")); err != nil {
			return err
		}
		return tx.CreateInstance(cache)
	}))
	s, host := restartForStartup(t, h)
	host.blocked = "blocked"
	sourceOK(t, s.ReconcileStartup(t.Context()))
	h.checkTransition(t, parent, types.SandboxStateRunning, parent.Revision)
	got := persistedBox(t, s, child.Sandbox.ID).Sandbox
	h.checkTransition(t, got, types.SandboxStateDestroyed, child.Sandbox.Revision+1)
	checkReleaseState(t, s.db, "blocked", store.InstanceStateReleasing)
	checkReleaseState(t, s.db, "cache", store.InstanceStateReleased)
	if s.ledger.Snapshot().Committed.VCPUs != 2*req.Shape.VCPUs {
		t.Fatal("capacity must still charge the parent and blocked child")
	}
}

func TestStartupInterruptedCaptures(t *testing.T) {
	s, h, req := newLifecycle(t)
	parent := coldSandbox(t, s, h, req)
	ctx := t.Context()
	src, err := s.captureSource(ctx, "a", parent.ID, "interrupted")
	sourceOK(t, err)
	now := s.cfg.Clock()
	sourceOK(t, s.db.WriteTx(ctx, func(tx store.Tx) error {
		for _, ns := range []string{"a", "b"} {
			_, _, err := tx.ReserveIdempotency(store.IdempotencyRecord{
				Namespace:   ns,
				Key:         "capture",
				Op:          "capture",
				RequestHash: []byte{1},
				TargetID:    src.snapshot.ID,
				CreatedAt:   now,
				UpdatedAt:   now,
			})
			if err != nil {
				return err
			}
		}
		if err := tx.MarkIdempotencyCrossedEffect("a", "capture", now); err != nil {
			return err
		}
		return tx.CreateSnapshot(store.SnapshotRecord{
			Snapshot:  src.snapshot,
			UpdatedAt: now,
		})
	}))
	s, _ = restartForStartup(t, h)
	sourceOK(t, s.ReconcileStartup(ctx))
	sourceOK(t, s.db.ReadTx(ctx, func(r store.Reader) error {
		if _, err := r.GetIdempotency("b", "capture"); !isMissing(err) {
			t.Fatal("pre-effect key survived startup")
		}
		rec, err := r.GetIdempotency("a", "capture")
		if err != nil {
			return err
		}
		if rec.Phase != store.IdempotencyOutcomeUnknown || rec.TargetID != src.snapshot.ID {
			t.Fatal("lost crossed-effect target")
		}
		if _, err := r.GetSnapshot("a", src.snapshot.ID); !isMissing(err) {
			t.Fatal("orphan capture survived startup")
		}
		node, err := r.GetNodeState()
		if err == nil && node.BootID == "" {
			t.Fatal("boot identity not persisted")
		}
		return err
	}))
}
