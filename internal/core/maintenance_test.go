package core

import (
	"errors"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

func TestMaintenancePauseAtExpiryPreservesSleepSnapshot(t *testing.T) {
	s, h, req := newLifecycle(t)
	req.Lifecycle.OnExpire = types.ExpireActionPause
	box := coldSandbox(t, s, h, req)
	ticket := liveTicket(t, s, h, box.ID)
	s.cfg.Clock = func() time.Time {
		return box.ExpiresAt
	}
	sourceOK(t, s.ReconcileExpiredSandboxes(t.Context()))
	paused := persistedBox(t, s, box.ID)
	if paused.Sandbox.State != types.SandboxStatePaused || paused.SleepSnapshotID == "" || ticket.Context.Err() == nil {
		t.Fatal("expiry did not isolate and seal the running sandbox")
	}
	sourceOK(t, s.ReconcileExpiredSandboxes(t.Context()))
	again := persistedBox(t, s, box.ID)
	if again.SleepSnapshotID != paused.SleepSnapshotID || again.Sandbox.Revision != box.Revision+1 {
		t.Fatal("repeat expiry changed the sleep snapshot or revision")
	}
}

func TestMaintenancePauseFailureDoesNotBlockLaterDestroy(t *testing.T) {
	s, h, req := newLifecycle(t)
	req.Lifecycle.OnExpire = types.ExpireActionPause
	first := coldSandbox(t, s, h, req)
	ctx := t.Context()
	req.Lifecycle.OnExpire = types.ExpireActionDestroy
	req.TTLSeconds++
	second, err := s.CreateSandbox(ctx, "a", "later", req)
	sourceOK(t, err)
	s.cfg.Clock = func() time.Time {
		return second.ExpiresAt
	}
	failure := errors.New("snapshot ID unavailable")
	s.cfg.IDGenerator = func(string) (string, error) {
		return "", failure
	}
	if err := s.ReconcileExpiredSandboxes(ctx); !errors.Is(err, failure) {
		t.Fatalf("lost pause failure: %v", err)
	}
	if persistedBox(t, s, first.ID).Sandbox.Revision != first.Revision {
		t.Fatal("failed snapshot ID allocation changed the first lease")
	}
	if persistedBox(t, s, second.ID).Sandbox.State != types.SandboxStateDestroyed {
		t.Fatal("pause failure prevented independent destruction")
	}
}

func TestMaintenanceFailedLeaseOverridesPause(t *testing.T) {
	s, h, req := newLifecycle(t)
	req.Lifecycle.OnExpire = types.ExpireActionPause
	box := coldSandbox(t, s, h, req)
	ctx := t.Context()
	sourceOK(t, s.HandleInstanceFailure(ctx, box.ID, h.binding.InstanceID, "lost VM"))
	failed := persistedBox(t, s, box.ID)
	sourceOK(t, s.ReconcileExpiredSandboxes(ctx))
	if persistedBox(t, s, box.ID).Sandbox.State != types.SandboxStateFailed {
		t.Fatal("collected failure before lease expiry")
	}
	s.cfg.Clock = func() time.Time {
		return box.ExpiresAt
	}
	sourceOK(t, s.ReconcileExpiredSandboxes(ctx))
	got := persistedBox(t, s, box.ID).Sandbox
	if got.State != types.SandboxStateDestroyed || got.Revision != failed.Sandbox.Revision+1 {
		t.Fatal("expired failure survived under pause policy")
	}
}

func TestMaintenanceBlockedReleaseBacksOffWithoutHidingAge(t *testing.T) {
	s, rt, _ := releaseService(t,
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
	rt.blocked = "a"
	now := s.cfg.Clock().Add(s.cfg.StuckReleasingAge)
	s.cfg.Clock = func() time.Time {
		return now
	}
	ctx := t.Context()
	for range 2 {
		stuck, err := s.RetryReleasingInstances(ctx)
		sourceOK(t, err)
		if stuck != 1 || len(rt.destroyed) != 2 || s.ledger.Snapshot().Committed.VCPUs != 1 {
			t.Fatal("blocked release lost its charge, retried early or stalled its peer")
		}
	}
	checkReleaseState(t, s.db, "b", store.InstanceStateReleased)
	now = now.Add(time.Second)
	_, err := s.RetryReleasingInstances(ctx)
	sourceOK(t, err)
	if len(rt.destroyed) != 3 {
		t.Fatal("blocked instance was never retried")
	}
	rt.blocked = ""
	now = now.Add(time.Second)
	_, err = s.RetryReleasingInstances(ctx)
	sourceOK(t, err)
	checkReleaseState(t, s.db, "a", store.InstanceStateReleasing)
	now = now.Add(time.Minute)
	stuck, err := s.RetryReleasingInstances(ctx)
	sourceOK(t, err)
	if stuck != 0 || s.ledger.Snapshot().Committed.VCPUs != 0 {
		t.Fatal("successful retry did not clear stuck count and capacity")
	}
	checkReleaseState(t, s.db, "a", store.InstanceStateReleased)
}

func TestMaintenanceArchivesDespiteVolumeFailure(t *testing.T) {
	s, rt, vol := releaseService(t,
		store.InstanceRecord{
			ID:          "old",
			ImageDigest: "one",
			State:       store.InstanceStateReleasing,
		},
		store.InstanceRecord{
			ID:          "busy",
			ImageDigest: "two",
			State:       store.InstanceStateReleasing,
		},
	)
	ctx := t.Context()
	rt.blocked = "busy"
	now := s.cfg.Clock()
	s.cfg.Clock = func() time.Time {
		return now
	}
	sourceOK(t, s.RunPeriodicMaintenance(ctx))
	checkReleaseState(t, s.db, "old", store.InstanceStateReleased)
	now = now.Add(s.cfg.ReleasedRetention + time.Second)
	rt.blocked = ""
	vol.err = errors.New("volume in use")
	if err := s.RunPeriodicMaintenance(ctx); !errors.Is(err, vol.err) {
		t.Fatalf("lost volume failure: %v", err)
	}
	checkReleaseState(t, s.db, "busy", store.InstanceStateReleasing)
	err := s.db.ReadTx(ctx, func(r store.Reader) error {
		_, err := r.GetInstance("old")
		return err
	})
	sourceCode(t, err, types.ErrCodeNotFound)
}
