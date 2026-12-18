package core

import (
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

func workloadFixture(t *testing.T, ttl time.Duration) (*Service, WorkloadAccessRequest, *time.Time) {
	t.Helper()
	s, _, box := captureFixture(t)
	now := box.Sandbox.CreatedAt
	s.cfg.Clock = func() time.Time {
		return now
	}
	s.autoRenew = NewAutoRenewTracker(30*time.Second, s.cfg.Clock)
	box.Sandbox.ID = "workload"
	box.Sandbox.Lifecycle.AutoRenew = true
	box.Sandbox.Lifecycle.WakeOnAccess = true
	box.TTLSeconds = uint64(ttl / time.Second)
	box.Sandbox.ExpiresAt = now.Add(ttl)
	sourceOK(t, s.db.WriteTx(t.Context(), func(tx store.Tx) error {
		return tx.CreateSandbox(box)
	}))
	s.gates.GetOrCreate(box.Sandbox.ID).Open("active", "/workload.sock")
	return s, WorkloadAccessRequest{
		Namespace:      box.Sandbox.Namespace,
		SandboxID:      box.Sandbox.ID,
		Action:         types.ActionSessionOpen,
		AllowAutoRenew: true,
	}, &now
}

func TestWorkloadRenewalPersistsOnlyWhenDue(t *testing.T) {
	s, req, now := workloadFixture(t, time.Hour)
	start := *now
	check := func(elapsed time.Duration, allow bool, revision uint64, extension time.Duration) {
		t.Helper()
		*now = start.Add(elapsed)
		req.AllowAutoRenew = allow
		ticket, err := s.AcquireWorkloadTicket(t.Context(), req)
		sourceOK(t, err)
		defer ticket.Release()
		box, err := s.GetSandbox(t.Context(), req.Namespace, req.SandboxID)
		sourceOK(t, err)
		if box.Revision != revision || !box.ExpiresAt.Equal(start.Add(time.Hour+extension)) {
			t.Fatalf("after %v: revision %d, lease %v", elapsed, box.Revision, box.ExpiresAt.Sub(start))
		}
	}
	check(time.Second, false, 1, 0)
	check(2*time.Second, true, 2, 2*time.Second)
	check(31*time.Second, true, 2, 2*time.Second)
	check(32*time.Second, true, 3, 32*time.Second)
}

func TestWorkloadRenewalLosesCASWithoutThrottlingRetry(t *testing.T) {
	s, req, now := workloadFixture(t, time.Hour)
	*now = now.Add(time.Minute)
	longer := now.Add(2 * time.Hour)
	// Advance the stored revision between the admission read and the first
	// renewal write. A stale admission must not shorten this lease.
	compete := true
	s.autoRenew = NewAutoRenewTracker(30*time.Second, func() time.Time {
		if compete {
			compete = false
			sourceOK(t, s.db.WriteTx(t.Context(), func(tx store.Tx) error {
				_, err := tx.RenewSandbox(store.RenewSandboxUpdate{
					Namespace: req.Namespace,
					SandboxID: req.SandboxID,
					ExpiresAt: longer,
					UpdatedAt: *now,
				})
				return err
			}))
		}
		return *now
	})
	ticket, err := s.AcquireWorkloadTicket(t.Context(), req)
	sourceCode(t, err, types.ErrCodeConflict)
	if ticket != nil {
		t.Fatal("granted a stream after losing the renewal CAS")
	}
	ticket, err = s.AcquireWorkloadTicket(t.Context(), req)
	sourceOK(t, err)
	defer ticket.Release()
	box, err := s.GetSandbox(t.Context(), req.Namespace, req.SandboxID)
	sourceOK(t, err)
	if box.Revision != 3 || !box.ExpiresAt.Equal(longer) {
		t.Fatalf("retry left revision %d with expiration %v", box.Revision, box.ExpiresAt)
	}
}

func TestWorkloadShortLeaseBypassesThrottle(t *testing.T) {
	s, req, now := workloadFixture(t, 61*time.Second)
	for range 2 {
		*now = now.Add(time.Second)
		ticket, err := s.AcquireWorkloadTicket(t.Context(), req)
		sourceOK(t, err)
		ticket.Release()
	}
	box, err := s.GetSandbox(t.Context(), req.Namespace, req.SandboxID)
	sourceOK(t, err)
	if box.Revision != 3 || box.ExpiresAt.Sub(*now) != 61*time.Second {
		t.Fatalf("short lease was throttled at revision %d", box.Revision)
	}
}

func TestWorkloadRejectsExpiredAndPendingBeforeRenewal(t *testing.T) {
	s, req, now := workloadFixture(t, time.Hour)
	*now = now.Add(time.Hour)
	other := req
	other.Namespace = "other"
	_, err := s.AcquireWorkloadTicket(t.Context(), other)
	sourceCode(t, err, types.ErrCodeNotFound)
	_, err = s.AcquireWorkloadTicket(t.Context(), req)
	sourceCode(t, err, types.ErrCodeConflict)
	*now = now.Add(-time.Minute)
	sourceOK(t, s.db.WriteTx(t.Context(), func(tx store.Tx) error {
		_, err := tx.SetSandboxPending(store.SandboxPendingUpdate{
			Namespace:        req.Namespace,
			SandboxID:        req.SandboxID,
			ExpectedRevision: 1,
			PendingOp:        store.PendingOpPause,
			UpdatedAt:        *now,
		})
		return err
	}))
	_, err = s.AcquireWorkloadTicket(t.Context(), req)
	sourceCode(t, err, types.ErrCodeConflict)
	box, err := s.GetSandbox(t.Context(), req.Namespace, req.SandboxID)
	sourceOK(t, err)
	if box.Revision != 1 {
		t.Fatal("rejected access renewed the lease")
	}
}

func TestWorkloadWakeRequiresPermissionAndValidLease(t *testing.T) {
	s, req, now := workloadFixture(t, time.Hour)
	s.gates.CloseAndRemove(req.SandboxID)
	sourceOK(t, s.db.WriteTx(t.Context(), func(tx store.Tx) error {
		box, err := tx.GetSandbox(req.Namespace, req.SandboxID)
		if err != nil {
			return err
		}
		err = tx.CreateSnapshot(store.SnapshotRecord{
			InternalSandboxID: req.SandboxID,
			UpdatedAt:         *now,
			Snapshot: types.Snapshot{
				ID:              "sleep",
				Namespace:       req.Namespace,
				State:           types.SnapshotStateReady,
				SourceSandboxID: req.SandboxID,
				ImageDigest:     box.BaseImageDigest,
				Shape:           box.Sandbox.Shape,
				CreatedAt:       *now,
			},
		})
		if err != nil {
			return err
		}
		_, err = tx.CommitSandboxTransition(store.SandboxTransitionUpdate{
			Namespace:       req.Namespace,
			SandboxID:       req.SandboxID,
			UpdatedAt:       *now,
			NextState:       types.SandboxStatePaused,
			SleepSnapshotID: "sleep",
		})
		return err
	}))
	_, err := s.AcquireWorkloadTicket(t.Context(), req)
	sourceCode(t, err, types.ErrCodeForbidden)
	req.AllowWakeOnAccess = true
	*now = now.Add(time.Hour)
	_, err = s.AcquireWorkloadTicket(t.Context(), req)
	sourceCode(t, err, types.ErrCodeConflict)
	box, err := s.GetSandbox(t.Context(), req.Namespace, req.SandboxID)
	sourceOK(t, err)
	if box.State != types.SandboxStatePaused || box.Revision != 2 {
		t.Fatal("rejected wake changed paused sandbox")
	}
}

func TestWorkloadGateClosureRevokesConcurrentAdmission(t *testing.T) {
	s, _, parent := captureFixture(t)
	req := WorkloadAccessRequest{
		Namespace: parent.Sandbox.Namespace,
		SandboxID: parent.Sandbox.ID,
		Action:    types.ActionPortOpen,
		Port:      8080,
	}
	active, err := s.AcquireWorkloadTicket(t.Context(), req)
	sourceOK(t, err)
	defer active.Release()
	gate, _ := s.gates.Get(req.SandboxID)
	result := make(chan admissionResult, 1)
	go func() {
		ticket, err := s.AcquireWorkloadTicket(t.Context(), req)
		result <- admissionResult{ticket, err}
	}()
	gate.CloseAndSever()
	r := <-result
	if active.Context.Err() == nil {
		t.Fatal("existing stream survived gate closure")
	}
	if r.err != nil {
		sourceCode(t, r.err, types.ErrCodeUnavailable)
		return
	}
	defer r.ticket.Release()
	if r.ticket.Context.Err() == nil {
		t.Fatal("stream survived gate closure")
	}
}
