package core

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

type monitoredVM struct {
	*releaseRuntime

	verify func(context.Context) (runtime.VMState, error)
}

func (v *monitoredVM) VerifyAndAdopt(ctx context.Context, receipt runtime.InstanceReceipt) (runtime.AdoptResult, error) {
	state, err := v.verify(ctx)
	return runtime.AdoptResult{
		State:   state,
		Receipt: receipt,
	}, err
}

func monitorFixture(t *testing.T) (*Service, *monitoredVM, *captureVM, store.InstanceRecord) {
	t.Helper()
	s, guest, _ := captureFixture(t)
	vm := &monitoredVM{
		releaseRuntime: &releaseRuntime{
			Manager: guest,
		},
	}
	s.cfg.Runtime = vm
	var inst store.InstanceRecord
	sourceOK(t, s.db.ReadTx(t.Context(), func(r store.Reader) error {
		var err error
		inst, err = r.GetLiveInstanceForSandbox("parent")
		return err
	}))
	return s, vm, guest, inst
}

func monitorResult[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(5 * time.Second):
		t.Fatal("monitor did not make progress")
	}
	var zero T
	return zero
}

func monitorSandbox(t *testing.T, s *Service) store.SandboxRecord {
	t.Helper()
	var box store.SandboxRecord
	sourceOK(t, s.db.ReadTx(t.Context(), func(r store.Reader) error {
		var err error
		box, err = r.GetSandboxByID("parent")
		return err
	}))
	return box
}

func TestMonitorUnexpectedExit(t *testing.T) {
	s, vm, guest, inst := monitorFixture(t)
	gate := s.gates.GetOrCreate(inst.SandboxID)
	ticket, err := gate.Admit(t.Context(), inst.SandboxID)
	sourceOK(t, err)
	defer ticket.Release()
	vm.verify = func(context.Context) (runtime.VMState, error) {
		return "", errors.New("lost process")
	}
	done := make(chan error, 1)
	s.monitor = NewInstanceMonitor(vm, time.Millisecond, func(ctx context.Context, id, instance, reason string) {
		done <- s.HandleInstanceFailure(ctx, id, instance, reason)
	})
	s.monitor.Watch(inst.SandboxID, inst)
	sourceOK(t, monitorResult(t, done))
	sourceOK(t, s.HandleInstanceFailure(t.Context(), inst.SandboxID, inst.ID, "duplicate"))
	b := monitorSandbox(t, s).Sandbox
	if b.State != types.SandboxStateFailed || b.Revision != 2 || b.FailureReason == "" || b.FailureReason == "duplicate" {
		t.Fatalf("unexpected failure transition: %+v", b)
	}
	if _, open := gate.InstanceID(); open || ticket.Context.Err() == nil || !guest.revoked {
		t.Fatal("failed VM retained access")
	}
	checkReleaseState(t, s.db, inst.ID, store.InstanceStateReleased)
	if len(vm.destroyed) != 1 || vm.destroyed[0].InstanceID != inst.ID || s.ledger.Snapshot().Committed.VCPUs != 0 {
		t.Fatal("VM was not reclaimed exactly once")
	}
}

func TestMonitorCaptureRechecksAfterThaw(t *testing.T) {
	s, vm, guest, inst := monitorFixture(t)
	started := make(chan struct{}, 1)
	done := make(chan error, 1)
	continued := make(chan struct{})
	probes := 0
	vm.verify = func(ctx context.Context) (runtime.VMState, error) {
		probes++
		switch probes {
		case 1:
			return runtime.VMStatePaused, nil
		case 2:
			if guest.paused || guest.frozen {
				return runtime.VMStatePaused, nil
			}
			return runtime.VMStateRunning, nil
		default:
			close(continued)
			<-ctx.Done()
			return "", ctx.Err()
		}
	}
	s.monitor = NewInstanceMonitor(vm, time.Millisecond, func(ctx context.Context, id, instance, reason string) {
		started <- struct{}{}
		done <- s.HandleInstanceFailure(ctx, id, instance, reason)
	})
	guest.save = func() error {
		s.monitor.Watch(inst.SandboxID, inst)
		monitorResult(t, started)
		return nil
	}
	snap, err := s.CaptureSnapshot(t.Context(), "a", "online", types.CaptureSnapshotRequest{
		SandboxID: inst.SandboxID,
	})
	sourceOK(t, err)
	defer func() {
		sourceOK(t, s.DeleteSnapshot(t.Context(), "a", "remove", types.DeleteSnapshotRequest{
			SnapshotID: snap.ID,
		}))
	}()
	sourceOK(t, monitorResult(t, done))
	monitorResult(t, continued)
	s.monitor.Close()
	b := monitorSandbox(t, s).Sandbox
	if b.State != types.SandboxStateRunning || b.Revision != 1 || guest.revoked {
		t.Fatal("capture interrupted the running parent")
	}
}

func TestMonitorUnwatchAndStaleSignals(t *testing.T) {
	s, vm, guest, inst := monitorFixture(t)
	entered := make(chan context.Context, 1)
	vm.verify = func(ctx context.Context) (runtime.VMState, error) {
		entered <- ctx
		<-ctx.Done()
		return "", ctx.Err()
	}
	s.monitor = NewInstanceMonitor(vm, time.Millisecond, func(context.Context, string, string, string) {
		t.Error("intentional stop reported as failure")
	})
	s.monitor.Watch(inst.SandboxID, inst)
	probe := monitorResult(t, entered)
	s.monitor.Unwatch(inst.SandboxID, "previous")
	sourceOK(t, probe.Err())
	sourceOK(t, s.HandleInstanceFailure(t.Context(), inst.SandboxID, "previous", "late exit"))
	s.monitor.Unwatch(inst.SandboxID, inst.ID)
	monitorResult(t, probe.Done())
	s.monitor.Close()
	checkReleaseState(t, s.db, inst.ID, store.InstanceStateActive)
	id, open := s.gates.GetOrCreate(inst.SandboxID).InstanceID()
	if !open || id != inst.ID || guest.revoked || monitorSandbox(t, s).Sandbox.Revision != 1 {
		t.Fatal("stale signal revoked the active instance")
	}
}

func TestMonitorCloseWhileCallbackWaitsForSandbox(t *testing.T) {
	s, vm, guest, inst := monitorFixture(t)
	unlock, err := s.locks.Acquire(t.Context(), inst.SandboxID)
	sourceOK(t, err)
	defer unlock()
	vm.verify = func(context.Context) (runtime.VMState, error) {
		return runtime.VMStatePaused, nil
	}
	started := make(chan struct{})
	s.monitor = NewInstanceMonitor(vm, time.Millisecond, func(ctx context.Context, id, instance, reason string) {
		if id == inst.SandboxID {
			close(started)
		}
		_ = s.HandleInstanceFailure(ctx, id, instance, reason)
	})
	s.monitor.Watch(inst.SandboxID, inst)
	monitorResult(t, started)
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(s.monitor.Close)
		workers.Go(func() {
			s.monitor.Watch("other", inst)
		})
	}
	done := make(chan struct{})
	go func() {
		workers.Wait()
		close(done)
	}()
	monitorResult(t, done)
	if guest.revoked || monitorSandbox(t, s).Sandbox.Revision != 1 {
		t.Fatal("shutdown committed a failure")
	}
}

type unavailableProxy struct {
	EgressClient

	stream context.Context
	err    error
}

func (p unavailableProxy) RevokeEgress(ctx context.Context, _ protocol.RevokeEgressRequest) (protocol.RevokeEgressResponse, error) {
	if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil || p.stream.Err() == nil {
		return protocol.RevokeEgressResponse{}, errors.New("revocation requires a live deadline and severed stream")
	}
	return protocol.RevokeEgressResponse{}, p.err
}

func TestMonitorRevokeFailureStillRemovesTransport(t *testing.T) {
	s, vm, _, inst := monitorFixture(t)
	ticket, err := s.gates.GetOrCreate(inst.SandboxID).Admit(t.Context(), inst.SandboxID)
	sourceOK(t, err)
	defer ticket.Release()
	unavailable := errors.New("proxy offline")
	s.cfg.Egress = unavailableProxy{
		stream: ticket.Context,
		err:    unavailable,
	}
	err = s.HandleInstanceFailure(t.Context(), inst.SandboxID, inst.ID, "unexpected exit")
	if !errors.Is(err, unavailable) {
		t.Fatalf("missing revocation error: %v", err)
	}
	if len(vm.destroyed) != 1 || monitorSandbox(t, s).Sandbox.State != types.SandboxStateFailed {
		t.Fatal("proxy outage prevented VM teardown")
	}
	checkReleaseState(t, s.db, inst.ID, store.InstanceStateReleased)
}

func TestMonitorPendingFailureSurvivesCancellation(t *testing.T) {
	for _, op := range []store.PendingOp{store.PendingOpPause, store.PendingOpSetEgress} {
		t.Run(string(op), func(t *testing.T) {
			s, vm, guest, inst := monitorFixture(t)
			vm.blocked = inst.ID
			unlock, err := s.locks.Acquire(t.Context(), inst.SandboxID)
			sourceOK(t, err)
			defer unlock()
			var box store.SandboxRecord
			sourceOK(t, s.db.WriteTx(t.Context(), func(tx store.Tx) error {
				var err error
				box, err = tx.SetSandboxPending(store.SandboxPendingUpdate{
					Namespace:        "a",
					SandboxID:        inst.SandboxID,
					PendingOp:        op,
					ExpectedRevision: 1,
					UpdatedAt:        s.cfg.Clock(),
				})
				return err
			}))
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			err = s.failRunning(ctx, box.Sandbox, inst.ID, "operation failed")
			if !errors.Is(err, runtime.ErrReleaseBlocked) {
				t.Fatalf("expected blocked teardown, got %v", err)
			}
			failed := monitorSandbox(t, s)
			if failed.PendingOp != store.PendingOpNone || failed.Sandbox.State != types.SandboxStateFailed || failed.Sandbox.Revision != 2 || !guest.revoked {
				t.Fatal("pending failure did not converge")
			}
			checkReleaseState(t, s.db, inst.ID, store.InstanceStateReleasing)
			if s.ledger.Snapshot().Committed.VCPUs == 0 {
				t.Fatal("blocked release returned capacity")
			}
		})
	}
}
