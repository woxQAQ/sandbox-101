package component_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/dataplane"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/sqlite"
	"github.com/woxQAQ/silo/internal/syncx"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestSiloDataReadinessRenewsWithoutRenewingAttachedStreams(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	delivery, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(harness.DefaultShape),
		TTLSeconds: 1,
		AutoRenew:  true,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := delivery.Sandbox.ID
	initial, err := cp.App.Catalog.Get(ctx, cp.Tenant, id)
	if err != nil {
		t.Fatal(err)
	}

	ready, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, id)
	if err != nil || !ready.Deadline.After(initial.Deadline) || ready.ConfigRevision != initial.ConfigRevision+1 {
		t.Fatalf("fresh readiness did not renew lease once: before=%+v after=%+v err=%v", initial, ready, err)
	}

	upstream, err := cp.App.Dataplane.Connect(ctx, cp.Tenant, id)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = upstream.Close()
	}()

	connected, err := cp.App.Catalog.Get(ctx, cp.Tenant, id)
	if err != nil || !connected.Deadline.After(ready.Deadline) || connected.ConfigRevision != ready.ConfigRevision+1 {
		t.Fatalf("fresh connect did not renew lease once: prev=%+v cur=%+v err=%v", ready, connected, err)
	}

	one, two := net.Pipe()
	defer func() {
		_ = one.Close()
	}()
	defer func() {
		_ = two.Close()
	}()

	downstream, err := cp.App.Dataplane.Attach(ctx, cp.Tenant, dataplane.HandoffRequest{
		SandboxID: id,
		Upstream:  upstream,
		Accept: func() (net.Conn, error) {
			return one, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = downstream.Close()
	}()

	attached, err := cp.App.Catalog.Get(ctx, cp.Tenant, id)
	if err != nil || !attached.Deadline.Equal(connected.Deadline) || attached.ConfigRevision != connected.ConfigRevision {
		t.Fatalf("downstream handoff unexpectedly renewed lease: before=%+v after=%+v err=%v", connected, attached, err)
	}

	renewed, err := cp.App.Sandbox.Renew(ctx, cp.Tenant, "", id, types.RenewSandboxRequest{
		TTLSeconds: 60,
	})
	if err != nil || !renewed.Deadline.After(connected.Deadline) {
		t.Fatalf("explicit renew failed: %+v, %v", renewed, err)
	}

	waitPastFirstCheck := max(time.Until(connected.Deadline)+150*time.Millisecond, 150*time.Millisecond)
	type doneSignal interface{ Done() <-chan struct{} }
	select {
	case <-upstream.(doneSignal).Done():
		t.Fatal("valid upstream was revoked during lease enforcement after renew")
	case <-downstream.(doneSignal).Done():
		t.Fatal("valid downstream was revoked during lease enforcement after renew")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-time.After(waitPastFirstCheck):
	}

	observed, err := cp.App.Catalog.Get(ctx, cp.Tenant, id)
	if err != nil || !observed.Deadline.Equal(renewed.Deadline) || observed.ConfigRevision != renewed.ConfigRevision {
		t.Fatalf("attached stream mutated lease during enforcement: want=%+v got=%+v err=%v", renewed, observed, err)
	}

	if _, err = cp.App.Dataplane.Connect(ctx, auth.Principal{
		TenantID: "other",
	}, id); !errors.Is(err, auth.ErrNotVisible) {
		t.Fatalf("foreign tenant Connect returned %v, want auth.ErrNotVisible", err)
	}
}

func TestSiloDownstreamHandoffRejectsSupersededConfiguration(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	delivery, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		Image: harness.DefaultImage,
		Shape: harness.ShapePtr(harness.DefaultShape),
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := delivery.Sandbox.ID

	upstream, err := cp.App.Dataplane.Connect(ctx, cp.Tenant, id)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = upstream.Close()
	}()

	if _, err = cp.App.Sandbox.Configure(ctx, cp.Tenant, "", id, types.ConfigureSandboxRequest{
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
		Env: map[string]string{
			"VERSION": "next",
		},
	}); err != nil {
		t.Fatal(err)
	}

	accepted := false
	downstream, err := cp.App.Dataplane.Attach(ctx, cp.Tenant, dataplane.HandoffRequest{
		SandboxID: id,
		Upstream:  upstream,
		Accept: func() (net.Conn, error) {
			accepted = true
			one, two := net.Pipe()
			_ = two.Close()
			return one, nil
		},
	})
	if !errors.Is(err, dataplane.ErrConflict) || accepted || downstream != nil {
		t.Fatalf("late handoff accepted superseded upstream: accepted=%v err=%v", accepted, err)
	}
}

func TestSiloDataAdmissionRepeatsFinalGuard(t *testing.T) {
	t.Parallel()
	for _, change := range []string{"configuration", "release", "shutdown"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()
			cp := harness.OpenControlPlane(t, nil)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			delivery, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
				Image: harness.DefaultImage,
				Shape: harness.ShapePtr(harness.DefaultShape),
				Policy: types.Policy{
					Mode: types.PolicyModeNone,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			id := delivery.Sandbox.ID

			entered, release := make(chan struct{}), make(chan struct{})
			cp.Guest.Before = func(name string, _ host.Resource) error {
				if name == "connect" {
					close(entered)
					<-release
				}
				return nil
			}
			type result struct {
				conn net.Conn
				err  error
			}
			done := make(chan result, 1)
			go func() {
				conn, err := cp.App.Dataplane.Connect(ctx, cp.Tenant, id)
				done <- result{conn, err}
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}

			switch change {
			case "configuration":
				if _, err := cp.App.Sandbox.Configure(ctx, cp.Tenant, "", id, types.ConfigureSandboxRequest{
					Env: map[string]string{
						"REVISION": "new",
					},
					Policy: types.Policy{
						Mode: types.PolicyModeNone,
					},
				}); err != nil {
					t.Fatal(err)
				}
			case "release":
				if _, err := cp.App.Sandbox.Release(ctx, cp.Tenant, "", id, time.Time{}); err != nil {
					t.Fatal(err)
				}
			case "shutdown":
				shutdownCtx, stop := context.WithTimeout(ctx, 5*time.Millisecond)
				defer stop()
				_ = cp.App.Close(shutdownCtx)
				if unexpected, err := sqlite.Open(cp.StateDir, false); !errors.Is(err, store.ErrConflict) {
					if unexpected != nil {
						_ = unexpected.Close()
					}
					t.Fatalf("shutdown did not retain writer lock during pending data call: %v", err)
				}
			}

			close(release)
			select {
			case res := <-done:
				if res.conn != nil {
					_ = res.conn.Close()
					t.Fatal("late connection escaped final admission guard")
				}
				if !errors.Is(res.err, dataplane.ErrConflict) && !errors.Is(res.err, syncx.ErrClosing) {
					t.Fatalf("%s returned %v, want dataplane.ErrConflict or syncx.ErrClosing", change, res.err)
				}
			case <-ctx.Done():
				t.Fatal(fmt.Errorf("data admission did not finish: %w", ctx.Err()))
			}
		})
	}
}

func TestDataplaneAutoResumeAndRestartRebind(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	delivery, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(harness.DefaultShape),
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeProxy,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := delivery.Sandbox.ID

	paused, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", id, time.Time{})
	if err != nil || paused.State != types.StatePaused {
		t.Fatalf("pause = %+v, %v", paused, err)
	}
	resumed, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, id)
	if err != nil || resumed.State != types.StateRunning {
		t.Fatalf("auto-resume admit = %+v, %v", resumed, err)
	}

	beforeDeadline := resumed.Deadline
	cp.Reopen(t, nil)

	after, err := cp.App.Catalog.Get(ctx, cp.Tenant, id)
	if err != nil || after.State != types.StateRunning {
		t.Fatalf("after restart get = %+v, %v", after, err)
	}
	if !after.Deadline.Equal(beforeDeadline) {
		t.Fatalf("restart rebind unexpectedly changed deadline: before=%v after=%v", beforeDeadline, after.Deadline)
	}
	if _, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, id); err != nil {
		t.Fatalf("admit after restart failed: %v", err)
	}
}

func claimPausedSandbox(t *testing.T, cp *harness.ControlPlane) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	delivery, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(harness.DefaultShape),
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := delivery.Sandbox.ID
	paused, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", id, time.Time{})
	if err != nil || paused.State != types.StatePaused {
		t.Fatalf("pause = %+v, %v", paused, err)
	}
	return id
}

type admitResult struct {
	sb  types.Sandbox
	err error
}

func startAdmit(ctx context.Context, cp *harness.ControlPlane, principal auth.Principal, id string) <-chan admitResult {
	done := make(chan admitResult, 1)
	go func() {
		sb, err := cp.App.Dataplane.AdmitData(ctx, principal, id)
		done <- admitResult{sb, err}
	}()
	return done
}

func hookFirstResumeBoot(cp *harness.ControlPlane) (bootEntered <-chan struct{}, bootCtxCh <-chan context.Context, release func()) {
	entered := make(chan struct{})
	ctxCh := make(chan context.Context, 1)
	unblock := make(chan struct{})
	var releaseOnce sync.Once
	var bootCalls atomic.Int32
	cp.Backend.BeforeCtx = func(opCtx context.Context, op string, _ host.Resource) error {
		if op == "boot" && bootCalls.Add(1) == 1 {
			ctxCh <- opCtx
			close(entered)
			select {
			case <-opCtx.Done():
				return opCtx.Err()
			case <-unblock:
			}
		}
		return nil
	}
	return entered, ctxCh, func() {
		releaseOnce.Do(func() {
			close(unblock)
		})
	}
}

func TestDataplaneAutoResumeWaiterExitsOnCallerCancel(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	id := claimPausedSandbox(t, cp)
	launchesBefore := cp.Backend.Count("launch")
	removesBefore := cp.Backend.Count("remove")

	bootEntered, _, unblockBoot := hookFirstResumeBoot(cp)
	defer unblockBoot()

	leaderDone := startAdmit(ctx, cp, cp.Tenant, id)
	select {
	case <-bootEntered:
	case res := <-leaderDone:
		t.Fatalf("leader did not reach resume boot: %+v, %v", res.sb, res.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	// Timeout waiter must exit promptly without waiting for the in-flight resume.
	timeoutCtx, stopTimeout := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stopTimeout()
	timeoutDone := startAdmit(timeoutCtx, cp, cp.Tenant, id)
	select {
	case res := <-timeoutDone:
		if !errors.Is(res.err, context.DeadlineExceeded) || !errs.IsTemporary(res.err) {
			t.Fatalf("timeout waiter = %v, want temporary context.DeadlineExceeded", res.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiter remained blocked on in-flight auto-resume after deadline exceeded")
	}

	// Explicitly canceled waiter must also exit promptly.
	cancelCtx, cancelWaiter := context.WithCancel(ctx)
	cancelDone := startAdmit(cancelCtx, cp, cp.Tenant, id)
	time.AfterFunc(20*time.Millisecond, cancelWaiter)
	select {
	case res := <-cancelDone:
		if !errors.Is(res.err, context.Canceled) || !errs.IsTemporary(res.err) {
			t.Fatalf("canceled waiter = %v, want temporary context.Canceled", res.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled waiter remained blocked on in-flight auto-resume after cancellation")
	}

	// Unauthorized caller must reject immediately without waiting on the active flight.
	unauthDone := startAdmit(ctx, cp, auth.Principal{
		TenantID: "other",
	}, id)
	select {
	case res := <-unauthDone:
		if !errors.Is(res.err, auth.ErrNotVisible) {
			t.Fatalf("unauthorized caller = %v, want auth.ErrNotVisible", res.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("unauthorized caller blocked on active auto-resume flight")
	}

	unblockBoot()
	res := <-leaderDone
	if res.err != nil || res.sb.State != types.StateRunning {
		t.Fatalf("leader admit = %+v, %v", res.sb, res.err)
	}
	if got := cp.Backend.Count("launch") - launchesBefore; got != 1 {
		t.Fatalf("resume launches = %d, want 1", got)
	}
	if got := cp.Backend.Count("remove") - removesBefore; got != 0 {
		t.Fatalf("resume candidate removals = %d, want 0", got)
	}
}

func TestDataplaneAutoResumeSurvivesLeaderCancelAndSharesSingleflight(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	id := claimPausedSandbox(t, cp)
	launchesBefore := cp.Backend.Count("launch")
	removesBefore := cp.Backend.Count("remove")

	bootEntered, bootCtxCh, unblockBoot := hookFirstResumeBoot(cp)
	defer unblockBoot()

	// Leader intentionally has no deadline so we can verify Resume still receives
	// an independent bounded timeout context.
	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	defer cancelLeader()

	leaderDone := startAdmit(leaderCtx, cp, cp.Tenant, id)
	select {
	case <-bootEntered:
	case res := <-leaderDone:
		t.Fatalf("leader did not reach resume boot: %+v, %v", res.sb, res.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	bootCtx := <-bootCtxCh
	if deadline, ok := bootCtx.Deadline(); !ok || time.Until(deadline) <= 0 {
		t.Fatalf("auto-resume backend ctx missing bounded deadline: ok=%v deadline=%v", ok, deadline)
	}

	followerDone := startAdmit(ctx, cp, cp.Tenant, id)
	time.Sleep(20 * time.Millisecond)

	cancelLeader()
	select {
	case res := <-leaderDone:
		if !errors.Is(res.err, context.Canceled) || !errs.IsTemporary(res.err) {
			t.Fatalf("leader after cancel = %+v, %v, want temporary context.Canceled", res.sb, res.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("leader stayed blocked after its own context was canceled")
	}
	if err := bootCtx.Err(); err != nil {
		t.Fatalf("leader cancellation aborted shared Resume ctx: %v", err)
	}

	unblockBoot()
	select {
	case res := <-followerDone:
		if res.err != nil || res.sb.State != types.StateRunning {
			t.Fatalf("follower admit = %+v, %v", res.sb, res.err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if got := cp.Backend.Count("launch") - launchesBefore; got != 1 {
		t.Fatalf("resume launches = %d, want 1 (no cold re-resume after leader cancel)", got)
	}
	if got := cp.Backend.Count("remove") - removesBefore; got != 0 {
		t.Fatalf("resume candidate removals = %d, want 0 (no rollback on leader cancel)", got)
	}
}

func TestDataplaneAutoResumeShutdownCancelsAndDrainsDetachedFlight(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	id := claimPausedSandbox(t, cp)

	bootEntered, bootCanceled, allowExit := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var exitOnce sync.Once
	releaseExit := func() {
		exitOnce.Do(func() {
			close(allowExit)
		})
	}
	defer releaseExit()

	var bootCalls atomic.Int32
	cp.Backend.BeforeCtx = func(opCtx context.Context, op string, _ host.Resource) error {
		if op == "boot" && bootCalls.Add(1) == 1 {
			close(bootEntered)
			<-opCtx.Done()
			close(bootCanceled)
			<-allowExit
			return opCtx.Err()
		}
		return nil
	}

	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	defer cancelLeader()
	leaderDone := startAdmit(leaderCtx, cp, cp.Tenant, id)
	select {
	case <-bootEntered:
	case res := <-leaderDone:
		t.Fatalf("leader did not reach resume boot: %v", res.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	cancelLeader()
	select {
	case res := <-leaderDone:
		if !errors.Is(res.err, context.Canceled) {
			t.Fatalf("leader after cancel = %v, want context.Canceled", res.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("leader did not return promptly on cancel")
	}

	select {
	case <-bootCanceled:
		t.Fatal("leader cancel aborted detached auto-resume before daemon shutdown")
	default:
	}

	shortCloseCtx, stopShort := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stopShort()
	closeErr := cp.App.Close(shortCloseCtx)

	select {
	case <-bootCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("daemon shutdown did not cancel detached auto-resume ctx")
	}
	if !errors.Is(closeErr, context.DeadlineExceeded) {
		t.Fatalf("early Close = %v, want context.DeadlineExceeded while detached flight is active", closeErr)
	}
	if unexpected, err := sqlite.Open(cp.StateDir, false); !errors.Is(err, store.ErrConflict) {
		if unexpected != nil {
			_ = unexpected.Close()
		}
		t.Fatalf("shutdown released SQLite writer lock before detached auto-resume drained: %v", err)
	}

	releaseExit()
	if err := cp.App.Close(ctx); err != nil {
		t.Fatalf("final Close after detached auto-resume drain = %v", err)
	}
}

func TestDataplaneAutoResumeBoundedTimeout(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, func(opts *application.Options) {
		opts.AutoResumeTimeout = 500 * time.Millisecond
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	id := claimPausedSandbox(t, cp)
	removesBefore := cp.Backend.Count("remove")

	var blockBoot atomic.Bool
	blockBoot.Store(true)
	cp.Backend.BeforeCtx = func(opCtx context.Context, op string, _ host.Resource) error {
		if op == "boot" && blockBoot.Load() {
			<-opCtx.Done()
			return opCtx.Err()
		}
		return nil
	}

	if _, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, id); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stuck auto-resume = %v, want context.DeadlineExceeded", err)
	}
	if got := cp.Backend.Count("remove") - removesBefore; got != 1 {
		t.Fatalf("timed-out candidate removals = %d, want 1", got)
	}
	view, err := cp.App.Catalog.Get(ctx, cp.Tenant, id)
	if err != nil || view.State != types.StatePaused {
		t.Fatalf("sandbox after auto-resume timeout = %+v, %v, want paused", view, err)
	}

	// Singleflight key must clear after timeout so a subsequent retry succeeds.
	blockBoot.Store(false)
	resumed, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, id)
	if err != nil || resumed.State != types.StateRunning {
		t.Fatalf("retry after auto-resume timeout = %+v, %v, want running", resumed, err)
	}
}
