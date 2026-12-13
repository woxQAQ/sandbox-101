package component_test

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/sqlite"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestExpireLeasesAppliesOnExpirePoliciesAndGuardsDeadline(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()

	killSB := claimSandboxWithPolicy(t, cp, policyClaimSpec{
		mode:     types.PolicyModeNone,
		ttl:      1,
		onExpire: types.OnExpireKill,
	})
	pauseSB := claimSandboxWithPolicy(t, cp, policyClaimSpec{
		mode:     types.PolicyModeNone,
		ttl:      1,
		onExpire: types.OnExpirePause,
	})

	if _, err := cp.App.Sandbox.Release(ctx, cp.Tenant, "", killSB.ID, killSB.Deadline.Add(time.Minute)); !errors.Is(err, sandbox.ErrConflict) {
		t.Fatalf("mismatched LeaseDeadline release returned %v, want sandbox.ErrConflict", err)
	}

	time.Sleep(1100 * time.Millisecond)
	if err := cp.App.Sandbox.ExpireLeases(ctx); err != nil {
		t.Fatal(err)
	}

	gotKill, err := cp.App.Catalog.Get(ctx, cp.Tenant, killSB.ID)
	if err != nil || gotKill.State != types.StateTerminated {
		t.Fatalf("expired kill sandbox = %+v, %v", gotKill, err)
	}
	gotPause, err := cp.App.Catalog.Get(ctx, cp.Tenant, pauseSB.ID)
	if err != nil || gotPause.State != types.StatePaused {
		t.Fatalf("expired pause sandbox = %+v, %v", gotPause, err)
	}
}

func TestExpireLeasesPauseFailureLeavesUnfencedAndRetriesCleanly(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{types.PolicyModeProxy, types.PolicyModeDirect} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			injectedErr := errors.New("injected expire pause fault")
			cp, setFault := openLifecycleFaultCP(t, injectedErr)

			sb := claimSandboxWithPolicy(t, cp, policyClaimSpec{
				mode:     mode,
				ttl:      1,
				onExpire: types.OnExpirePause,
			})
			time.Sleep(1100 * time.Millisecond)
			activationsBefore := len(cp.Guest.Activations)

			// 1) capture.vm failure during ExpireLeases must not fence or re-activate egress.
			setFault("capture.vm")
			if err := cp.App.Sandbox.ExpireLeases(ctx); !errors.Is(err, injectedErr) {
				t.Fatalf("ExpireLeases capture.vm %s = %v, want injected error", mode, err)
			}
			setFault("")
			got, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
			if err != nil || got.State != types.StateRunning || got.Fenced || len(cp.Guest.Activations) != activationsBefore {
				t.Fatalf("after ExpireLeases capture.vm failure: %+v, activations=%d, %v", got, len(cp.Guest.Activations), err)
			}

			// 2) UpdateSandboxPaused + Unpause failure on expired lease must still not fence.
			dropTrigger := installPauseCommitFailTrigger(t, cp.DB)
			cp.Backend.Before = func(op string, _ host.Resource) error {
				if op == "resume" {
					return errors.New("injected expired unpause failure")
				}
				return nil
			}
			if err := cp.App.Sandbox.ExpireLeases(ctx); err == nil {
				t.Fatalf("expected ExpireLeases %s commit+unpause failure", mode)
			}
			cp.Backend.Before = nil
			dropTrigger()
			got, err = cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
			if err != nil || got.State != types.StateRunning || got.Fenced || len(cp.Guest.Activations) != activationsBefore {
				t.Fatalf("expired commit+unpause failure must not fence or re-activate: %+v, %v", got, err)
			}
			assertNoSnapshotsOnDisk(t, cp.StateDir)

			// 3) Subsequent ExpireLeases retry succeeds cleanly and revokes egress.
			if err := cp.App.Sandbox.ExpireLeases(ctx); err != nil {
				t.Fatalf("ExpireLeases retry %s = %v", mode, err)
			}
			paused, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
			if bound, ok := cp.App.Options.Egress.Binding(sb.ID); err != nil || paused.State != types.StatePaused || ok {
				t.Fatalf("expected paused sandbox with revoked binding after ExpireLeases retry: %+v, binding=%+v (ok=%v), %v", paused, bound, ok, err)
			}
		})
	}
}

func TestExpireLeasesSkipsPauseWhenDeadlineChanged(t *testing.T) {
	t.Parallel()

	t.Run("pause_resume_race", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		cp := openLifecycleRealEgressCP(t, nil)

		blocker := claimSandboxWithPolicy(t, cp, policyClaimSpec{
			mode:     types.PolicyModeDirect,
			ttl:      1,
			onExpire: types.OnExpireKill,
		})
		target := claimSandboxWithPolicy(t, cp, policyClaimSpec{
			mode:     types.PolicyModeProxy,
			ttl:      2,
			onExpire: types.OnExpirePause,
		})
		time.Sleep(time.Until(target.Deadline) + 100*time.Millisecond)

		var raced sync.Once
		var raceErr error
		var resumedDeadline time.Time
		cp.Backend.Before = func(op string, res host.Resource) error {
			if op != "network" || res.VMID != blocker.VMID {
				return nil
			}
			raced.Do(func() {
				if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", target.ID, time.Time{}); err != nil {
					raceErr = err
					return
				}
				resumed, err := cp.App.Sandbox.Resume(ctx, cp.Tenant, "", target.ID)
				if err != nil {
					raceErr = err
					return
				}
				resumedDeadline = resumed.Deadline
			})
			return nil
		}

		if err := cp.App.Sandbox.ExpireLeases(ctx); err != nil {
			t.Fatalf("ExpireLeases failed: %v", err)
		}
		cp.Backend.Before = nil
		if raceErr != nil {
			t.Fatalf("Pause->Resume during expire scan failed: %v", raceErr)
		}

		got, err := cp.App.Catalog.Get(ctx, cp.Tenant, target.ID)
		if err != nil || got.State != types.StateRunning || !got.Deadline.Equal(resumedDeadline) {
			t.Fatalf("expected resumed sandbox to remain running: %+v (resumed deadline=%v), %v", got, resumedDeadline, err)
		}
		assertDataplaneAdmitted(t, cp, target.ID)
		assertExplicitPauseWorks(t, cp, target.ID)
	})

	t.Run("concurrent_renew_race", func(t *testing.T) {
		t.Parallel()
		runExpirePauseConcurrentRenewRace(t, false)
	})

	t.Run("concurrent_auto_renew_race", func(t *testing.T) {
		t.Parallel()
		runExpirePauseConcurrentRenewRace(t, true)
	})
}

func holdWriteTx(t *testing.T, db *sqlite.Database) func() {
	t.Helper()
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- store.WithWriteTx(context.Background(), db, func(_ *sql.Tx) error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered
	return func() {
		close(release)
		if err := <-done; err != nil {
			t.Fatalf("holdWriteTx: %v", err)
		}
	}
}

func assertExplicitPauseWorks(t *testing.T, cp *harness.ControlPlane, sandboxID string) {
	t.Helper()
	paused, err := cp.App.Sandbox.Pause(t.Context(), cp.Tenant, "", sandboxID, time.Time{})
	if err != nil || paused.State != types.StatePaused {
		t.Fatalf("explicit Pause(%s) = %+v, %v", sandboxID, paused, err)
	}
}

func runExpirePauseConcurrentRenewRace(t *testing.T, autoRenew bool) {
	t.Helper()
	ctx := t.Context()
	cp := openLifecycleRealEgressCP(t, nil)

	blocker := claimSandboxWithPolicy(t, cp, policyClaimSpec{
		mode:     types.PolicyModeDirect,
		ttl:      1,
		onExpire: types.OnExpireKill,
	})
	targetTTL := int64(1)
	if autoRenew {
		targetTTL = 2
	}
	target := claimSandboxWithPolicy(t, cp, policyClaimSpec{
		mode:      types.PolicyModeProxy,
		ttl:       targetTTL,
		onExpire:  types.OnExpirePause,
		autoRenew: autoRenew,
	})
	if autoRenew {
		// Let half of targetTTL elapse so AdmitData's auto_renew deadline lands
		// well after the original Deadline expires.
		time.Sleep(1 * time.Second)
	}

	// Install the hook before auto-renew can inspect the fake backend.
	scanned := make(chan struct{})
	var markScanned sync.Once
	cp.Backend.Before = func(op string, res host.Resource) error {
		if op == "network" && res.VMID == blocker.VMID {
			markScanned.Do(func() {
				close(scanned)
			})
		}
		return nil
	}

	releaseTx := holdWriteTx(t, cp.DB)
	renewErrCh := make(chan error, 1)
	go func() {
		if autoRenew {
			_, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, target.ID)
			renewErrCh <- err
			return
		}
		_, err := cp.App.Sandbox.Renew(ctx, cp.Tenant, "", target.ID, types.RenewSandboxRequest{
			TTLSeconds: 60,
		})
		renewErrCh <- err
	}()

	time.Sleep(time.Until(target.Deadline) + 100*time.Millisecond)

	expireErrCh := make(chan error, 1)
	go func() {
		expireErrCh <- cp.App.Sandbox.ExpireLeases(ctx)
	}()

	<-scanned
	releaseTx()

	if err := <-renewErrCh; err != nil {
		t.Fatalf("concurrent renew (autoRenew=%v) failed: %v", autoRenew, err)
	}
	if err := <-expireErrCh; err != nil {
		t.Fatalf("ExpireLeases failed: %v", err)
	}
	cp.Backend.Before = nil

	got, err := cp.App.Catalog.Get(ctx, cp.Tenant, target.ID)
	if err != nil || got.State != types.StateRunning || !got.Deadline.After(target.Deadline) {
		t.Fatalf("expected renewed sandbox to remain running: %+v (orig deadline=%v), %v", got, target.Deadline, err)
	}
	assertDataplaneAdmitted(t, cp, target.ID)
	assertExplicitPauseWorks(t, cp, target.ID)
}
