package component_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestFreezerCaptureDroppedReplyAbortsAndFencesWhenUnrecoverable(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("dropped_freeze_reply_aborts_and_recovers_running", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)
		sb := claimNoneSandbox(t, cp, cp.Tenant, "drop-freeze-ok")

		var droppedOpID string
		cp.Guest.AfterFreeze = func(_ context.Context, _ host.Resource, opID string, out host.GuestFreeze) error {
			if !out.Frozen || out.FreezeGen == 0 {
				t.Errorf("expected guest to have committed freeze before reply drop: %+v", out)
			}
			droppedOpID = opID
			return errs.NewUncertain("test.freeze.reply_lost")
		}

		if _, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "cp-drop-freeze", sb.ID, types.CreateCheckpointRequest{}); err == nil {
			t.Fatal("expected checkpoint to fail when Freeze reply is dropped")
		}
		cp.Guest.AfterFreeze = nil

		if st := cp.Guest.FreezeState(sb.VMID); st.Frozen {
			t.Fatalf("guest remained frozen after AbortFreeze compensation: %+v", st)
		}
		foundAbort := false
		for _, req := range cp.Guest.Thaws {
			if req.Mode == host.GuestThawAbort && req.OpID == droppedOpID {
				foundAbort = true
			}
		}
		if !foundAbort {
			t.Fatalf("expected AbortFreeze for %q, got thaws=%+v", droppedOpID, cp.Guest.Thaws)
		}
		got, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
		if err != nil || got.State != types.StateRunning || got.Fenced {
			t.Fatalf("recoverable dropped Freeze fenced or mutated sandbox: %+v, %v", got, err)
		}
		assertNoSnapshotsOnDisk(t, cp.StateDir)
		assertDataplaneAdmitted(t, cp, sb.ID)
	})

	t.Run("dropped_freeze_reply_with_abort_failure_hard_fences", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)
		sb := claimNoneSandbox(t, cp, cp.Tenant, "drop-freeze-fence")

		cp.Guest.AfterFreeze = func(context.Context, host.Resource, string, host.GuestFreeze) error {
			return errs.NewUncertain("test.freeze.reply_lost")
		}
		cp.Guest.Before = func(op string, _ host.Resource) error {
			if op == "thaw" {
				return errs.NewUncertain("test.abort.timeout")
			}
			return nil
		}

		if _, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "cp-drop-fence", sb.ID, types.CreateCheckpointRequest{}); err == nil {
			t.Fatal("expected checkpoint failure")
		}
		cp.Guest.AfterFreeze = nil
		cp.Guest.Before = nil

		got, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
		if err != nil || got.State != types.StateRunning || !got.Fenced {
			t.Fatalf("unrecoverable AbortFreeze must hard-fence sandbox: %+v, %v", got, err)
		}
		settings, _, err := sandbox.LoadSettings(ctx, cp.DB, sb.ID)
		if err != nil || settings.FenceReason != sandbox.FenceReasonUncertainCapture {
			t.Fatalf("FenceReason = %q (%v), want %q", settings.FenceReason, err, sandbox.FenceReasonUncertainCapture)
		}
		if _, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, sb.ID); !errors.Is(err, sandbox.ErrConflict) {
			t.Fatalf("hard-fenced sandbox admitted traffic: %v", err)
		}

		// Restarting daemon and reconciling bindings must NEVER auto-unfence capture_recovery_uncertain.
		cp.Reopen(t, nil)
		if err := cp.App.Dataplane.ReconcileBindings(); err != nil {
			t.Fatal(err)
		}
		afterRestart, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
		if err != nil || !afterRestart.Fenced {
			t.Fatalf("restart auto-unfenced capture_recovery_uncertain sandbox: %+v, %v", afterRestart, err)
		}
		if _, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, sb.ID); !errors.Is(err, sandbox.ErrConflict) {
			t.Fatalf("hard-fenced sandbox admitted traffic after restart: %v", err)
		}
	})

	t.Run("legacy_guest_definite_incompatible_rejects_without_fencing", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)
		sb := claimNoneSandbox(t, cp, cp.Tenant, "legacy-freeze")

		cp.Guest.Before = func(op string, _ host.Resource) error {
			if op == "freeze" || op == "thaw" {
				return errs.Fail(host.ErrIncompatible, "test.legacy_guest.unauthorized")
			}
			return nil
		}
		if _, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "cp-legacy", sb.ID, types.CreateCheckpointRequest{}); !errors.Is(err, host.ErrIncompatible) {
			t.Fatalf("legacy guest checkpoint = %v, want host.ErrIncompatible", err)
		}
		cp.Guest.Before = nil

		got, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
		if err != nil || got.Fenced {
			t.Fatalf("definite Freeze rejection unexpectedly fenced sandbox: %+v, %v", got, err)
		}
		assertNoSnapshotsOnDisk(t, cp.StateDir)
	})

	t.Run("resume_after_thaw_reply_drop_retries_idempotently", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)
		sb := claimNoneSandbox(t, cp, cp.Tenant, "thaw-retry")

		var droppedOnce atomic.Bool
		cp.Guest.AfterThaw = func(_ context.Context, _ host.Resource, _ host.GuestThawRequest, _ host.GuestFreeze) error {
			if !droppedOnce.Swap(true) {
				return errs.NewUncertain("test.thaw.reply_lost")
			}
			return nil
		}

		ckpt, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "cp-thaw-retry", sb.ID, types.CreateCheckpointRequest{})
		cp.Guest.AfterThaw = nil
		if err != nil || ckpt.ID == "" {
			t.Fatalf("checkpoint with single dropped Thaw reply failed: %+v, %v", ckpt, err)
		}
		if !droppedOnce.Load() {
			t.Fatal("expected AfterThaw fault to fire once")
		}
		if st := cp.Guest.FreezeState(sb.VMID); st.Frozen {
			t.Fatalf("source remained frozen after idempotent Thaw retry: %+v", st)
		}
		assertDataplaneAdmitted(t, cp, sb.ID)
	})

	t.Run("resume_after_unrecoverable_thaw_aborts_publication_and_fences", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)
		sb := claimNoneSandbox(t, cp, cp.Tenant, "thaw-fail")

		var thawAttempts atomic.Int32
		cp.Guest.Before = func(op string, _ host.Resource) error {
			if op == "thaw" {
				thawAttempts.Add(1)
				return errs.NewUncertain("test.thaw.failed")
			}
			return nil
		}
		if _, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "cp-thaw-fail", sb.ID, types.CreateCheckpointRequest{}); err == nil {
			t.Fatal("expected checkpoint failure when Thaw fails permanently")
		}
		cp.Guest.Before = nil
		if got := thawAttempts.Load(); got != 2 {
			t.Fatalf("expected single recovery pass (2 Thaw attempts with 1 retry), got %d", got)
		}

		assertNoSnapshotsOnDisk(t, cp.StateDir)
		got, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
		if err != nil || !got.Fenced {
			t.Fatalf("unrecoverable ResumeAfter Thaw must hard-fence sandbox: %+v, %v", got, err)
		}
		settings, _, err := sandbox.LoadSettings(ctx, cp.DB, sb.ID)
		if err != nil || settings.FenceReason != sandbox.FenceReasonUncertainCapture {
			t.Fatalf("FenceReason = %q (%v), want %q", settings.FenceReason, err, sandbox.FenceReasonUncertainCapture)
		}
	})
}

func TestFreezerCaptureCanceledContextRunsDetachedBoundedRecovery(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	sb := claimNoneSandbox(t, cp, cp.Tenant, "cancel-src")

	reqCtx, cancel := context.WithCancel(t.Context())
	var thawSawActiveCtx atomic.Bool
	var thawHasBoundedDeadline atomic.Bool

	cp.Backend.Before = func(op string, _ host.Resource) error {
		if op == "capture" {
			cancel()
			return reqCtx.Err()
		}
		return nil
	}
	cp.Guest.BeforeCtx = func(callCtx context.Context, op string, _ host.Resource) error {
		if op == "thaw" {
			if callCtx.Err() == nil {
				thawSawActiveCtx.Store(true)
			}
			if dl, ok := callCtx.Deadline(); ok && time.Until(dl) > 0 && time.Until(dl) <= 15*time.Second {
				thawHasBoundedDeadline.Store(true)
			}
		}
		return nil
	}

	if _, err := cp.App.Sandbox.Checkpoint(reqCtx, cp.Tenant, "cp-canceled", sb.ID, types.CreateCheckpointRequest{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled checkpoint = %v, want context.Canceled", err)
	}
	cp.Backend.Before = nil
	cp.Guest.BeforeCtx = nil

	if !thawSawActiveCtx.Load() || !thawHasBoundedDeadline.Load() {
		t.Fatalf("detached recovery context invalid: active=%v bounded=%v", thawSawActiveCtx.Load(), thawHasBoundedDeadline.Load())
	}
	obs, err := cp.Backend.Inspect(t.Context(), cp.Backend.Resources[sb.VMID])
	if err != nil || !obs.Alive || obs.Paused {
		t.Fatalf("source VM remained paused after canceled capture: %+v, %v", obs, err)
	}
	if st := cp.Guest.FreezeState(sb.VMID); st.Frozen {
		t.Fatalf("source guest remained frozen after canceled capture: %+v", st)
	}
	assertDataplaneAdmitted(t, cp, sb.ID)
}

func TestFreezerForkBatchBarrierAndPostThawCommitRollback(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("stage1_failure_leaves_all_siblings_frozen_with_zero_thaws", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, func(opts *application.Options) {
			opts.ForkConcurrency = 4
		})
		src := claimNoneSandbox(t, cp, cp.Tenant, "fork-barrier-src")
		ckpt := checkpointSandbox(t, cp, src.ID)

		baselineUsage, err := sandbox.HostUsage(ctx, cp.DB)
		if err != nil {
			t.Fatal(err)
		}
		thawsBefore := len(cp.Guest.Thaws)

		var binds atomic.Int32
		injectedErr := errors.New("branch-4 bindVMEgress failed")
		cp.Egress.Before = func(op string) error {
			if op == "bind" && binds.Add(1) == 4 {
				return injectedErr
			}
			return nil
		}

		if _, err := cp.App.Sandbox.ForkCheckpoint(ctx, cp.Tenant, "fork-barrier-4", ckpt.ID, types.ForkRequest{
			Count:      4,
			TTLSeconds: 60,
			Policy:     policyForLifecycleMode(types.PolicyModeProxy),
		}); !errors.Is(err, injectedErr) {
			t.Fatalf("4-way fork with branch-4 bind failure = %v, want %v", err, injectedErr)
		}
		cp.Egress.Before = nil

		if len(cp.Guest.Thaws) != thawsBefore {
			t.Fatalf("Stage 1 failure leaked Thaw calls to ready siblings: before=%d after=%d thaws=%+v",
				thawsBefore, len(cp.Guest.Thaws), cp.Guest.Thaws[thawsBefore:])
		}
		cp.Egress.Mu.Lock()
		leakedBinds := len(cp.Egress.Bindings)
		cp.Egress.Mu.Unlock()
		if leakedBinds != 0 {
			t.Fatalf("leaked egress bindings after Stage 1 fork rollback: %d", leakedBinds)
		}
		afterUsage, err := sandbox.HostUsage(ctx, cp.DB)
		if err != nil || afterUsage != baselineUsage {
			t.Fatalf("host budget leaked after Stage 1 fork rollback: got %+v want %+v (%v)", afterUsage, baselineUsage, err)
		}
	})

	t.Run("post_thaw_commit_failure_rolls_back_claim_and_fork", func(t *testing.T) {
		t.Parallel()
		var faultPoint atomic.Value
		faultPoint.Store("")
		commitErr := errors.New("injected sqlite commit failure")
		cp := harness.OpenControlPlane(t, func(opts *application.Options) {
			opts.Fault = func(point string) error {
				if faultPoint.Load().(string) == point {
					return commitErr
				}
				return nil
			}
		})

		src := claimNoneSandbox(t, cp, cp.Tenant, "post-thaw-src")
		ckpt := checkpointSandbox(t, cp, src.ID)
		baselineUsage, err := sandbox.HostUsage(ctx, cp.DB)
		if err != nil {
			t.Fatal(err)
		}

		// 1) Single Clone Claim fails after releaseWorkload (Thaw).
		thawsBefore := len(cp.Guest.Thaws)
		faultPoint.Store("claim.commit")
		if _, err := cp.App.Sandbox.ClaimCheckpoint(ctx, cp.Tenant, "post-thaw-claim", ckpt.ID, types.ClaimCheckpointRequest{
			Policy: policyForLifecycleMode(types.PolicyModeProxy),
		}); !errors.Is(err, commitErr) {
			t.Fatalf("post-thaw claim commit fault = %v, want %v", err, commitErr)
		}
		faultPoint.Store("")
		if len(cp.Guest.Thaws) != thawsBefore+1 {
			t.Fatalf("expected Thaw to run before claim.commit fault: before=%d after=%d", thawsBefore, len(cp.Guest.Thaws))
		}
		cp.Egress.Mu.Lock()
		if len(cp.Egress.Bindings) != 0 {
			cp.Egress.Mu.Unlock()
			t.Fatalf("post-thaw claim rollback leaked egress bindings")
		}
		cp.Egress.Mu.Unlock()
		afterClaimUsage, err := sandbox.HostUsage(ctx, cp.DB)
		if err != nil || afterClaimUsage != baselineUsage {
			t.Fatalf("post-thaw claim rollback leaked budget: got %+v want %+v", afterClaimUsage, baselineUsage)
		}

		// 2) 3-way Fork fails after Stage 2 releaseWorkload (Thaw) on all branches.
		thawsBefore = len(cp.Guest.Thaws)
		faultPoint.Store("fork.commit")
		if _, err := cp.App.Sandbox.ForkCheckpoint(ctx, cp.Tenant, "post-thaw-fork", ckpt.ID, types.ForkRequest{
			Count:  3,
			Policy: policyForLifecycleMode(types.PolicyModeProxy),
		}); !errors.Is(err, commitErr) {
			t.Fatalf("post-thaw fork commit fault = %v, want %v", err, commitErr)
		}
		faultPoint.Store("")
		if len(cp.Guest.Thaws) != thawsBefore+3 {
			t.Fatalf("expected 3 Thaws before fork.commit fault: before=%d after=%d", thawsBefore, len(cp.Guest.Thaws))
		}
		cp.Egress.Mu.Lock()
		if len(cp.Egress.Bindings) != 0 {
			cp.Egress.Mu.Unlock()
			t.Fatalf("post-thaw fork rollback leaked egress bindings")
		}
		cp.Egress.Mu.Unlock()
		afterForkUsage, err := sandbox.HostUsage(ctx, cp.DB)
		if err != nil || afterForkUsage != baselineUsage {
			t.Fatalf("post-thaw fork rollback leaked budget: got %+v want %+v", afterForkUsage, baselineUsage)
		}
	})
}

func TestFreezerRepeatedCrashRecoveryAndTwoFenceClasses(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("crash_after_pause_and_crash_during_rebind_converge_cleanly", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)
		sb := claimSandboxWithPolicy(t, cp, policyClaimSpec{
			mode:     types.PolicyModeProxy,
			ttl:      300,
			onExpire: types.OnExpireKill,
		})

		// Simulate crash #1 right after Freeze + Pause during capture.
		cp.Backend.Mu.Lock()
		obs := cp.Backend.Observations[sb.VMID]
		obs.Paused = true
		obs.Network = true
		cp.Backend.Observations[sb.VMID] = obs
		cp.Backend.Mu.Unlock()
		cp.Guest.ForceFrozen(sb.VMID, "crashed-capture-op", 7)

		// Restart #1: startup recovery must isolate NIC, unpause VMM, and persist rebind_in_progress.
		// Inject a crash (#2) inside Rebind right before releaseWorkload (Thaw).
		crash2Err := errors.New("simulated crash #2 during rebind before thaw")
		cp.Reopen(t, func(opts *application.Options) {
			opts.Fault = func(point string) error {
				if point == "rebind.before_release" {
					return crash2Err
				}
				return nil
			}
		})

		obsAfter1, err := cp.Backend.Inspect(ctx, cp.Backend.Resources[sb.VMID])
		if err != nil || !obsAfter1.Alive || obsAfter1.Paused || obsAfter1.Network {
			t.Fatalf("startup paused VM recovery left unexpected VMM state: %+v, %v", obsAfter1, err)
		}
		view1, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
		if err != nil || !view1.Fenced {
			t.Fatalf("expected rebind_in_progress fence after startup recovery: %+v, %v", view1, err)
		}
		settings1, _, err := sandbox.LoadSettings(ctx, cp.DB, sb.ID)
		if err != nil || settings1.FenceReason != sandbox.FenceReasonRebindInProgress {
			t.Fatalf("FenceReason after startup = %q (%v), want %q", settings1.FenceReason, err, sandbox.FenceReasonRebindInProgress)
		}

		// Background ReconcileBindings enters Rebind and hits crash #2 before Thaw.
		if err := cp.App.Dataplane.ReconcileBindings(); err != nil {
			t.Fatal(err)
		}
		if !cp.Guest.FreezeState(sb.VMID).Frozen {
			t.Fatal("guest thawed despite crash #2 before releaseWorkload")
		}
		settings2, _, err := sandbox.LoadSettings(ctx, cp.DB, sb.ID)
		if err != nil || settings2.FenceReason != sandbox.FenceReasonRebindInProgress {
			t.Fatalf("FenceReason after crash #2 = %q (%v), want %q", settings2.FenceReason, err, sandbox.FenceReasonRebindInProgress)
		}

		// Restart #2 without faults: ReconcileBindings re-enters Rebind, reclaims freeze_gen=7, clears fence.
		cp.Reopen(t, func(opts *application.Options) {
			opts.Fault = nil
		})
		if err := cp.App.Dataplane.ReconcileBindings(); err != nil {
			t.Fatal(err)
		}
		if st := cp.Guest.FreezeState(sb.VMID); st.Frozen {
			t.Fatalf("guest remained frozen after second restart recovery: %+v", st)
		}
		view2, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
		if err != nil || view2.Fenced || view2.State != types.StateRunning {
			t.Fatalf("sandbox not recovered after second restart: %+v, %v", view2, err)
		}
		settings3, _, err := sandbox.LoadSettings(ctx, cp.DB, sb.ID)
		if err != nil || settings3.FenceReason != "" {
			t.Fatalf("FenceReason not cleared after recovery: %q (%v)", settings3.FenceReason, err)
		}
		assertDataplaneAdmitted(t, cp, sb.ID)
	})

	t.Run("rebind_thaw_failure_escalates_to_hard_fence_until_explicit_configure", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)
		sb := claimNoneSandbox(t, cp, cp.Tenant, "escalate-rebind")

		cp.Backend.Mu.Lock()
		obs := cp.Backend.Observations[sb.VMID]
		obs.Paused = true
		cp.Backend.Observations[sb.VMID] = obs
		cp.Backend.Mu.Unlock()
		cp.Guest.ForceFrozen(sb.VMID, "stuck-op", 3)

		// Inject Thaw failure during startup Rebind -> must escalate to hard capture_recovery_uncertain.
		cp.Guest.Before = func(op string, _ host.Resource) error {
			if op == "thaw" {
				return errs.NewUncertain("test.rebind.thaw_timeout")
			}
			return nil
		}
		cp.Reopen(t, nil)
		cp.Guest.Before = nil

		settings, _, err := sandbox.LoadSettings(ctx, cp.DB, sb.ID)
		if err != nil || settings.FenceReason != sandbox.FenceReasonUncertainCapture {
			t.Fatalf("Rebind Thaw failure did not escalate FenceReason: got %q (%v)", settings.FenceReason, err)
		}

		// Subsequent restarts & ReconcileBindings must NOT touch the hard-fenced sandbox.
		thawsBefore := len(cp.Guest.Thaws)
		cp.Reopen(t, nil)
		if err := cp.App.Dataplane.ReconcileBindings(); err != nil {
			t.Fatal(err)
		}
		if len(cp.Guest.Thaws) != thawsBefore {
			t.Fatal("ReconcileBindings retried hard-fenced capture_recovery_uncertain sandbox")
		}
		if _, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, sb.ID); !errors.Is(err, sandbox.ErrConflict) {
			t.Fatalf("AdmitData allowed hard-fenced sandbox: %v", err)
		}

		// Explicit tenant Configure re-runs full prepareActivation + releaseWorkload(Thaw reclaim) and clears fence.
		repaired, err := cp.App.Sandbox.Configure(ctx, cp.Tenant, "repair-hard-fence", sb.ID, types.ConfigureSandboxRequest{
			Policy: types.Policy{
				Mode: types.PolicyModeNone,
			},
		})
		if err != nil || repaired.Fenced {
			t.Fatalf("explicit Configure repair failed: %+v, %v", repaired, err)
		}
		if st := cp.Guest.FreezeState(sb.VMID); st.Frozen {
			t.Fatalf("Configure repair did not unfreeze guest: %+v", st)
		}
		assertDataplaneAdmitted(t, cp, sb.ID)
	})
}

func stripSnapshotFreezerFeature(t *testing.T, cp *harness.ControlPlane, snapID string) {
	t.Helper()
	path := filepath.Join(cp.StateDir, "snapshots", snapID, "manifest.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m snapshot.Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	m.GuestFeatures = nil
	updated, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, updated, 0o400); err != nil {
		t.Fatal(err)
	}
	if err := store.WithWriteTx(t.Context(), cp.DB, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(t.Context(), `UPDATE snapshots SET manifest_sha256=? WHERE id=?`, snapshot.HashManifest(updated), snapID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestFreezerLegacyManifestRejectionAndWarmPoolAdmission(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("legacy_boot_cache_retires_rebuilds_and_warm_claim_syncs_clock", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)
		cp.ReopenWithWarmTargets(t, []sandbox.WarmTarget{
			{
				Image:  harness.DefaultImage,
				Shape:  harness.DefaultShape,
				Target: 1,
			},
		})
		if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
			t.Fatal(err)
		}
		var oldSnapID, oldWarmVMID string
		if err := cp.DB.QueryRowContext(ctx, `SELECT b.snapshot_id, v.id FROM boot_caches b
			JOIN vms v ON v.backing_snapshot_id=b.snapshot_id WHERE v.purpose='warm'`).Scan(&oldSnapID, &oldWarmVMID); err != nil {
			t.Fatal(err)
		}

		// Verify newly captured boot cache manifest carries guest_features: ["workload_freezer"] and warm VM stays frozen.
		if !cp.Guest.FreezeState(oldWarmVMID).Frozen {
			t.Fatal("warm VM did not remain frozen while sitting in warm pool")
		}

		// Strip guest_features to simulate a pre-RFC-0004 BootCache snapshot.
		stripSnapshotFreezerFeature(t, cp, oldSnapID)

		// Image Claim must skip legacy BootCache and degrade cleanly to cold boot.
		coldClaim := claimNoneSandbox(t, cp, cp.Tenant, "legacy-cache-cold")
		if coldClaim.ProvisionSource != types.ProvisionCold || coldClaim.VMID == oldWarmVMID {
			t.Fatalf("claim consumed legacy boot cache / warm VM: %+v", coldClaim)
		}

		// MaintainWarmPool must retire legacy BootCache + old Warm VM and rebuild a fresh freezer-enabled one.
		if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
			t.Fatal(err)
		}
		var newSnapID, newWarmVMID string
		if err := cp.DB.QueryRowContext(ctx, `SELECT b.snapshot_id, v.id FROM boot_caches b
			JOIN vms v ON v.backing_snapshot_id=b.snapshot_id WHERE v.purpose='warm'`).Scan(&newSnapID, &newWarmVMID); err != nil {
			t.Fatal(err)
		}
		if newSnapID == oldSnapID || newWarmVMID == oldWarmVMID {
			t.Fatalf("MaintainWarmPool did not replace legacy BootCache/WarmVM: old=(%s,%s) new=(%s,%s)",
				oldSnapID, oldWarmVMID, newSnapID, newWarmVMID)
		}

		// Claiming the rebuilt warm VM must invoke SyncClock before Activate/Thaw.
		warmClaim := claimNoneSandbox(t, cp, cp.Tenant, "rebuilt-warm-claim")
		if warmClaim.ProvisionSource != types.ProvisionWarm || warmClaim.VMID != newWarmVMID {
			t.Fatalf("expected warm claim of rebuilt VM %s, got %+v", newWarmVMID, warmClaim)
		}
		if !slices.Contains(cp.Guest.ClockSyncs, newWarmVMID) {
			t.Fatalf("Warm Claim did not call SyncClock on %s (clock_syncs=%v)", newWarmVMID, cp.Guest.ClockSyncs)
		}
		if cp.Guest.FreezeState(newWarmVMID).Frozen {
			t.Fatal("claimed warm VM remained frozen after releaseWorkload")
		}
	})

	t.Run("legacy_template_rejected_before_vmm_launch_and_warm_pool_skips", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)
		tpl, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "legacy-tpl", types.CreateTemplateRequest{
			Image: harness.DefaultImage,
			Shape: harness.DefaultShape,
		})
		if err != nil {
			t.Fatal(err)
		}
		snapID := snapshotOf(t, cp.DB, tpl.ID)
		stripSnapshotFreezerFeature(t, cp, snapID)

		launchesBefore := cp.Backend.Count("launch")
		if _, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "claim-legacy-tpl", types.ClaimSandboxRequest{
			TemplateID: tpl.ID,
			Policy:     policyForLifecycleMode(types.PolicyModeNone),
		}); !errors.Is(err, sandbox.ErrIncompatible) {
			t.Fatalf("Claim(legacy template) = %v, want sandbox.ErrIncompatible", err)
		}
		if _, err := cp.App.Sandbox.ForkTemplate(ctx, cp.Tenant, "fork-legacy-tpl", tpl.ID, types.ForkRequest{
			Count: 1,
		}); !errors.Is(err, sandbox.ErrIncompatible) {
			t.Fatalf("ForkTemplate(legacy template) = %v, want sandbox.ErrIncompatible", err)
		}
		cp.ReopenWithWarmTargets(t, []sandbox.WarmTarget{
			{
				TemplateID: tpl.ID,
				Shape:      tpl.Shape,
				Target:     1,
			},
		})
		if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
			t.Fatal(err)
		}
		if cp.Backend.Count("launch") != launchesBefore {
			t.Fatalf("legacy template triggered VMM launch: before=%d after=%d", launchesBefore, cp.Backend.Count("launch"))
		}

		// Offline doctor inspection must also reject snapshots missing workload_freezer.
		if err := cp.App.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if _, _, err := application.InspectStateReport(ctx, cp.StateDir, cp.StateDir); err == nil {
			t.Fatal("InspectStateReport accepted legacy snapshot missing workload_freezer")
		}
	})

	t.Run("restored_vm_reporting_unfrozen_rejected_for_warm_pool_and_activation", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)
		tpl, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "unfrozen-tpl", types.CreateTemplateRequest{
			Image: harness.DefaultImage,
			Shape: harness.DefaultShape,
		})
		if err != nil {
			t.Fatal(err)
		}
		cp.ReopenWithWarmTargets(t, []sandbox.WarmTarget{
			{
				TemplateID: tpl.ID,
				Shape:      tpl.Shape,
				Target:     1,
			},
		})

		// 1) Simulate restored VM returning frozen: false during SystemAgent ping -> warm refill must reject & destroy it.
		cp.Guest.RestoreUnfrozen = true
		if err := cp.App.Sandbox.MaintainWarmPool(ctx); !errors.Is(err, host.ErrIncompatible) {
			t.Fatalf("MaintainWarmPool with unfrozen restore = %v, want host.ErrIncompatible", err)
		}
		var warmCount int
		if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM vms WHERE purpose='warm'`).Scan(&warmCount); err != nil || warmCount != 0 {
			t.Fatalf("unfrozen warm VM leaked into pool: count=%d, err=%v", warmCount, err)
		}

		// Direct clone claim must also fail with ErrIncompatible.
		if _, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "claim-unfrozen-clone", types.ClaimSandboxRequest{
			TemplateID: tpl.ID,
			Policy:     policyForLifecycleMode(types.PolicyModeNone),
		}); !errors.Is(err, host.ErrIncompatible) {
			t.Fatalf("Claim(unfrozen clone) = %v, want host.ErrIncompatible", err)
		}

		// 2) Warm VM enters pool frozen, then anomalously thaws before Warm Claim -> prepareActivation rejects with ErrIncompatible.
		cp.Guest.RestoreUnfrozen = false
		if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
			t.Fatal(err)
		}
		var warmVMID string
		if err := cp.DB.QueryRowContext(ctx, `SELECT id FROM vms WHERE purpose='warm' AND state='running'`).Scan(&warmVMID); err != nil {
			t.Fatal(err)
		}
		if _, err := cp.Guest.Thaw(ctx, host.Resource{
			VMID: warmVMID,
		}, host.GuestThawRequest{
			Mode:      host.GuestThawReclaim,
			FreezeGen: 1,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "claim-thawed-warm", types.ClaimSandboxRequest{
			TemplateID: tpl.ID,
			Policy:     policyForLifecycleMode(types.PolicyModeNone),
		}); !errors.Is(err, sandbox.ErrIncompatible) {
			t.Fatalf("Warm Claim of anomalously unfrozen warm VM = %v, want sandbox.ErrIncompatible", err)
		}
	})
}

func TestFreezerFailedStateRecoveryAndExpiredLeaseGuards(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("failed_workload_recovers_via_rebind_and_configure_but_claims_reject", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)

		// 1) Rebind recovers Failed state after daemon restart / rebind_in_progress.
		sbRebind := claimNoneSandbox(t, cp, cp.Tenant, "failed-rebind")
		cp.Guest.ForceFailed(sbRebind.VMID, "failed-rebind-op", 1)
		cp.Reopen(t, nil)
		if err := cp.App.Dataplane.ReconcileBindings(); err != nil {
			t.Fatal(err)
		}
		if st := cp.Guest.FreezeState(sbRebind.VMID); st.State != "running" || st.Frozen {
			t.Fatalf("Rebind did not recover Failed guest state: %+v", st)
		}
		gotRebind, err := cp.App.Catalog.Get(ctx, cp.Tenant, sbRebind.ID)
		if err != nil || gotRebind.Fenced || gotRebind.State != types.StateRunning {
			t.Fatalf("Rebind left sandbox broken after Failed recovery: %+v, %v", gotRebind, err)
		}
		assertDataplaneAdmitted(t, cp, sbRebind.ID)

		// 2) Configure recovers Failed state even when sandbox is hard-fenced.
		sbCfg := claimNoneSandbox(t, cp, cp.Tenant, "failed-configure")
		cp.Guest.ForceFailed(sbCfg.VMID, "failed-cfg-op", 2)
		if err := store.WithWriteTx(ctx, cp.DB, func(tx *sql.Tx) error {
			var raw []byte
			if err := tx.QueryRowContext(ctx, `SELECT settings FROM sandboxes WHERE id=?`, sbCfg.ID).Scan(&raw); err != nil {
				return err
			}
			var settings sandbox.Settings
			if err := json.Unmarshal(raw, &settings); err != nil {
				return err
			}
			settings.FenceReason = sandbox.FenceReasonUncertainCapture
			encoded, err := json.Marshal(settings)
			if err != nil {
				return err
			}
			_, err = tx.ExecContext(ctx, `UPDATE sandboxes SET fenced=1, settings=? WHERE id=?`, encoded, sbCfg.ID)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		repaired, err := cp.App.Sandbox.Configure(ctx, cp.Tenant, "cfg-recover-failed", sbCfg.ID, types.ConfigureSandboxRequest{
			Policy: types.Policy{
				Mode: types.PolicyModeNone,
			},
		})
		if err != nil || repaired.Fenced {
			t.Fatalf("Configure repair from Failed state failed: %+v, %v", repaired, err)
		}
		if st := cp.Guest.FreezeState(sbCfg.VMID); st.State != "running" || st.Frozen {
			t.Fatalf("Configure did not recover Failed guest state: %+v", st)
		}
		assertDataplaneAdmitted(t, cp, sbCfg.ID)

		// 3) Cold and Clone Claims must still reject VMs reporting Failed state.
		tpl, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "failed-claim-tpl", types.CreateTemplateRequest{
			Image: harness.DefaultImage,
			Shape: harness.DefaultShape,
		})
		if err != nil {
			t.Fatal(err)
		}
		cp.Guest.Before = func(op string, resource host.Resource) error {
			if op == "activate" {
				cp.Guest.ForceFailed(resource.VMID, "claim-failed-op", 1)
			}
			return nil
		}
		if _, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "cold-claim-failed", types.ClaimSandboxRequest{
			Image:  harness.DefaultImage,
			Shape:  harness.ShapePtr(harness.DefaultShape),
			Policy: policyForLifecycleMode(types.PolicyModeNone),
		}); !errors.Is(err, sandbox.ErrConflict) {
			t.Fatalf("Cold Claim on Failed VM = %v, want sandbox.ErrConflict", err)
		}
		if _, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "clone-claim-failed", types.ClaimSandboxRequest{
			TemplateID: tpl.ID,
			Policy:     policyForLifecycleMode(types.PolicyModeNone),
		}); !errors.Is(err, sandbox.ErrIncompatible) {
			t.Fatalf("Clone Claim on Failed VM = %v, want sandbox.ErrIncompatible", err)
		}
		cp.Guest.Before = nil
	})

	t.Run("expired_pause_retries_with_persisted_op_id_without_thaw_and_checkpoint_fork_reject_expired", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)

		// 1) Expired running sandbox rejects Checkpoint and Fork with ErrConflict.
		sbExpired := claimSandboxWithPolicy(t, cp, policyClaimSpec{
			mode:     types.PolicyModeDirect,
			ttl:      1,
			onExpire: types.OnExpirePause,
		})
		time.Sleep(1100 * time.Millisecond)

		if _, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "cp-expired", sbExpired.ID, types.CreateCheckpointRequest{}); !errors.Is(err, sandbox.ErrConflict) {
			t.Fatalf("Checkpoint on expired running sandbox = %v, want sandbox.ErrConflict", err)
		}
		if _, err := cp.App.Sandbox.Fork(ctx, cp.Tenant, "fork-expired", sbExpired.ID, types.ForkRequest{
			Count: 1,
		}); !errors.Is(err, sandbox.ErrConflict) {
			t.Fatalf("Fork on expired running sandbox = %v, want sandbox.ErrConflict", err)
		}

		// 2) Inject an expired ExpireLeases pause failure at capture: recovery must
		// disable network + Unpause without calling Thaw, keeping PauseOpID frozen.
		cp.Backend.Before = func(op string, _ host.Resource) error {
			if op == "capture" {
				return errors.New("injected expired capture error")
			}
			return nil
		}
		if err := cp.App.Sandbox.ExpireLeases(ctx); err == nil {
			t.Fatal("expected ExpireLeases failure on injected capture fault")
		}
		cp.Backend.Before = nil

		if len(cp.Guest.Thaws) != 0 {
			t.Fatalf("expired pause recovery must never call Thaw, got %+v", cp.Guest.Thaws)
		}
		obs, err := cp.Backend.Inspect(ctx, cp.Backend.Resources[sbExpired.VMID])
		if err != nil || !obs.Alive || obs.Paused || obs.Network {
			t.Fatalf("expected VMM unpaused with network disabled before retry, got %+v (%v)", obs, err)
		}
		settings, _, err := sandbox.LoadSettings(ctx, cp.DB, sbExpired.ID)
		if err != nil || settings.PauseOpID == "" {
			t.Fatalf("expected persisted PauseOpID before retry, got %q (%v)", settings.PauseOpID, err)
		}
		st := cp.Guest.FreezeState(sbExpired.VMID)
		if !st.Frozen || st.OpID != settings.PauseOpID {
			t.Fatalf("expected guest frozen under persisted PauseOpID %q, got %+v", settings.PauseOpID, st)
		}
		got, err := cp.App.Catalog.Get(ctx, cp.Tenant, sbExpired.ID)
		if err != nil || got.Fenced || got.State != types.StateRunning {
			t.Fatalf("expired failure fenced or mutated sandbox: %+v (%v)", got, err)
		}

		// Retry must succeed via same-op_id idempotent freeze and clear PauseOpID.
		if err := cp.App.Sandbox.ExpireLeases(ctx); err != nil {
			t.Fatalf("ExpireLeases retry failed: %v", err)
		}
		if len(cp.Guest.Thaws) != 0 {
			t.Fatalf("expired pause retry must not call Thaw, got %+v", cp.Guest.Thaws)
		}
		if len(cp.Guest.Freezes) != 2 || cp.Guest.Freezes[0] != settings.PauseOpID || cp.Guest.Freezes[1] != settings.PauseOpID {
			t.Fatalf("expected two idempotent Freeze calls with %q, got %v", settings.PauseOpID, cp.Guest.Freezes)
		}
		paused, err := cp.App.Catalog.Get(ctx, cp.Tenant, sbExpired.ID)
		if err != nil || paused.State != types.StatePaused {
			t.Fatalf("expected sandbox paused after retry, got %+v (%v)", paused, err)
		}
		afterSettings, _, err := sandbox.LoadSettings(ctx, cp.DB, sbExpired.ID)
		if err != nil || afterSettings.PauseOpID != "" {
			t.Fatalf("expected PauseOpID cleared on pause commit, got %q (%v)", afterSettings.PauseOpID, err)
		}
	})

	t.Run("expired_pause_paused_vm_disables_network_before_unpause_fail_closed", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)
		sb := claimSandboxWithPolicy(t, cp, policyClaimSpec{
			mode:     types.PolicyModeDirect,
			ttl:      1,
			onExpire: types.OnExpirePause,
		})
		time.Sleep(1100 * time.Millisecond)

		cp.Backend.Before = func(op string, _ host.Resource) error {
			if op == "capture" || op == "resume" {
				return errors.New("injected expired " + op + " failure")
			}
			return nil
		}
		if err := cp.App.Sandbox.ExpireLeases(ctx); err == nil {
			t.Fatal("expected ExpireLeases failure leaving VMM paused")
		}
		obs, err := cp.Backend.Inspect(ctx, cp.Backend.Resources[sb.VMID])
		if err != nil || !obs.Alive || !obs.Paused {
			t.Fatalf("expected VMM paused before retry, got %+v (%v)", obs, err)
		}

		// Network disable failure must block Unpause fail-closed.
		resumeCalled := false
		cp.Backend.Before = func(op string, _ host.Resource) error {
			if op == "network" {
				return errors.New("injected network disable failure")
			}
			if op == "resume" {
				resumeCalled = true
			}
			return nil
		}
		if err := cp.App.Sandbox.ExpireLeases(ctx); err == nil {
			t.Fatal("expected ExpireLeases failure when SetNetworkEnabled fails")
		}
		if resumeCalled {
			t.Fatal("Unpause must not run when SetNetworkEnabled fails")
		}

		// Successful retry must run network(false) strictly before resume(Unpause).
		var mu sync.Mutex
		var ops []string
		cp.Backend.Before = func(op string, resource host.Resource) error {
			if resource.VMID == sb.VMID {
				mu.Lock()
				ops = append(ops, op)
				mu.Unlock()
			}
			return nil
		}
		if err := cp.App.Sandbox.ExpireLeases(ctx); err != nil {
			t.Fatalf("ExpireLeases retry failed: %v", err)
		}
		cp.Backend.Before = nil

		netIdx := slices.Index(ops, "network")
		resumeIdx := slices.Index(ops, "resume")
		if netIdx < 0 || resumeIdx < 0 || netIdx >= resumeIdx {
			t.Fatalf("expected network before resume on paused VM retry, got ops=%v", ops)
		}
		paused, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
		if err != nil || paused.State != types.StatePaused {
			t.Fatalf("expected sandbox paused after retry, got %+v (%v)", paused, err)
		}
	})

	t.Run("expired_pause_rejects_foreign_frozen_conflict", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)
		sb := claimSandboxWithPolicy(t, cp, policyClaimSpec{
			mode:     types.PolicyModeNone,
			ttl:      1,
			onExpire: types.OnExpirePause,
		})
		time.Sleep(1100 * time.Millisecond)

		cp.Guest.ForceFrozen(sb.VMID, "foreign-op", 7)
		err := cp.App.Sandbox.ExpireLeases(ctx)
		if !errors.Is(err, host.ErrConflict) {
			t.Fatalf("ExpireLeases on foreign frozen op = %v, want host.ErrConflict", err)
		}
		got, getErr := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
		if getErr != nil || got.State != types.StateRunning {
			t.Fatalf("sandbox state mutated on foreign conflict: %+v (%v)", got, getErr)
		}
		st := cp.Guest.FreezeState(sb.VMID)
		if !st.Frozen || st.OpID != "foreign-op" {
			t.Fatalf("foreign freeze unexpectedly modified: %+v", st)
		}
		if len(cp.Guest.Thaws) != 0 {
			t.Fatalf("foreign frozen conflict must not invoke Thaw, got %+v", cp.Guest.Thaws)
		}
	})

	t.Run("expired_pause_rejects_failed_conflict", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)
		sb := claimSandboxWithPolicy(t, cp, policyClaimSpec{
			mode:     types.PolicyModeNone,
			ttl:      1,
			onExpire: types.OnExpirePause,
		})
		time.Sleep(1100 * time.Millisecond)

		cp.Guest.ForceFailed(sb.VMID, "failed-op", 8)
		err := cp.App.Sandbox.ExpireLeases(ctx)
		if !errors.Is(err, host.ErrConflict) {
			t.Fatalf("ExpireLeases on failed guest state = %v, want host.ErrConflict", err)
		}
		got, getErr := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
		if getErr != nil || got.State != types.StateRunning {
			t.Fatalf("sandbox state mutated on failed conflict: %+v (%v)", got, getErr)
		}
	})

	t.Run("expired_pause_rotates_retired_pause_op_id", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)
		sb := claimSandboxWithPolicy(t, cp, policyClaimSpec{
			mode:     types.PolicyModeNone,
			ttl:      1,
			onExpire: types.OnExpirePause,
		})
		time.Sleep(1100 * time.Millisecond)

		cp.Guest.Before = func(op string, _ host.Resource) error {
			if op == "freeze" {
				return errs.NewUncertain("test.freeze.timeout")
			}
			return nil
		}
		if err := cp.App.Sandbox.ExpireLeases(ctx); err == nil {
			t.Fatal("expected ExpireLeases failure on injected freeze timeout")
		}
		cp.Guest.Before = nil

		settings, _, err := sandbox.LoadSettings(ctx, cp.DB, sb.ID)
		if err != nil || settings.PauseOpID == "" {
			t.Fatalf("expected persisted PauseOpID after failed freeze, got %q (%v)", settings.PauseOpID, err)
		}
		oldPauseOpID := settings.PauseOpID

		if _, err := cp.Guest.Thaw(ctx, cp.Backend.Resources[sb.VMID], host.GuestThawRequest{
			Mode: host.GuestThawAbort,
			OpID: oldPauseOpID,
		}); err != nil {
			t.Fatalf("retire PauseOpID %q via AbortThaw: %v", oldPauseOpID, err)
		}

		if err := cp.App.Sandbox.ExpireLeases(ctx); err != nil {
			t.Fatalf("ExpireLeases retry after retired PauseOpID failed: %v", err)
		}
		paused, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
		if err != nil || paused.State != types.StatePaused {
			t.Fatalf("expected sandbox paused after rotation, got %+v (%v)", paused, err)
		}
		if len(cp.Guest.Freezes) < 2 {
			t.Fatalf("expected Freeze attempts including rotation, got %v", cp.Guest.Freezes)
		}
		rotatedOpID := cp.Guest.Freezes[len(cp.Guest.Freezes)-1]
		if rotatedOpID == "" || rotatedOpID == oldPauseOpID {
			t.Fatalf("expected rotated Freeze op_id != %q, got %v", oldPauseOpID, cp.Guest.Freezes)
		}
		afterSettings, _, err := sandbox.LoadSettings(ctx, cp.DB, sb.ID)
		if err != nil || afterSettings.PauseOpID != "" {
			t.Fatalf("expected PauseOpID cleared after paused commit, got %q (%v)", afterSettings.PauseOpID, err)
		}
	})

	t.Run("expired_pause_startup_reconcile_leaves_unfenced_and_resumes_pause", func(t *testing.T) {
		t.Parallel()
		cp := harness.OpenControlPlane(t, nil)
		sb := claimSandboxWithPolicy(t, cp, policyClaimSpec{
			mode:     types.PolicyModeDirect,
			ttl:      1,
			onExpire: types.OnExpirePause,
		})
		time.Sleep(1100 * time.Millisecond)

		cp.Backend.Before = func(op string, _ host.Resource) error {
			if op == "capture" || op == "resume" {
				return errors.New("injected expired " + op + " fault")
			}
			return nil
		}
		if err := cp.App.Sandbox.ExpireLeases(ctx); err == nil {
			t.Fatal("expected ExpireLeases failure leaving paused VMM")
		}
		cp.Backend.Before = nil

		beforeSettings, _, err := sandbox.LoadSettings(ctx, cp.DB, sb.ID)
		if err != nil || beforeSettings.PauseOpID == "" {
			t.Fatalf("expected PauseOpID persisted before crash reconcile, got %q (%v)", beforeSettings.PauseOpID, err)
		}

		if err := cp.App.Sandbox.ReconcileStartup(ctx); err != nil {
			t.Fatalf("ReconcileStartup: %v", err)
		}

		obs, err := cp.Backend.Inspect(ctx, cp.Backend.Resources[sb.VMID])
		if err != nil || !obs.Alive || obs.Paused || obs.Network {
			t.Fatalf("expected ReconcileStartup to unpause with network disabled, got %+v (%v)", obs, err)
		}
		got, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
		if err != nil || got.Fenced || got.State != types.StateRunning {
			t.Fatalf("expected expired pause kept unfenced running after ReconcileStartup, got %+v (%v)", got, err)
		}

		if err := cp.App.Sandbox.ExpireLeases(ctx); err != nil {
			t.Fatalf("ExpireLeases after ReconcileStartup failed: %v", err)
		}
		paused, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
		if err != nil || paused.State != types.StatePaused {
			t.Fatalf("expected sandbox paused after ExpireLeases, got %+v (%v)", paused, err)
		}
		if len(cp.Guest.Freezes) != 2 || cp.Guest.Freezes[0] != beforeSettings.PauseOpID || cp.Guest.Freezes[1] != beforeSettings.PauseOpID {
			t.Fatalf("expected ExpireLeases to reuse PauseOpID %q, got freezes=%v", beforeSettings.PauseOpID, cp.Guest.Freezes)
		}
		afterSettings, _, err := sandbox.LoadSettings(ctx, cp.DB, sb.ID)
		if err != nil || afterSettings.PauseOpID != "" {
			t.Fatalf("expected PauseOpID cleared on commit, got %q (%v)", afterSettings.PauseOpID, err)
		}
	})
}
