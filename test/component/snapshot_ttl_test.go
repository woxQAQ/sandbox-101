package component_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func setSnapshotExpiresAt(t *testing.T, cp *harness.ControlPlane, snapID string, at time.Time) {
	t.Helper()
	value := ""
	if !at.IsZero() {
		value = at.UTC().Format(time.RFC3339Nano)
	}
	if _, err := cp.DB.ExecContext(context.Background(), "UPDATE snapshots SET expires_at=? WHERE id=?", value, snapID); err != nil {
		t.Fatalf("update snapshot expires_at: %v", err)
	}
}

func TestSnapshotTTLValidationAndIdempotency(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	sb := claimNoneSandbox(t, cp, cp.Tenant, "")

	_, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", sb.ID, types.CreateCheckpointRequest{
		TTLSeconds: -1,
	})
	if _, ok := errs.InputMessage(err); !ok {
		t.Fatalf("negative checkpoint ttl = %v, want invalid input error", err)
	}
	_, err = cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", sb.ID, types.CreateCheckpointRequest{
		TTLSeconds: 11 * 365 * 24 * 3600,
	})
	if _, ok := errs.InputMessage(err); !ok {
		t.Fatalf("oversized checkpoint ttl = %v, want invalid input error", err)
	}
	_, err = cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "", types.CreateTemplateRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: -5,
	})
	if _, ok := errs.InputMessage(err); !ok {
		t.Fatalf("negative template ttl = %v, want invalid input error", err)
	}

	permanent, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", sb.ID, types.CreateCheckpointRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if permanent.ExpiresAt != nil {
		t.Fatalf("permanent checkpoint unexpectedly set expires_at=%v", permanent.ExpiresAt)
	}

	timed, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "cp-ttl-key", sb.ID, types.CreateCheckpointRequest{
		TTLSeconds: 120,
	})
	if err != nil {
		t.Fatal(err)
	}
	if timed.ExpiresAt == nil || timed.ExpiresAt.Sub(timed.CreatedAt) != 120*time.Second {
		t.Fatalf("timed checkpoint expires_at = %v (created=%v), want +120s", timed.ExpiresAt, timed.CreatedAt)
	}

	// Replaying the same idempotency key with identical TTL returns the cached checkpoint.
	replayed, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "cp-ttl-key", sb.ID, types.CreateCheckpointRequest{
		TTLSeconds: 120,
	})
	if err != nil || replayed.ID != timed.ID {
		t.Fatalf("idempotent replay = %+v, %v (want %s)", replayed, err, timed.ID)
	}
	// Replaying the same idempotency key with a different TTL must fail with conflict.
	if _, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "cp-ttl-key", sb.ID, types.CreateCheckpointRequest{
		TTLSeconds: 240,
	}); !errors.Is(err, sandbox.ErrConflict) {
		t.Fatalf("mismatched ttl replay = %v, want ErrConflict", err)
	}

	built, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "build-ttl-key", types.CreateTemplateRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 300,
	})
	if err != nil {
		t.Fatal(err)
	}
	if built.ExpiresAt == nil || built.ExpiresAt.Sub(built.CreatedAt) != 300*time.Second {
		t.Fatalf("timed template expires_at = %v (created=%v), want +300s", built.ExpiresAt, built.CreatedAt)
	}
}

func TestExpiredCheckpointHiddenFromReadsAndReclaimedByGC(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	sb := claimNoneSandbox(t, cp, cp.Tenant, "")
	permanent, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", sb.ID, types.CreateCheckpointRequest{})
	if err != nil {
		t.Fatal(err)
	}
	expiring, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", sb.ID, types.CreateCheckpointRequest{
		TTLSeconds: 60,
	})
	if err != nil {
		t.Fatal(err)
	}

	beforeUsage, err := tenant.CurrentUsage(ctx, cp.DB, "tenant")
	if err != nil {
		t.Fatal(err)
	}

	// Expire only the TTL checkpoint.
	setSnapshotExpiresAt(t, cp, expiring.ID, time.Now().UTC().Add(-2*time.Second))

	// Read and mutation paths immediately treat the expired checkpoint as absent.
	list, err := cp.App.Catalog.Checkpoints(ctx, cp.Tenant)
	if err != nil || len(list) != 1 || list[0].ID != permanent.ID {
		t.Fatalf("checkpoints after expiry = %+v, %v (want only %s)", list, err, permanent.ID)
	}
	if _, err := cp.App.Catalog.GetCheckpoint(ctx, cp.Tenant, expiring.ID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("GetCheckpoint(expired) = %v, want ErrNotFound", err)
	}
	if _, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		CheckpointID: expiring.ID,
		TTLSeconds:   60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	}); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("Claim(expired) = %v, want ErrNotFound", err)
	}
	if _, err := cp.App.Sandbox.ForkCheckpoint(ctx, cp.Tenant, "", expiring.ID, types.ForkRequest{
		Count: 1,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	}); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("Fork(expired) = %v, want ErrNotFound", err)
	}
	if err := cp.App.Sandbox.DeleteCheckpoint(ctx, cp.Tenant, "", expiring.ID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("DeleteCheckpoint(expired) = %v, want ErrNotFound", err)
	}

	expiringDir := filepath.Join(cp.StateDir, "snapshots", expiring.ID)
	permanentDir := filepath.Join(cp.StateDir, "snapshots", permanent.ID)

	// Dry-run GC reports the expired snapshot without mutating disk or DB.
	dry, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		DryRun: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(dry.Candidates) != 1 || dry.Candidates[0].Kind != "snapshot" || dry.Candidates[0].ID != expiring.ID || len(dry.Collected) != 0 {
		t.Fatalf("dry-run GC = %+v, want 1 candidate %s", dry, expiring.ID)
	}
	if _, err := os.Stat(expiringDir); err != nil {
		t.Fatalf("dry-run deleted expired snapshot directory: %v", err)
	}

	// Mutating GC reclaims the expired snapshot, releases storage quota, and preserves permanent checkpoint.
	run, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		DryRun: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(run.Collected) != 1 || run.Collected[0].Kind != "snapshot" || run.Collected[0].ID != expiring.ID {
		t.Fatalf("mutating GC = %+v, want 1 collected %s", run, expiring.ID)
	}
	if _, err := os.Stat(expiringDir); !os.IsNotExist(err) {
		t.Fatalf("expired snapshot directory still exists after GC: %v", err)
	}
	if _, err := os.Stat(permanentDir); err != nil {
		t.Fatalf("permanent snapshot directory touched by GC: %v", err)
	}
	afterUsage, err := tenant.CurrentUsage(ctx, cp.DB, "tenant")
	if err != nil {
		t.Fatal(err)
	}
	wantSaved := harness.DefaultShape.DiskMiB + harness.DefaultShape.MemoryMiB
	if afterUsage.StorageMiB != beforeUsage.StorageMiB-wantSaved {
		t.Fatalf("tenant storage usage = %d MiB, want %d MiB", afterUsage.StorageMiB, beforeUsage.StorageMiB-wantSaved)
	}
}

func TestExpiredPausedCheckpointUnpublishedWithoutBreakingResume(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	sb := claimNoneSandbox(t, cp, cp.Tenant, "")
	if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb.ID, time.Time{}); err != nil {
		t.Fatal(err)
	}
	sleepSnapshotID := sleepSnapshotOf(t, cp, sb.ID)

	cp1, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", sb.ID, types.CreateCheckpointRequest{
		TTLSeconds: 120,
	})
	if err != nil || cp1.ExpiresAt == nil {
		t.Fatalf("paused checkpoint = %+v, %v", cp1, err)
	}

	// Republishing with a shorter TTL does not shorten the active checkpoint's lifetime.
	cp2, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", sb.ID, types.CreateCheckpointRequest{
		TTLSeconds: 10,
	})
	if err != nil || cp2.ExpiresAt == nil || cp2.ExpiresAt.Before(*cp1.ExpiresAt) {
		t.Fatalf("republished paused checkpoint shortened expiry: cp1=%v cp2=%v err=%v", cp1.ExpiresAt, cp2.ExpiresAt, err)
	}

	// Expire the published sleep snapshot while the paused sandbox still depends on it.
	setSnapshotExpiresAt(t, cp, sleepSnapshotID, time.Now().UTC().Add(-2*time.Second))
	snapDir := filepath.Join(cp.StateDir, "snapshots", sleepSnapshotID)

	dry, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		DryRun: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(dry.Candidates) != 0 {
		t.Fatalf("referenced expired snapshot appeared as dry-run candidate: %+v", dry.Candidates)
	}

	// Mutating GC must unpublish (published=0) without deleting files needed by Resume.
	run, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		DryRun: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(run.Collected) != 0 {
		t.Fatalf("GC unexpectedly collected referenced snapshot: %+v", run)
	}
	if len(run.Deferred) != 1 || run.Deferred[0].Kind != "snapshot" || run.Deferred[0].ID != sleepSnapshotID {
		t.Fatalf("GC deferred = %+v, want 1 deferred unpublished snapshot %s", run.Deferred, sleepSnapshotID)
	}
	if _, err := os.Stat(snapDir); err != nil {
		t.Fatalf("GC deleted files of paused sandbox's expired checkpoint: %v", err)
	}
	var published int
	var expiresAt string
	if err := cp.DB.QueryRowContext(ctx, "SELECT published, expires_at FROM snapshots WHERE id=?", sleepSnapshotID).Scan(&published, &expiresAt); err != nil {
		t.Fatal(err)
	}
	if published != 0 || expiresAt != "" {
		t.Fatalf("referenced expired snapshot DB state = (published=%d, expires_at=%q), want (0, \"\")", published, expiresAt)
	}

	// Resume still succeeds and immediately cleans up the unpublished sleep snapshot.
	resumed, err := cp.App.Sandbox.Resume(ctx, cp.Tenant, "", sb.ID)
	if err != nil || resumed.State != types.StateRunning {
		t.Fatalf("resume after expired checkpoint = %+v, %v", resumed, err)
	}
	if _, err := os.Stat(snapDir); !os.IsNotExist(err) {
		t.Fatalf("unpublished sleep snapshot was not cleaned up after resume: %v", err)
	}
}

func TestExpiredCheckpointRetiresWarmPoolVMs(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	built, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "build-warm-ttl", types.CreateTemplateRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 60,
	})
	if err != nil {
		t.Fatal(err)
	}
	cp.ReopenWithWarmTargets(t, []sandbox.WarmTarget{
		{
			Shape:      harness.DefaultShape,
			TemplateID: built.ID,
			Target:     1,
		},
	})
	launchesBeforeWarm := cp.Backend.Count("launch")
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	if got := cp.Backend.Count("launch") - launchesBeforeWarm; got != 1 {
		t.Fatalf("warm pool launched %d VMs, want 1", got)
	}

	setSnapshotExpiresAt(t, cp, built.ID, time.Now().UTC().Add(-2*time.Second))

	stopsBefore := cp.Backend.Count("stop")
	launchesBefore := cp.Backend.Count("launch")
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	if cp.Backend.Count("stop") != stopsBefore+1 {
		t.Fatalf("MaintainWarmPool did not retire warm VM for expired snapshot (stops=%d->%d)", stopsBefore, cp.Backend.Count("stop"))
	}
	if cp.Backend.Count("launch") != launchesBefore {
		t.Fatalf("MaintainWarmPool refilled warm VM for expired snapshot")
	}

	run, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		DryRun: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(run.Collected) != 1 || run.Collected[0].ID != built.ID {
		t.Fatalf("GC after warm pool retirement = %+v, want collected %s", run, built.ID)
	}
}

func TestExpiredCheckpointProtectedBySnapshotPinDuringConcurrentGC(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	source := claimNoneSandbox(t, cp, cp.Tenant, "")
	shot, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", source.ID, types.CreateCheckpointRequest{
		TTLSeconds: 60,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Expire the checkpoint and run GC right while Fork holds SnapshotPins on it.
	var gcRan atomic.Bool
	cp.Backend.Before = func(op string, _ hosttypes.Resource) error {
		if op == "prepare" && !gcRan.Swap(true) {
			setSnapshotExpiresAt(t, cp, shot.ID, time.Now().UTC().Add(-2*time.Second))
			report, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
				Batch: 64,
			})
			if err != nil {
				return err
			}
			if len(report.Collected) != 0 {
				t.Errorf("GC collected pinned expired snapshot: %+v", report)
			}
		}
		return nil
	}

	forked, err := cp.App.Sandbox.ForkCheckpoint(ctx, cp.Tenant, "", shot.ID, types.ForkRequest{
		Count: 1,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil || len(forked.Sandboxes) != 1 {
		t.Fatalf("fork failed under concurrent expiry GC: %+v, %v", forked, err)
	}
	if !gcRan.Load() {
		t.Fatal("expected concurrent GC hook to execute during fork")
	}

	// Once Fork releases the pin, the next GC sweep reclaims the unpublished snapshot.
	report, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		Batch: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Collected) != 1 || report.Collected[0].ID != shot.ID {
		t.Fatalf("post-pin GC = %+v, want collected %s", report, shot.ID)
	}
}

func TestHTTPCheckpointTTLWireFormat(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	router := cp.HTTPHandler()

	delivery := mustClaimHTTP(t, router, harness.TenantToken, `{"image":"`+harness.DefaultImage+`","shape":{"vcpus":1,"memory_mib":128,"disk_mib":64},"policy":{"mode":"none"}}`)

	// Empty body creates a permanent checkpoint whose JSON omits expires_at.
	wPerm := callAPI(router, apiRequest{
		token:  harness.TenantToken,
		method: http.MethodPost,
		path:   "/v1/sandboxes/" + delivery.Sandbox.ID + "/checkpoint",
	})
	if wPerm.Code != http.StatusCreated {
		t.Fatalf("empty-body checkpoint returned %d: %s", wPerm.Code, wPerm.Body.String())
	}
	if strings.Contains(wPerm.Body.String(), `"expires_at"`) {
		t.Fatalf("permanent checkpoint JSON unexpectedly included expires_at: %s", wPerm.Body.String())
	}

	// Explicit ttl_seconds sets expires_at in JSON.
	wTimed := callAPI(router, apiRequest{
		token:  harness.TenantToken,
		method: http.MethodPost,
		path:   "/v1/sandboxes/" + delivery.Sandbox.ID + "/checkpoint",
		body:   `{"ttl_seconds":90}`,
	})
	if wTimed.Code != http.StatusCreated {
		t.Fatalf("timed checkpoint returned %d: %s", wTimed.Code, wTimed.Body.String())
	}
	var timed types.Checkpoint
	if err := json.Unmarshal(wTimed.Body.Bytes(), &timed); err != nil || timed.ExpiresAt == nil || timed.ExpiresAt.Sub(timed.CreatedAt) != 90*time.Second {
		t.Fatalf("unexpected timed checkpoint response %s (%v)", wTimed.Body.String(), err)
	}

	// Negative ttl_seconds returns HTTP 400 invalid.
	wBad := callAPI(router, apiRequest{
		token:  harness.TenantToken,
		method: http.MethodPost,
		path:   "/v1/sandboxes/" + delivery.Sandbox.ID + "/checkpoint",
		body:   `{"ttl_seconds":-10}`,
	})
	if wBad.Code != http.StatusBadRequest {
		t.Fatalf("negative ttl checkpoint returned %d (%s), want 400", wBad.Code, wBad.Body.String())
	}
}

func TestGCCollectBatchBoundsReferencedExpiredUnpublish(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	sb1 := claimNoneSandbox(t, cp, cp.Tenant, "")
	if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb1.ID, time.Time{}); err != nil {
		t.Fatal(err)
	}
	p1SnapshotID := sleepSnapshotOf(t, cp, sb1.ID)
	if _, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", sb1.ID, types.CreateCheckpointRequest{
		TTLSeconds: 60,
	}); err != nil {
		t.Fatal(err)
	}

	sb2 := claimNoneSandbox(t, cp, cp.Tenant, "")
	if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb2.ID, time.Time{}); err != nil {
		t.Fatal(err)
	}
	p2SnapshotID := sleepSnapshotOf(t, cp, sb2.ID)
	if _, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", sb2.ID, types.CreateCheckpointRequest{
		TTLSeconds: 60,
	}); err != nil {
		t.Fatal(err)
	}

	past := time.Now().UTC().Add(-2 * time.Second)
	setSnapshotExpiresAt(t, cp, p1SnapshotID, past)
	setSnapshotExpiresAt(t, cp, p2SnapshotID, past)

	// Batch=1 must unpublish at most one referenced expired snapshot per sweep.
	run1, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		Batch: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(run1.Collected) != 0 || len(run1.Deferred) != 1 {
		t.Fatalf("first GC sweep = %+v, want 0 collected and 1 deferred", run1)
	}
	var pub1, pub2 int
	if err := cp.DB.QueryRowContext(ctx, "SELECT published FROM snapshots WHERE id=?", p1SnapshotID).Scan(&pub1); err != nil {
		t.Fatal(err)
	}
	if err := cp.DB.QueryRowContext(ctx, "SELECT published FROM snapshots WHERE id=?", p2SnapshotID).Scan(&pub2); err != nil {
		t.Fatal(err)
	}
	if pub1+pub2 != 1 {
		t.Fatalf("published states after batch=1 sweep = (%d, %d), want exactly one unpublished", pub1, pub2)
	}

	// Second sweep unpublishes the remaining referenced expired snapshot.
	run2, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		Batch: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(run2.Collected) != 0 || len(run2.Deferred) != 1 {
		t.Fatalf("second GC sweep = %+v, want 0 collected and 1 deferred", run2)
	}
	if err := cp.DB.QueryRowContext(ctx, "SELECT published FROM snapshots WHERE id=?", p1SnapshotID).Scan(&pub1); err != nil {
		t.Fatal(err)
	}
	if err := cp.DB.QueryRowContext(ctx, "SELECT published FROM snapshots WHERE id=?", p2SnapshotID).Scan(&pub2); err != nil {
		t.Fatal(err)
	}
	if pub1 != 0 || pub2 != 0 {
		t.Fatalf("published states after second sweep = (%d, %d), want (0, 0)", pub1, pub2)
	}
}

func TestClaimAndForkProtectedDuringConcurrentExpiryGC(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	source := claimNoneSandbox(t, cp, cp.Tenant, "")

	// 1) Claim from expiring checkpoint survives concurrent expiry GC via pin-before-load.
	claimShot, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", source.ID, types.CreateCheckpointRequest{
		TTLSeconds: 60,
	})
	if err != nil {
		t.Fatal(err)
	}
	var claimGCRan atomic.Bool
	cp.Backend.Before = func(op string, _ hosttypes.Resource) error {
		if op == "prepare" && !claimGCRan.Swap(true) {
			setSnapshotExpiresAt(t, cp, claimShot.ID, time.Now().UTC().Add(-2*time.Second))
			report, gcErr := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
				Batch: 64,
			})
			if gcErr != nil {
				return gcErr
			}
			if len(report.Collected) != 0 {
				t.Errorf("GC collected pinned claim snapshot: %+v", report)
			}
		}
		return nil
	}
	claimed, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		CheckpointID: claimShot.ID,
		TTLSeconds:   60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil || claimed.Sandbox.State != types.StateRunning {
		t.Fatalf("claim failed under concurrent expiry GC: %+v, %v", claimed, err)
	}
	if !claimGCRan.Load() {
		t.Fatal("expected concurrent GC hook during claim")
	}
	cp.Backend.Before = nil

	// Once Claim finishes and releases its pin, GC reclaims the expired snapshot.
	afterClaimGC, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		Batch: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(afterClaimGC.Collected) != 1 || afterClaimGC.Collected[0].ID != claimShot.ID {
		t.Fatalf("post-claim GC = %+v, want collected %s", afterClaimGC, claimShot.ID)
	}

	// 2) Fork from an expiring checkpoint survives concurrent expiry GC via pin-before-load.
	rollbackShot, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", source.ID, types.CreateCheckpointRequest{
		TTLSeconds: 60,
	})
	if err != nil {
		t.Fatal(err)
	}
	var rollbackGCRan atomic.Bool
	cp.Backend.Before = func(op string, _ hosttypes.Resource) error {
		if op == "prepare" && !rollbackGCRan.Swap(true) {
			setSnapshotExpiresAt(t, cp, rollbackShot.ID, time.Now().UTC().Add(-2*time.Second))
			report, gcErr := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
				Batch: 64,
			})
			if gcErr != nil {
				return gcErr
			}
			if len(report.Collected) != 0 {
				t.Errorf("GC collected pinned fork snapshot: %+v", report)
			}
		}
		return nil
	}
	forked, err := cp.App.Sandbox.ForkCheckpoint(ctx, cp.Tenant, "", rollbackShot.ID, types.ForkRequest{
		Count: 1,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil || len(forked.Sandboxes) != 1 {
		t.Fatalf("fork failed under concurrent expiry GC: %+v, %v", forked, err)
	}
	if !rollbackGCRan.Load() {
		t.Fatal("expected concurrent GC hook during fork")
	}
	cp.Backend.Before = nil

	afterRollbackGC, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		Batch: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	foundRollbackShot := false
	for _, item := range afterRollbackGC.Collected {
		if item.Kind == "snapshot" && item.ID == rollbackShot.ID {
			foundRollbackShot = true
		}
	}
	if !foundRollbackShot {
		t.Fatalf("post-fork GC = %+v, want collected %s", afterRollbackGC, rollbackShot.ID)
	}
}
