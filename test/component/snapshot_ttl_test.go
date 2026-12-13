package component_test

import (
	"encoding/json"
	"errors"
	"fmt"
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
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func expireResource(t *testing.T, cp *harness.ControlPlane, id string, at time.Time) {
	t.Helper()
	query := `UPDATE checkpoints SET expires_at=? WHERE id=?`
	if strings.HasPrefix(id, "tpl-") {
		query = `UPDATE templates SET expires_at=? WHERE id=?`
	}
	result, err := cp.DB.ExecContext(t.Context(), query, at.UTC().Format(time.RFC3339Nano), id)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("expire %s affected %d rows: %v", id, n, err)
	}
}

func TestSnapshotTTLValidationAndIdempotency(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()
	sb := claimNoneSandbox(t, cp, cp.Tenant, "")
	for _, ttl := range []int64{-1, 11 * 365 * 24 * 3600} {
		_, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "", sb.ID, types.CreateCheckpointRequest{
			TTLSeconds: ttl,
		})
		if _, ok := errs.InputMessage(err); !ok {
			t.Fatalf("checkpoint ttl %d = %v, want invalid input", ttl, err)
		}
	}
	build := types.CreateTemplateRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: -5,
	}
	if _, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "", build); err == nil {
		t.Fatal("accepted negative template TTL")
	} else if _, ok := errs.InputMessage(err); !ok {
		t.Fatalf("negative template TTL = %v, want invalid input", err)
	}
	if permanent := checkpointSandbox(t, cp, sb.ID); permanent.ExpiresAt != nil {
		t.Fatalf("permanent checkpoint expires at %v", permanent.ExpiresAt)
	}
	req := types.CreateCheckpointRequest{
		TTLSeconds: 120,
	}
	timed, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "cp-ttl-key", sb.ID, req)
	if err != nil || timed.ExpiresAt == nil || timed.ExpiresAt.Sub(timed.CreatedAt) != 120*time.Second {
		t.Fatalf("timed checkpoint = %+v, %v", timed, err)
	}
	replayed, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "cp-ttl-key", sb.ID, req)
	if err != nil || replayed.ID != timed.ID {
		t.Fatalf("idempotent replay = %+v, %v (want %s)", replayed, err, timed.ID)
	}
	req.TTLSeconds = 240
	if _, err := cp.App.Sandbox.Checkpoint(ctx, cp.Tenant, "cp-ttl-key", sb.ID, req); !errors.Is(err, sandbox.ErrConflict) {
		t.Fatalf("mismatched ttl replay = %v, want ErrConflict", err)
	}
	build.TTLSeconds = 300
	built, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "build-ttl-key", build)
	if err != nil || built.ExpiresAt == nil || built.ExpiresAt.Sub(built.CreatedAt) != 300*time.Second {
		t.Fatalf("timed template = %+v, %v", built, err)
	}
}

func assertGCItems(t *testing.T, got []types.GCItem, want ...types.GCItem) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("GC items = %+v, want %+v", got, want)
	}
	for i, item := range want {
		if got[i].Kind != item.Kind || got[i].ID != item.ID {
			t.Fatalf("GC items = %+v, want %+v", got, want)
		}
	}
}

func collectBatch(t *testing.T, cp *harness.ControlPlane, batch int, dry bool, want ...types.GCItem) {
	t.Helper()
	report, err := cp.App.GC.Collect(t.Context(), cp.Root, types.GCOptions{
		Batch:  batch,
		DryRun: dry,
	})
	if err != nil || report.DryRun != dry || len(report.Deferred) != 0 {
		t.Fatalf("GC batch=%d dry=%t: %+v, %v", batch, dry, report, err)
	}
	assertGCItems(t, report.Candidates, want...)
	if dry {
		assertGCItems(t, report.Collected)
	} else {
		assertGCItems(t, report.Collected, want...)
	}
}

func TestExpiredCheckpointHiddenFromReadsAndReclaimedByGC(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()
	sb := claimNoneSandbox(t, cp, cp.Tenant, "")
	permanent := checkpointSandbox(t, cp, sb.ID)
	expiring := checkpointSandbox(t, cp, sb.ID)
	snapID := snapshotOf(t, cp.DB, expiring.ID)
	expireResource(t, cp, expiring.ID, time.Now().Add(-time.Minute))
	list, err := cp.App.Catalog.Checkpoints(ctx, cp.Tenant)
	if err != nil || len(list) != 1 || list[0].ID != permanent.ID {
		t.Fatalf("checkpoints after expiry = %+v, %v (want only %s)", list, err, permanent.ID)
	}
	if _, err := cp.App.Catalog.GetCheckpoint(ctx, cp.Tenant, expiring.ID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("GetCheckpoint(expired) = %v, want ErrNotFound", err)
	}
	if _, err := cp.App.Sandbox.ClaimCheckpoint(ctx, cp.Tenant, "", expiring.ID, types.ClaimCheckpointRequest{}); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("Claim(expired) = %v, want ErrNotFound", err)
	}
	if _, err := cp.App.Sandbox.ForkCheckpoint(ctx, cp.Tenant, "", expiring.ID, types.ForkRequest{
		Count: 1,
	}); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("Fork(expired) = %v, want ErrNotFound", err)
	}
	if err := cp.App.Sandbox.DeleteCheckpoint(ctx, cp.Tenant, "", expiring.ID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("DeleteCheckpoint(expired) = %v, want ErrNotFound", err)
	}
	want := []types.GCItem{
		{
			Kind: "checkpoint",
			ID:   expiring.ID,
		},
		{
			Kind: "snapshot",
			ID:   snapID,
		},
	}
	collectBatch(t, cp, 64, true, want...)
	collectBatch(t, cp, 64, false, want...)
	if _, err := os.Stat(filepath.Join(cp.StateDir, "snapshots", snapID)); !os.IsNotExist(err) {
		t.Fatalf("expired snapshot still exists: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cp.StateDir, "snapshots", snapshotOf(t, cp.DB, permanent.ID))); err != nil {
		t.Fatalf("permanent snapshot touched by GC: %v", err)
	}
	assertStorage(t, cp, 2*sb.Shape.DiskMiB+sb.Shape.MemoryMiB)
}

func TestExpiredPausedCheckpointDoesNotBreakResume(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()
	sb := claimNoneSandbox(t, cp, cp.Tenant, "")
	if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb.ID, time.Time{}); err != nil {
		t.Fatal(err)
	}
	snapID := sleepSnapshotOf(t, cp, sb.ID)
	shot := checkpointSandbox(t, cp, sb.ID)
	expireResource(t, cp, shot.ID, time.Now().Add(-time.Minute))
	for _, dry := range []bool{true, false} {
		collectBatch(t, cp, 64, dry, types.GCItem{
			Kind: "checkpoint",
			ID:   shot.ID,
		})
	}
	if sleepSnapshotOf(t, cp, sb.ID) != snapID {
		t.Fatal("GC changed the suspended snapshot")
	}
	resumed, err := cp.App.Sandbox.Resume(ctx, cp.Tenant, "", sb.ID)
	if err != nil || resumed.State != types.StateRunning {
		t.Fatalf("resume after expired checkpoint = %+v, %v", resumed, err)
	}
	if _, err := os.Stat(filepath.Join(cp.StateDir, "snapshots", snapID)); !os.IsNotExist(err) {
		t.Fatalf("sleep snapshot was not cleaned up after resume: %v", err)
	}
}

func TestExpiredTemplateRetiresWarmPoolVMs(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := t.Context()
	built, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "", types.CreateTemplateRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 60,
	})
	if err != nil {
		t.Fatal(err)
	}
	snapID := snapshotOf(t, cp.DB, built.ID)
	cp.ReopenWithWarmTargets(t, []sandbox.WarmTarget{
		{
			Shape:      harness.DefaultShape,
			TemplateID: built.ID,
			Target:     1,
		},
	})
	launches := cp.Backend.Count("launch")
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	if got := cp.Backend.Count("launch") - launches; got != 1 {
		t.Fatalf("warm pool launched %d VMs, want 1", got)
	}
	expireResource(t, cp, built.ID, time.Now().Add(-time.Minute))
	stops := cp.Backend.Count("stop")
	if _, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		TemplateID: built.ID,
	}); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatalf("Claim(expired template) = %v, want ErrNotFound", err)
	}
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	if cp.Backend.Count("stop") != stops+1 || cp.Backend.Count("launch") != launches+1 {
		t.Fatal("expired template's warm VM must be retired without refill")
	}
	collectBatch(t, cp, 64, false, types.GCItem{
		Kind: "template",
		ID:   built.ID,
	}, types.GCItem{
		Kind: "snapshot",
		ID:   snapID,
	})
}

func TestGCSharedCheckpointBatch(t *testing.T) {
	t.Parallel()
	for _, batch := range []int{1, 3} {
		t.Run(fmt.Sprintf("batch=%d", batch), func(t *testing.T) {
			t.Parallel()
			cp := harness.OpenControlPlane(t, nil)
			ctx := t.Context()
			sb := claimNoneSandbox(t, cp, cp.Tenant, "")
			if _, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", sb.ID, time.Time{}); err != nil {
				t.Fatal(err)
			}
			snapID := sleepSnapshotOf(t, cp, sb.ID)
			a := checkpointSandbox(t, cp, sb.ID)
			b := checkpointSandbox(t, cp, sb.ID)
			if _, err := cp.App.Sandbox.Release(ctx, cp.Tenant, "", sb.ID, time.Time{}); err != nil {
				t.Fatal(err)
			}
			past := time.Now().Add(-time.Minute)
			expireResource(t, cp, b.ID, past)
			expireResource(t, cp, a.ID, past.Add(-time.Minute))
			items := []types.GCItem{
				{
					Kind: "checkpoint",
					ID:   a.ID,
				},
				{
					Kind: "checkpoint",
					ID:   b.ID,
				},
				{
					Kind: "snapshot",
					ID:   snapID,
				},
			}
			assertProgress := func(done int) {
				t.Helper()
				var refs int
				if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM checkpoints WHERE snapshot_id=?`, snapID).Scan(&refs); err != nil || refs != max(0, 2-done) {
					t.Fatalf("after %d items: refs=%d, %v", done, refs, err)
				}
				var state string
				if err := cp.DB.QueryRowContext(ctx, `SELECT COALESCE((SELECT state FROM snapshots WHERE id=?),'')`, snapID).Scan(&state); err != nil {
					t.Fatal(err)
				}
				if want := []string{"ready", "ready", "deleting", ""}[done]; state != want {
					t.Fatalf("after %d items: state=%q, want %q", done, state, want)
				}
				_, err := os.Stat(filepath.Join(cp.StateDir, "snapshots", snapID, "manifest.json"))
				if (done < 3 && err != nil) || (done == 3 && !os.IsNotExist(err)) {
					t.Fatalf("after %d items: manifest stat = %v", done, err)
				}
				if done < 2 {
					assertStorage(t, cp, sb.Shape.DiskMiB+sb.Shape.MemoryMiB)
				} else {
					assertStorage(t, cp, 0)
				}
			}
			assertProgress(0)
			for i := 0; i < len(items); i += batch {
				collectBatch(t, cp, batch, true, items[i:i+batch]...)
				assertProgress(i)
				collectBatch(t, cp, batch, false, items[i:i+batch]...)
				assertProgress(i + batch)
			}
			collectBatch(t, cp, batch, false)
		})
	}
}

func TestClaimAndForkProtectedDuringConcurrentCheckpointRemoval(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"claim", "fork"} {
		for _, removal := range []string{"expire", "delete"} {
			t.Run(op+"/"+removal, func(t *testing.T) {
				t.Parallel()
				cp := harness.OpenControlPlane(t, nil)
				ctx := t.Context()
				source := claimNoneSandbox(t, cp, cp.Tenant, "")
				shot := checkpointSandbox(t, cp, source.ID)
				snapID := snapshotOf(t, cp.DB, shot.ID)
				req := types.ClaimCheckpointRequest{}
				var ran atomic.Bool
				cp.Backend.Before = func(name string, _ hosttypes.Resource) error {
					if name != "prepare" || ran.Swap(true) {
						return nil
					}
					if removal == "expire" {
						if _, err := cp.DB.ExecContext(ctx, `UPDATE checkpoints SET expires_at=? WHERE id=?`, time.Now().Add(-time.Minute).UTC().Format(time.RFC3339Nano), shot.ID); err != nil {
							return err
						}
					} else if err := cp.App.Sandbox.DeleteCheckpoint(ctx, cp.Tenant, "", shot.ID); err != nil {
						return err
					}
					report, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{})
					if err != nil {
						return err
					}
					if removal == "expire" && (len(report.Collected) != 1 || report.Collected[0].Kind != "checkpoint" || report.Collected[0].ID != shot.ID) {
						return fmt.Errorf("expected only expired checkpoint collection: %+v", report)
					}
					if _, err := cp.App.Sandbox.ClaimCheckpoint(ctx, cp.Tenant, "", shot.ID, req); !errors.Is(err, sandbox.ErrNotFound) {
						return fmt.Errorf("new claim after removal: %v", err)
					}
					var state string
					if err := cp.DB.QueryRowContext(ctx, `SELECT state FROM snapshots WHERE id=?`, snapID).Scan(&state); err != nil || state != "ready" {
						return fmt.Errorf("pinned snapshot state=%q: %v", state, err)
					}
					_, err = os.Stat(filepath.Join(cp.StateDir, "snapshots", snapID, "manifest.json"))
					return err
				}
				if op == "claim" {
					got, err := cp.App.Sandbox.ClaimCheckpoint(ctx, cp.Tenant, "", shot.ID, req)
					if err != nil || got.Sandbox.State != types.StateRunning {
						t.Fatalf("claim during removal = %+v, %v", got, err)
					}
				} else {
					got, err := cp.App.Sandbox.ForkCheckpoint(ctx, cp.Tenant, "", shot.ID, types.ForkRequest{
						Count: 1,
					})
					if err != nil || len(got.Sandboxes) != 1 {
						t.Fatalf("fork during removal = %+v, %v", got, err)
					}
				}
				cp.Backend.Before = nil
				if !ran.Load() {
					t.Fatal("prepare hook did not run")
				}
				assertStorage(t, cp, 3*source.Shape.DiskMiB+source.Shape.MemoryMiB)
				collectBatch(t, cp, 64, false, types.GCItem{
					Kind: "snapshot",
					ID:   snapID,
				})
				assertStorage(t, cp, 2*source.Shape.DiskMiB)
				collectBatch(t, cp, 64, false)
			})
		}
	}
}

func TestHTTPCheckpointTTLWireFormat(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	router := cp.HTTPHandler()
	delivery := mustClaimHTTP(t, router, harness.TenantToken, `{"image":"`+harness.DefaultImage+`","shape":{"vcpus":1,"memory_mib":128,"disk_mib":64},"policy":{"mode":"none"}}`)
	req := apiRequest{
		token:  harness.TenantToken,
		method: http.MethodPost,
		path:   "/v1/sandboxes/" + delivery.Sandbox.ID + "/checkpoint",
	}
	w := callAPI(router, req)
	if w.Code != http.StatusCreated || strings.Contains(w.Body.String(), `"expires_at"`) {
		t.Fatalf("permanent checkpoint = %d: %s", w.Code, w.Body.String())
	}
	req.body = `{"ttl_seconds":90}`
	w = callAPI(router, req)
	var timed types.Checkpoint
	if err := json.Unmarshal(w.Body.Bytes(), &timed); err != nil || w.Code != http.StatusCreated || timed.ExpiresAt == nil || timed.ExpiresAt.Sub(timed.CreatedAt) != 90*time.Second {
		t.Fatalf("unexpected timed checkpoint response %s (%v)", w.Body.String(), err)
	}
	req.body = `{"ttl_seconds":-10}`
	w = callAPI(router, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("negative ttl checkpoint returned %d (%s), want 400", w.Code, w.Body.String())
	}
}
