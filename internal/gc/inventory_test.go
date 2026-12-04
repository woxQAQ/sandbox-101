package gc_test

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/image"
	"github.com/woxQAQ/haven/internal/loom/storage"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestHavenGCInventoryUsesOneDatabaseSnapshot(t *testing.T) {
	testutil.ParallelLifecycle(t)
	faults := &testfixture.SnapshotFaults{}
	service, _, _, _ := testapp.SandboxFixtureWithFault(t, faults.Check)
	ctx := t.Context()
	tenant := auth.Principal{
		TenantID: "tenant",
	}
	claims := testfixture.SandboxClaims{
		App: service,
	}
	claim := claims.Claim(t, "claim", nil, egress.Policy{
		Mode: "none",
	})
	pause, err := service.CommandAdmission.Execute(ctx, tenant, "pause", workflow.Intent{
		Action:    "pause",
		SandboxID: claim.Result.SandboxID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.CommandAdmission.Execute(ctx, tenant, "release", workflow.Intent{
		Action:    "release",
		SandboxID: claim.Result.SandboxID,
	}); err != nil {
		t.Fatal(err)
	}
	snapshotID := pause.Result.SnapshotID
	writer, err := sql.Open("sqlite", filepath.Join(service.State.Directory(), "haven.db")+"?_pragma=foreign_keys(ON)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = writer.Close()
	})

	// The released snapshot is eligible. A pause step has no authority to hold a
	// source lease, so this one commit both fences GC and pins the snapshot.
	committed := false
	faults.Set(func(point string) error {
		if point != "gc_inventory_after_graph_read" {
			return nil
		}
		_, err := writer.ExecContext(ctx, `INSERT INTO snapshot_source_leases(snapshot_id,operation_id,step_key) VALUES(?,?,'lifecycle')`, snapshotID, pause.ID)
		committed = err == nil
		return err
	})
	root := auth.Principal{
		Root:     true,
		TenantID: "root",
	}
	options := types.GCOptions{
		DryRun: true,
		Budget: 15 * time.Second,
	}
	report, err := service.GC.Collect(ctx, root, "", options)
	if err != nil {
		t.Fatal(err)
	}
	if !committed {
		t.Fatal("source lease did not commit during inventory")
	}
	if report.Blocked || !slices.ContainsFunc(report.Candidates, func(item types.GCItem) bool {
		return item.Kind == "snapshot" && item.ID == snapshotID
	}) {
		t.Fatalf("in-flight inventory should still allow collection of snapshot %s: %+v", snapshotID, report)
	}

	faults.Set(nil)
	report, err = service.GC.Collect(ctx, root, "", options)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Blocked || !slices.ContainsFunc(report.Deferred, func(item types.GCItem) bool {
		return item.Kind == "source_lease" && item.ID == pause.ID
	}) {
		t.Fatalf("next inventory should be blocked by lease for %s: %+v", pause.ID, report)
	}
	requireDeferredSnapshot(t, report, snapshotID, "source lease retained")
}

func TestHavenActualOCICacheReaderAndReplacementFence(t *testing.T) {
	for _, condition := range []string{
		"reader",
		"replacement",
	} {
		t.Run(condition, func(t *testing.T) {
			var interrupt atomic.Bool
			service, _ := testapp.FailedCachedImport(t, func(point string) error {
				if interrupt.Load() && point == "image_cleanup_prepared" {
					return errs.ErrInterrupted
				}
				return nil
			})
			root := auth.Principal{
				Root:     true,
				TenantID: "root",
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			work, err := service.GC.Collect(ctx, root, "work", types.GCOptions{
				Budget: 15 * time.Second,
			})
			if err != nil || len(work.Collected) != 1 {
				t.Fatal(work, err)
			}
			// The catalog and receipt, rather than a directory scan, choose the candidate.
			var builder, diff string
			if err = service.State.Database().QueryRow("SELECT builder,diff_id FROM image_caches").Scan(&builder, &diff); err != nil {
				t.Fatal(err)
			}
			cache, err := image.LoadCacheRecord(ctx, service.State.Database(), image.CacheKey{
				Builder: builder,
				DiffID:  diff,
			})
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(cache.Witness.Path, "layer.erofs")
			var reader *os.File
			if condition == "reader" {
				reader, err = os.Open(path)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					_ = reader.Close()
				}()
			} else {
				interrupt.Store(true)
			}
			report, err := service.GC.Collect(ctx, root, "cache", types.GCOptions{
				Budget: 15 * time.Second,
			})
			if err != nil || len(report.Collected) != 0 {
				t.Fatal(report, err)
			}
			var collector string
			for _, item := range report.Deferred {
				if item.Kind == "image_cache" {
					collector = item.OperationID
				}
			}
			if collector == "" {
				t.Fatal("unconfirmed cache lacks independent cleanup", report)
			}
			var charge int
			if err = service.State.Database().QueryRow("SELECT COUNT(*) FROM image_caches WHERE host_bytes>0").Scan(&charge); err != nil || charge != 1 {
				t.Fatal("uncertain cache retired physical charge", charge, err)
			}
			if condition == "reader" {
				if err = reader.Close(); err != nil {
					t.Fatal(err)
				}
				if err = service.Reconcile.ResumePending(); err != nil {
					t.Fatal(err)
				}
				if _, err = service.OperationMonitor.WaitManagement(ctx, root, collector); err != nil {
					t.Fatal(err)
				}
			} else {
				original := filepath.Join(t.TempDir(), "original-layer.erofs")
				if err = os.Chmod(cache.Witness.Path, 0o700); err != nil {
					t.Fatal(err)
				}
				if err = os.Rename(path, original); err != nil {
					t.Fatal(err)
				}
				if err = storage.CopyFile(original, path, 0o444); err != nil {
					t.Fatal(err)
				}
				if err = os.Chmod(cache.Witness.Path, 0o555); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					_ = os.Chmod(cache.Witness.Path, 0o700)
				})
				interrupt.Store(false)
				if err = service.Reconcile.ResumePending(); err != nil {
					t.Fatal(err)
				}
				if _, err = service.OperationMonitor.WaitManagement(ctx, root, collector); err == nil {
					t.Fatal("cache replacement passed original deletion receipt")
				}
				if _, err = os.Stat(path); err != nil {
					t.Fatal("replaced cache file was deleted", err)
				}
				if err = service.State.Database().QueryRow("SELECT COUNT(*) FROM image_caches WHERE host_bytes>0").Scan(&charge); err != nil || charge != 1 {
					t.Fatal("replacement retired cache charge", charge, err)
				}
			}
		})
	}
}
