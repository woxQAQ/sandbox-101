package gc_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestGCCredentialSecretsLifecycle(t *testing.T) {
	testutil.ParallelLifecycle(t)
	faults := &testfixture.SnapshotFaults{}
	service, runtime, guest, manager := testapp.SandboxFixtureWithFault(t, faults.Check)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	principal := auth.Principal{
		TenantID: "tenant",
	}
	root := auth.Principal{
		Root:     true,
		TenantID: "root",
	}
	entry := func(value string) map[string]store.SecretEntry {
		return map[string]store.SecretEntry{
			"TOKEN": {
				Value: value,
				Hosts: []string{
					"api.example.test",
				},
				Header: "Authorization",
			},
		}
	}

	// 1. Active sandbox referencing a credential version.
	activeClaim := (testfixture.SandboxClaims{
		App: service,
	}).VersionedClaim(t, "active-claim", nil, entry("fixture-active"), egress.Policy{
		Mode: "proxy",
	})
	activeSettings, err := sandbox.LoadSettings(ctx, service.State.Database(), activeClaim.Result.SandboxID)
	if err != nil {
		t.Fatal(err)
	}
	activeVer := activeSettings.CredentialsVersion

	// 2. Unfinished operation referencing a credential version.
	pendingVer, err := service.State.Credentials().WriteSecretVersion("tenant", entry("fixture-pending"))
	if err != nil {
		t.Fatal(err)
	}
	faults.Set(func(point string) error {
		if point == "admission_committed" {
			return errs.ErrInterrupted
		}
		return nil
	})
	if pendingOp, err := service.Sandboxes.AdmitClaim(ctx, principal, "pending-claim", workflow.Intent{
		Action:             "claim",
		Image:              testfixture.ColdImage,
		Shape:              testfixture.ColdShape,
		TTLSeconds:         60,
		CredentialsVersion: pendingVer,
		Policy: egress.Policy{
			Mode: "proxy",
		},
	}); !errors.Is(err, errs.ErrInterrupted) || pendingOp.ID == "" {
		t.Fatalf("expected interrupted pending claim, got %+v, %v", pendingOp, err)
	}
	faults.Set(nil)

	// 3. Unreferenced orphan credential version.
	orphanVer, err := service.State.Credentials().WriteSecretVersion("tenant", entry("fixture-orphan"))
	if err != nil {
		t.Fatal(err)
	}

	// Under the default grace period, the fresh orphan is deferred rather than deleted.
	graceReport, err := service.GC.Collect(ctx, root, "gc-grace", types.GCOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !hasGCRoot(graceReport.Roots, "credential_secret", activeVer) || !hasGCRoot(graceReport.Roots, "credential_secret", pendingVer) {
		t.Fatalf("expected active and pending credentials as GC roots: %+v", graceReport.Roots)
	}
	if !hasGCItem(graceReport.Deferred, "credential_secret", orphanVer) || hasGCItem(graceReport.Collected, "credential_secret", orphanVer) {
		t.Fatalf("fresh orphan was not deferred by grace period: %+v", graceReport)
	}

	// Reopen with zero grace period (negative disables grace) so expired orphans are collectible.
	if err := service.Close(ctx); err != nil {
		t.Fatal(err)
	}
	opts := service.Options
	opts.Initialize = false
	opts.Backend = runtime
	opts.Guest = guest
	opts.Egress = manager
	opts.Fault = func(point string) error {
		// Keep the pending claim paused across reopen so it remains an unfinished operation root.
		if point == "provision_before_launch" || point == "admission_committed" {
			return errs.ErrInterrupted
		}
		return nil
	}
	opts.CredentialGracePeriod = -1
	reopened, err := application.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = reopened.Close(context.Background())
	})

	dryReport, err := reopened.GC.Collect(ctx, root, "gc-dry", types.GCOptions{
		DryRun: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !hasGCItem(dryReport.Candidates, "credential_secret", orphanVer) {
		t.Fatalf("dry-run did not classify orphan as candidate: %+v", dryReport)
	}
	if _, err := os.Stat(filepath.Join(reopened.State.Credentials().Directory(), "secrets", orphanVer)); err != nil {
		t.Fatalf("dry-run deleted orphan credential: %v", err)
	}

	collectReport, err := reopened.GC.Collect(ctx, root, "gc-collect-1", types.GCOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !hasGCItem(collectReport.Collected, "credential_secret", orphanVer) {
		t.Fatalf("orphan credential was not collected: %+v", collectReport)
	}
	if _, err := os.Stat(filepath.Join(reopened.State.Credentials().Directory(), "secrets", orphanVer)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("orphan credential file still exists after collection: %v", err)
	}
	if _, err := reopened.State.Credentials().ReadSecretVersion(activeVer); err != nil {
		t.Fatalf("active sandbox credential was deleted: %v", err)
	}
	if _, err := reopened.State.Credentials().ReadSecretVersion(pendingVer); err != nil {
		t.Fatalf("pending operation credential was deleted: %v", err)
	}

	// Releasing the active sandbox drops its reference; next GC collects activeVer while keeping pendingVer.
	if _, err := reopened.CommandAdmission.Execute(ctx, principal, "release-active", workflow.Intent{
		Action:    "release",
		SandboxID: activeClaim.Result.SandboxID,
	}); err != nil {
		t.Fatal(err)
	}
	collectReport2, err := reopened.GC.Collect(ctx, root, "gc-collect-2", types.GCOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !hasGCItem(collectReport2.Collected, "credential_secret", activeVer) {
		t.Fatalf("released sandbox credential was not collected: %+v", collectReport2)
	}
	if _, err := os.Stat(filepath.Join(reopened.State.Credentials().Directory(), "secrets", activeVer)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("released credential file still exists after collection: %v", err)
	}
	if _, err := reopened.State.Credentials().ReadSecretVersion(pendingVer); err != nil {
		t.Fatalf("pending operation credential was deleted: %v", err)
	}
}

func hasGCRoot(roots []types.GCRoot, kind, id string) bool {
	return slices.ContainsFunc(roots, func(root types.GCRoot) bool {
		return root.Kind == kind && root.ID == id
	})
}

func hasGCItem(items []types.GCItem, kind, id string) bool {
	return slices.ContainsFunc(items, func(item types.GCItem) bool {
		return item.Kind == kind && item.ID == id
	})
}
