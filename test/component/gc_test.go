package component_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestGCDryRunReportsCandidatesWithoutMutatingState(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	orphanCred := createTestCredential(t, cp, testCredential{
		key:  "DROP",
		val:  "drop-val",
		host: "drop.test",
	})
	doomedVMDir := createDeferredDeletingVM(t, cp)

	dry, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		DryRun: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !dry.DryRun || len(dry.Collected) != 0 || len(dry.Candidates) != 2 {
		t.Fatalf("dry-run report = %+v, want 2 candidates and 0 collected", dry)
	}
	if _, err := os.Stat(doomedVMDir); err != nil {
		t.Fatalf("dry-run mutated VM directory: %v", err)
	}
	if _, err := cp.App.State.Credentials().ReadSecretVersion(orphanCred); err != nil {
		t.Fatalf("dry-run mutated orphan credential: %v", err)
	}
}

func TestGCCollectsTombstoneVMsAndOrphanCredentialsWhileKeepingActive(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	refCred := createTestCredential(t, cp, testCredential{
		key:  "KEEP",
		val:  "keep-val",
		host: "keep.test",
	})
	orphanCred := createTestCredential(t, cp, testCredential{
		key:  "DROP",
		val:  "drop-val",
		host: "drop.test",
	})
	claimed, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.Command{
		Image:              harness.DefaultImage,
		Shape:              harness.DefaultShape,
		TTLSeconds:         60,
		CredentialsVersion: refCred,
		Policy: types.Policy{
			Mode: types.PolicyModeProxy,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	doomedVMDir := createDeferredDeletingVM(t, cp)

	run, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		DryRun: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.DryRun || len(run.Collected) != 2 {
		t.Fatalf("gc collect report = %+v, want 2 collected", run)
	}
	if _, err := os.Stat(doomedVMDir); !os.IsNotExist(err) {
		t.Fatalf("deleting VM directory not removed by GC: %v", err)
	}
	if _, err := cp.App.State.Credentials().ReadSecretVersion(orphanCred); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("orphan credential not removed by GC: %v", err)
	}
	if _, err := cp.App.State.Credentials().ReadSecretVersion(refCred); err != nil {
		t.Fatalf("referenced credential removed by GC: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cp.StateDir, "vms", claimed.Sandbox.VMID)); err != nil {
		t.Fatalf("active sandbox VM directory touched by GC: %v", err)
	}
}

func TestGCCredentialGracePeriodDefersFreshUnreferencedSecrets(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, func(opts *application.Options) {
		opts.CredentialGracePeriod = 10 * time.Minute
	})
	ctx := context.Background()

	fresh := createTestCredential(t, cp, testCredential{
		key:  "FRESH",
		val:  "fresh-val",
		host: "fresh.test",
	})
	report, err := cp.App.GC.Collect(ctx, cp.Root, types.GCOptions{
		DryRun: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Collected) != 0 || len(report.Deferred) != 1 || report.Deferred[0].ID != fresh {
		t.Fatalf("grace period did not defer fresh secret: %+v", report)
	}
	if _, err := cp.App.State.Credentials().ReadSecretVersion(fresh); err != nil {
		t.Fatalf("fresh secret was deleted during grace period: %v", err)
	}
}

type testCredential struct {
	key  string
	val  string
	host string
}

func createTestCredential(t *testing.T, cp *harness.ControlPlane, spec testCredential) string {
	t.Helper()
	cred, err := cp.App.Credentials.Create(context.Background(), cp.Tenant, types.CredentialsRequest{
		Credentials: map[string]types.CredentialInput{
			spec.key: {
				Value:  spec.val,
				Hosts:  []string{spec.host},
				Header: "Authorization",
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return cred.Version
}

func createDeferredDeletingVM(t *testing.T, cp *harness.ControlPlane) string {
	t.Helper()
	ctx := context.Background()
	doomed, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.Command{
		Image:      harness.DefaultImage,
		Shape:      harness.DefaultShape,
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cp.Backend.Mu.Lock()
	cp.Backend.InspectError = errs.NewUncertain("test.gc.inspect")
	cp.Backend.Mu.Unlock()
	if _, err := cp.App.Sandbox.Release(ctx, cp.Tenant, "", types.Command{
		SandboxID: doomed.Sandbox.ID,
	}); err != nil {
		t.Fatal(err)
	}
	cp.Backend.Mu.Lock()
	cp.Backend.InspectError = nil
	cp.Backend.Mu.Unlock()

	vmDir := filepath.Join(cp.StateDir, "vms", doomed.Sandbox.VMID)
	if _, err := os.Stat(vmDir); err != nil {
		t.Fatalf("expected deferred VM tombstone directory before GC: %v", err)
	}
	return vmDir
}
