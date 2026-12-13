package component_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/auth"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestBuildTemplateAndWarmPoolSupplyTiers(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	built, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "build-1", types.CreateTemplateRequest{
		Image:  harness.DefaultImage,
		Shape:  harness.DefaultShape,
		Warmup: "echo warmup-ready",
	})
	if err != nil || built.ID == "" || built.Shape != harness.DefaultShape {
		t.Fatalf("build = %+v, %v", built, err)
	}
	if len(cp.Guest.Execs) != 1 || cp.Guest.Execs[0] != "echo warmup-ready" {
		t.Fatalf("warmup execs = %v, want [echo warmup-ready]", cp.Guest.Execs)
	}

	// With no warm targets, Claim clones the template.
	cloned, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		TemplateID: built.ID,
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil || cloned.Sandbox.ProvisionSource != types.ProvisionClone {
		t.Fatalf("clone claim = %+v, %v", cloned, err)
	}

	// Reopen with WarmTargets=2 and reconcile warm pool -> 2 warm VMs launch.
	cp.ReopenWithWarmTargets(t, []sandbox.WarmTarget{
		{
			Shape:      harness.DefaultShape,
			TemplateID: built.ID,
			Target:     2,
		},
	})
	launchesBefore := cp.Backend.Count("launch")
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	if got := cp.Backend.Count("launch") - launchesBefore; got != 2 {
		t.Fatalf("MaintainWarmPool launched %d VMs, want 2", got)
	}
	var warmTenantCount int
	if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM vms WHERE purpose='warm' AND tenant_id='' AND backing_snapshot_id=?`, snapshotOf(t, cp.DB, built.ID)).Scan(&warmTenantCount); err != nil {
		t.Fatal(err)
	}
	if warmTenantCount != 2 {
		t.Fatalf("unclaimed warm VMs with empty tenant_id = %d, want 2", warmTenantCount)
	}

	// Claiming from snapshot now reuses a warm VM without launching a new one.
	launchesBeforeClaim := cp.Backend.Count("launch")
	warm, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		TemplateID: built.ID,
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
		Env: map[string]string{
			"TIER": "warm",
		},
	})
	if err != nil || warm.Sandbox.ProvisionSource != "warm" {
		t.Fatalf("warm claim = %+v, %v", warm, err)
	}
	if cp.Backend.Count("launch") != launchesBeforeClaim {
		t.Fatal("warm claim unexpectedly launched a fresh VM")
	}
	var claimedTenantID string
	if err := cp.DB.QueryRowContext(ctx, `SELECT tenant_id FROM vms WHERE id=?`, warm.Sandbox.VMID).Scan(&claimedTenantID); err != nil {
		t.Fatal(err)
	}
	if claimedTenantID != cp.Tenant.TenantID {
		t.Fatalf("claimed warm VM tenant_id = %q, want %q", claimedTenantID, cp.Tenant.TenantID)
	}

	// Mismatched shape target does not launch warm VMs and retires old shape warm VMs.
	otherShape := harness.DefaultShape
	otherShape.VCPUs++
	cp.ReopenWithWarmTargets(t, []sandbox.WarmTarget{
		{
			Shape:      otherShape,
			TemplateID: built.ID,
			Target:     1,
		},
	})
	stopsBeforeMismatch := cp.Backend.Count("stop")
	launchesBeforeMismatch := cp.Backend.Count("launch")
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	if cp.Backend.Count("stop") <= stopsBeforeMismatch {
		t.Fatal("changing warm target shape did not retire remaining unclaimed warm VM")
	}
	if cp.Backend.Count("launch") != launchesBeforeMismatch {
		t.Fatal("mismatched warm target shape unexpectedly launched a warm VM")
	}

	// Dropping WarmTargets cleanly handles empty pool.
	cp.ReopenWithWarmTargets(t, nil)
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestMaintainWarmPoolDoesNotRetireConcurrentlyClaimedVM(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	built, err := cp.App.Sandbox.CreateTemplate(ctx, cp.Tenant, "build-warm-race", types.CreateTemplateRequest{
		Image: harness.DefaultImage,
		Shape: harness.DefaultShape,
	})
	if err != nil {
		t.Fatal(err)
	}
	cp.ReopenWithWarmTargets(t, []sandbox.WarmTarget{
		{
			Shape:      harness.DefaultShape,
			TemplateID: built.ID,
			Target:     2,
		},
	})
	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}

	// Reopen with empty WarmTargets so MaintainWarmPool schedules both warm VMs
	// for retirement; while retiring the first VM, Claim takes the second VM.
	cp.ReopenWithWarmTargets(t, nil)
	var claimedVMID string
	var claimErr error
	claimed := false
	cp.Backend.Before = func(op string, _ hosttypes.Resource) error {
		if op == "stop" && !claimed {
			claimed = true
			delivery, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "warm-race-claim", types.ClaimSandboxRequest{
				TemplateID: built.ID,
				TTLSeconds: 60,
				Policy: types.Policy{
					Mode: types.PolicyModeNone,
				},
			})
			if err != nil {
				claimErr = err
				return nil
			}
			if delivery.Sandbox.ProvisionSource != "warm" {
				claimErr = errors.New("expected warm claim, got " + delivery.Sandbox.ProvisionSource)
				return nil
			}
			claimedVMID = delivery.Sandbox.VMID
		}
		return nil
	}

	if err := cp.App.Sandbox.MaintainWarmPool(ctx); err != nil {
		t.Fatal(err)
	}
	if claimErr != nil {
		t.Fatal(claimErr)
	}
	if claimedVMID == "" {
		t.Fatal("expected concurrent warm claim to run during retirement")
	}
	obs, err := cp.Backend.Inspect(ctx, cp.Backend.Resources[claimedVMID])
	if err != nil || !obs.Alive {
		t.Fatalf("claimed warm VM %s was killed by MaintainWarmPool: obs=%+v err=%v", claimedVMID, obs, err)
	}
}

func TestConcurrentBuildEnforcesStorageQuota(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	// DefaultShape: DiskMiB=64, MemoryMiB=128 -> snapshotStorageMiB=192.
	// MaxStorageMiB=320 allows two concurrent allocateBuildVM reservations
	// (0+256<=320 and 64+256<=320) while forbidding two stored snapshots
	// (2*192=384 > 320).
	if _, err := cp.App.Tenants.PutTenant(ctx, cp.Root, types.Tenant{
		ID:            "tight",
		Token:         "tight-tenant-token-0123456789abcdef",
		MaxSandboxes:  4,
		MaxStorageMiB: 320,
	}); err != nil {
		t.Fatal(err)
	}
	principal := auth.Principal{
		TenantID: "tight",
	}

	bothAllocated := make(chan struct{})
	var launched int
	var mu sync.Mutex
	cp.Backend.Before = func(op string, _ hosttypes.Resource) error {
		if op == "launch" {
			mu.Lock()
			launched++
			if launched == 2 {
				close(bothAllocated)
			}
			mu.Unlock()
			<-bothAllocated
		}
		return nil
	}

	errsCh := make(chan error, 2)
	var wg sync.WaitGroup
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := cp.App.Sandbox.CreateTemplate(ctx, principal, "concurrent-build-"+string(rune('a'+idx)), types.CreateTemplateRequest{
				Image: harness.DefaultImage,
				Shape: harness.DefaultShape,
			})
			errsCh <- err
		}(i)
	}
	wg.Wait()
	close(errsCh)

	var succeeded, quotaErrors int
	for err := range errsCh {
		switch {
		case err == nil:
			succeeded++
		case errors.Is(err, tenant.ErrQuotaExceeded):
			quotaErrors++
		default:
			t.Fatalf("unexpected build error: %v", err)
		}
	}
	if succeeded != 1 || quotaErrors != 1 {
		t.Fatalf("expected 1 success and 1 quota error, got succeeded=%d quotaErrors=%d", succeeded, quotaErrors)
	}
}

func TestConfigureFenceAndDirectNetworkPolicy(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	delivery, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(harness.DefaultShape),
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode:           types.PolicyModeDirect,
			AllowedCIDRs:   []string{"1.1.1.0/24"},
			MaxConnections: 64,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	sb := delivery.Sandbox
	cp.Backend.Mu.Lock()
	obs := cp.Backend.Observations[sb.VMID]
	cp.Backend.Mu.Unlock()
	if !obs.Network {
		t.Fatal("direct mode claim did not enable NIC")
	}
	if _, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, sb.ID); err != nil {
		t.Fatalf("direct mode AdmitData failed: %v", err)
	}

	// Configure failure leaves sandbox fenced=true and blocks dataplane admission.
	cp.Guest.Before = func(name string, _ hosttypes.Resource) error {
		if name == "activate" {
			return errors.New("injected guest activate failure")
		}
		return nil
	}
	if _, err := cp.App.Sandbox.Configure(ctx, cp.Tenant, "", sb.ID, types.ConfigureSandboxRequest{
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	}); err == nil {
		t.Fatal("expected configure to fail under injected guest error")
	}
	fencedView, err := cp.App.Catalog.Get(ctx, cp.Tenant, sb.ID)
	if err != nil || !fencedView.Fenced {
		t.Fatalf("failed configure did not retain fence: %+v, %v", fencedView, err)
	}
	if _, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, sb.ID); !errors.Is(err, sandbox.ErrConflict) {
		t.Fatalf("fenced sandbox admitted dataplane traffic: %v", err)
	}

	// Repair with a succeeding Configure -> clears fence, disables NIC, revokes direct policy.
	cp.Guest.Before = nil
	repaired, err := cp.App.Sandbox.Configure(ctx, cp.Tenant, "", sb.ID, types.ConfigureSandboxRequest{
		Env: map[string]string{
			"REPAIRED": "yes",
		},
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil || repaired.Fenced || repaired.Policy.Mode != types.PolicyModeNone {
		t.Fatalf("repair configure = %+v, %v", repaired, err)
	}
	cp.Backend.Mu.Lock()
	obsAfter := cp.Backend.Observations[sb.VMID]
	cp.Backend.Mu.Unlock()
	if obsAfter.Network {
		t.Fatal("switching direct -> none left NIC enabled")
	}
	cp.Backend.PolicyMu.Lock()
	_, stillInstalled := cp.Backend.InstalledPolicy[sb.VMID]
	cp.Backend.PolicyMu.Unlock()
	if stillInstalled {
		t.Fatal("switching direct -> none left direct policy installed")
	}
	if _, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, sb.ID); err != nil {
		t.Fatalf("dataplane admission failed after fence repair: %v", err)
	}
}

func TestHostOnlySecretsNeverEnterSQLiteOrOfflineBackup(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	const rawSecret = "sk-super-secret-value-never-persist-in-db"
	credVer, err := cp.App.Credentials.Create(ctx, cp.Tenant, types.CredentialsRequest{
		Credentials: map[string]types.CredentialInput{
			"OPENAI_KEY": {
				Value:       rawSecret,
				Hosts:       []string{"api.openai.test"},
				Header:      "Authorization",
				Placeholder: "ph-openai",
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	delivery, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		Image:              harness.DefaultImage,
		Shape:              harness.ShapePtr(harness.DefaultShape),
		TTLSeconds:         60,
		CredentialsVersion: credVer.Version,
		Policy: types.Policy{
			Mode: types.PolicyModeProxy,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	lastAct := cp.Guest.Activations[len(cp.Guest.Activations)-1]
	if lastAct.Env["OPENAI_KEY"] != "ph-openai" {
		t.Fatalf("guest env = %+v, want placeholder", lastAct.Env)
	}
	cp.Egress.Mu.Lock()
	bound := cp.Egress.Binds[delivery.Sandbox.ID]["OPENAI_KEY"]
	cp.Egress.Mu.Unlock()
	if bound.Value != rawSecret || !reflect.DeepEqual(bound.Hosts, []string{"api.openai.test"}) {
		t.Fatalf("egress secret binding = %+v", bound)
	}

	if err := cp.App.Close(ctx); err != nil {
		t.Fatal(err)
	}
	backupDir := filepath.Join(t.TempDir(), "backup")
	point, err := application.BackupState(ctx, cp.StateDir, backupDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, hasDB := point.Files["silo.db"]; !hasDB {
		t.Fatalf("backup missing silo.db: %+v", point)
	}
	if err := filepath.WalkDir(backupDir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() {
			return walkErr
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if strings.Contains(string(data), rawSecret) {
			t.Fatalf("secret truth value leaked into backup file %s", path)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	restoredDir := filepath.Join(t.TempDir(), "restored")
	if _, err := application.RestoreBackup(ctx, restoredDir, backupDir); err != nil {
		t.Fatal(err)
	}
	if _, _, err := application.InspectStateReport(ctx, restoredDir, restoredDir); err != nil {
		t.Fatalf("restored state failed InspectStateReport: %v", err)
	}
}

func TestHostCapacityLimitsRejectOverAllocation(t *testing.T) {
	t.Parallel()
	// Runtime host memory charges shape.MemoryMiB + 64 = 192 MiB, vCPUs = 1.
	// Set MaxMemoryMiB = 300 so 1 sandbox fits (192 <= 300) and a 2nd exceeds (384 > 300).
	cp := harness.OpenControlPlane(t, func(opts *application.Options) {
		opts.MaxMemoryMiB = 300
		opts.MaxVCPUs = 4
	})
	ctx := context.Background()

	first := claimNoneSandbox(t, cp, cp.Tenant, "")
	if _, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		Image: harness.DefaultImage,
		Shape: harness.ShapePtr(harness.DefaultShape),
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	}); !errors.Is(err, sandbox.ErrCapacityExhausted) {
		t.Fatalf("over-capacity claim returned %v, want sandbox.ErrCapacityExhausted", err)
	}

	if _, err := cp.App.Sandbox.Release(ctx, cp.Tenant, "", first.ID, time.Time{}); err != nil {
		t.Fatal(err)
	}
	claimNoneSandbox(t, cp, cp.Tenant, "")
}
