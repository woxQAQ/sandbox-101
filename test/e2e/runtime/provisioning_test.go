//go:build privileged

package runtime_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	rtharness "github.com/woxQAQ/silo/test/harness/runtime"
	"github.com/woxQAQ/silo/types"
)

func runProvisioningTiers(t *testing.T, ctx context.Context, dep *rtharness.Deployment) {
	// Build a tenant template via warmup and prepare_template.
	tenant := dep.NewTenant(t, ctx, "provisioning", 3, 4096)
	cp := tenant.Build(t, ctx, "tier-build", "printf prepared > /workspace/template-warmup; sync")
	templateID := cp.ID

	// Exercise & Verify 1: Template clone claim preserves template warmup data and activation env.
	clone := tenant.Claim(t, ctx, "tier-clone", types.ClaimSandboxRequest{
		TemplateID: templateID,
		TTLSeconds: 600,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
		Env: map[string]string{
			"PROVISIONING_TIER": "clone",
		},
	})
	if clone.Sandbox.ProvisionSource != types.ProvisionClone {
		t.Fatalf("expected template clone claim, got %q", clone.Sandbox.ProvisionSource)
	}
	if got := clone.MustExec(t, ctx, `cat /workspace/template-warmup; printf ':%s' "$PROVISIONING_TIER"`); got != "prepared:clone" {
		t.Fatalf("template clone lost warmup or env: %q", got)
	}
	cloneID := clone.MustMachineID(t)
	clone.Release(t, ctx, "tier-release-clone")

	// Exercise & Verify 2: Restart Silo with --warm-target=<vcpus>x<mem>x<disk>/<snapshot>=1,
	// wait for a ready network-blocked warm VM, and verify warm claim reuses the exact live VMM.
	t.Cleanup(func() {
		// Drop the warm target after this scenario finishes so no unclaimed warm VM lingers.
		dep.KillAndRestart(t, context.Background())
	})
	warmSpec := fmt.Sprintf("%dx%dx%d/%s=1", cp.Shape.VCPUs, cp.Shape.MemoryMiB, cp.Shape.DiskMiB, templateID)
	dep.KillAndRestart(t, ctx, "--warm-target="+warmSpec)

	warmID := dep.Inventory.WaitWarmVM(t, ctx, cp.Shape, templateID, 2*time.Minute)
	before := dep.Inventory.AssertVerified(t, ctx, warmID)
	if before.NetworkActual || before.NetworkEnabled {
		t.Fatalf("unclaimed warm VM must have network disabled: %+v", before)
	}

	warm := tenant.Claim(t, ctx, "tier-warm", types.ClaimSandboxRequest{
		TemplateID: templateID,
		TTLSeconds: 600,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
		Env: map[string]string{
			"PROVISIONING_TIER": "warm",
		},
	})
	after := dep.Inventory.AssertVerified(t, ctx, warm.VMID())
	if warm.Sandbox.ProvisionSource != "warm" || warm.VMID() != warmID ||
		after.PID != before.PID || after.StartTime != before.StartTime || after.Instance != before.Instance {
		t.Fatalf("warm claim did not reuse exact live VMM: source=%q before=%+v after=%+v", warm.Sandbox.ProvisionSource, before, after)
	}
	if got := warm.MustExec(t, ctx, `cat /workspace/template-warmup; printf ':%s' "$PROVISIONING_TIER"`); got != "prepared:warm" {
		t.Fatalf("warm claim lost warmup or activation env: %q", got)
	}
	if warmIdentity := warm.MustMachineID(t); warmIdentity == cloneID {
		t.Fatal("clone and warm claims did not receive independent guest identities")
	}
	assertGuestClockNearHost(t, ctx, warm, "warm claim")

	dep.Inventory.RecordProof(t, dep.Artifacts, "warm", after)
	proof, err := json.MarshalIndent(map[string]any{
		"template_id":     templateID,
		"template_source": clone.Sandbox.ProvisionSource,
		"warm_source":     warm.Sandbox.ProvisionSource,
		"warm_vm_id":      warmID,
		"warm_pid":        after.PID,
		"warm_start_time": after.StartTime,
		"warm_instance":   after.Instance,
	}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	dep.WriteArtifact(t, "provisioning-tiers.json", proof)
	t.Logf("real template build, clone, and warm pool target=1 claim passed; warm PID %d reused", after.PID)
}
