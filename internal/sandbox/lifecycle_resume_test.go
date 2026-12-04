package sandbox_test

import (
	"testing"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
)

func TestResumeFromUnpublishedSleepSnapshot(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixtureWithBackend(t, nil, testfixture.RestorableBackend)
	ctx := t.Context()
	principal := auth.Principal{
		TenantID: "tenant",
	}
	claim := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "claim", nil, egress.Policy{
		Mode: "none",
	})
	sandboxID := claim.Result.SandboxID
	if _, err := service.CommandAdmission.Execute(ctx, principal, "pause", workflow.Intent{
		Action:    "pause",
		SandboxID: sandboxID,
	}); err != nil {
		t.Fatal(err)
	}
	paused, err := service.Catalog.OwnedRecord(ctx, principal, sandboxID)
	if err != nil || paused.State != "paused" || paused.SnapshotID == "" {
		t.Fatalf("paused sandbox has state %q, sleep snapshot %q: %v", paused.State, paused.SnapshotID, err)
	}
	checkpoint, err := service.CommandAdmission.Execute(ctx, principal, "checkpoint", workflow.Intent{
		Action:    "checkpoint",
		SandboxID: sandboxID,
	})
	if err != nil || checkpoint.Result.CheckpointID != paused.SnapshotID {
		t.Fatalf("checkpoint = %q, want sleep snapshot %q: %v", checkpoint.Result.CheckpointID, paused.SnapshotID, err)
	}
	if _, err := service.CommandAdmission.Execute(ctx, principal, "unpublish", workflow.Intent{
		Action:       "checkpoint_delete",
		CheckpointID: paused.SnapshotID,
	}); err != nil {
		t.Fatal(err)
	}
	published, _, err := machine.TenantPublication(ctx, service.State.Database(), principal.TenantID, paused.SnapshotID)
	if err != nil || published {
		t.Fatalf("sleep snapshot after checkpoint deletion: published = %v, want false: %v", published, err)
	}
	service = testapp.ReopenCloneService(t, service, service.Options.Backend)
	if _, err := service.CommandAdmission.Execute(ctx, principal, "resume", workflow.Intent{
		Action:    "resume",
		SandboxID: sandboxID,
	}); err != nil {
		t.Fatal(err)
	}
	running, err := service.Dataplane.AdmitData(ctx, principal, sandboxID)
	if err != nil || running.ID != sandboxID || running.State != "running" || running.Instance == "" {
		t.Fatalf("resumed sandbox = %q, state = %q, instance = %q: %v", running.ID, running.State, running.Instance, err)
	}
}
