package sandbox_test

import (
	"testing"

	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
)

// One sandbox holds exactly one active settings document; retired generations
// remain as history without blocking a successor.
func TestHavenSettingsSingleActiveDocument(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixture(t)
	claim := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "claim", nil, egress.Policy{
		Mode: "none",
	})
	sandboxID := claim.Result.SandboxID
	ctx := t.Context()
	var generation string
	if err := service.State.Database().QueryRowContext(ctx, "SELECT settings_generation FROM sandboxes WHERE settings IS NOT NULL AND id=?", sandboxID).Scan(&generation); err != nil {
		t.Fatal(err)
	}
	settings, err := sandbox.LoadSettings(ctx, service.State.Database(), sandboxID)
	if err != nil || settings.Generation != generation {
		t.Fatal("claim settings unreadable", err)
	}
	// The column pair admits exactly one active document; the guarded write
	// must refuse a second one.
	if err := testutil.RequireWrite(service.State.Database().ExecContext(ctx, "UPDATE sandboxes SET settings=?,settings_generation=? WHERE id=? AND settings IS NULL", workflow.Encode(settings), generation, sandboxID)); err == nil {
		t.Fatal("second active settings row accepted")
	}
	if err = testutil.RequireWrite(service.State.Database().ExecContext(ctx, "UPDATE sandboxes SET settings=NULL,settings_generation=NULL WHERE settings IS NOT NULL AND id=?", sandboxID)); err != nil {
		t.Fatal(err)
	}
	if err = testutil.RequireWrite(service.State.Database().ExecContext(ctx, "UPDATE sandboxes SET settings=?,settings_generation=? WHERE id=? AND settings IS NULL", workflow.Encode(settings), generation, sandboxID)); err != nil {
		t.Fatal("retired settings blocked a successor", err)
	}
	// Column storage keeps one active document; the replaced generation stays
	// readable from its frozen activation step history.
	active := 0
	if err = service.State.Database().QueryRowContext(ctx, "SELECT COUNT(*) FROM sandboxes WHERE settings IS NOT NULL AND id=?", sandboxID).Scan(&active); err != nil || active != 1 {
		t.Fatal("active settings missing after retirement round-trip", active, err)
	}
}
