package sandbox_test

import (
	"testing"

	"github.com/woxQAQ/haven/egress"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/sandbox"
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
	if err := service.State.Database().QueryRowContext(ctx, "SELECT generation FROM sandbox_settings WHERE deleted_at IS NULL AND sandbox_id=?", sandboxID).Scan(&generation); err != nil {
		t.Fatal(err)
	}
	settings, err := sandbox.LoadSettings(ctx, service.State.Database(), sandboxID)
	if err != nil || settings.Generation != generation {
		t.Fatal("claim settings unreadable", err)
	}
	if _, err = service.State.Database().ExecContext(ctx, "INSERT INTO sandbox_settings(sandbox_id,generation,settings) VALUES(?,?,?)", sandboxID, generation, operation.Encode(settings)); err == nil {
		t.Fatal("second active settings row accepted")
	}
	if err = testutil.RequireWrite(service.State.Database().ExecContext(ctx, "UPDATE sandbox_settings SET deleted_at=CURRENT_TIMESTAMP WHERE deleted_at IS NULL AND sandbox_id=?", sandboxID)); err != nil {
		t.Fatal(err)
	}
	if err = testutil.RequireWrite(service.State.Database().ExecContext(ctx, "INSERT INTO sandbox_settings(sandbox_id,generation,settings) VALUES(?,?,?)", sandboxID, generation, operation.Encode(settings))); err != nil {
		t.Fatal("retired settings blocked a successor", err)
	}
	var active, history int
	if err = service.State.Database().QueryRowContext(ctx, "SELECT (SELECT COUNT(*) FROM sandbox_settings WHERE deleted_at IS NULL AND sandbox_id=?),(SELECT COUNT(*) FROM sandbox_settings WHERE deleted_at IS NOT NULL AND sandbox_id=?)", sandboxID, sandboxID).Scan(&active, &history); err != nil || active != 1 || history != 1 {
		t.Fatal("settings history not retained", active, history, err)
	}
}
