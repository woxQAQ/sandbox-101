package sandbox_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestHavenOperationDeliveryVerifiesCommittedSandboxToken(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixture(t)
	ctx := t.Context()
	owner := auth.Principal{
		TenantID: "tenant",
	}
	claimed := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "delivery-token", nil, types.Policy{
		Mode: "none",
	})
	sandboxID := claimed.Result.SandboxID

	view, err := service.OperationViews.Get(ctx, owner, claimed.ID)
	if err != nil {
		t.Fatal(err)
	}
	token := view.Result.Tokens[sandboxID]
	if token == "" {
		t.Fatalf("OperationViews.Get omitted sandbox token: %+v", view)
	}
	directToken, err := sandbox.DeliverSandboxToken(ctx, service.State.Database(), service.State.Credentials(), owner.TenantID, sandboxID)
	if err != nil || directToken != token {
		t.Fatalf("DeliverSandboxToken returned %q, %v; want %q", directToken, err, token)
	}

	// Replacing or removing the private credential file must trigger manual
	// recovery rather than silently issuing a new token.
	credPath := filepath.Join(service.State.Directory(), "credentials", "sandboxes", sandboxID)
	if err := os.WriteFile(credPath, []byte("tampered-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := service.OperationViews.Get(ctx, owner, claimed.ID); !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatalf("tampered token file returned %v, want ErrManualRecovery", err)
	}
	if err := os.Remove(credPath); err != nil {
		t.Fatal(err)
	}
	if _, err := sandbox.DeliverSandboxToken(ctx, service.State.Database(), service.State.Credentials(), owner.TenantID, sandboxID); !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatalf("missing token file returned %v, want ErrManualRecovery", err)
	}

	// Restore the original token file and verify releasing the sandbox omits
	// tokens on the terminated release view while remaining readable.
	if err := os.WriteFile(credPath, []byte(token), 0o600); err != nil {
		t.Fatal(err)
	}
	released, err := service.CommandAdmission.Execute(ctx, owner, "delivery-release", workflow.Intent{
		Action:    "release",
		SandboxID: sandboxID,
	})
	if err != nil {
		t.Fatal(err)
	}
	releaseView, err := service.OperationViews.Get(ctx, owner, released.ID)
	if err != nil || releaseView.Status != "succeeded" || releaseView.Result.Sandbox == nil ||
		releaseView.Result.Sandbox.State != "terminated" || releaseView.Result.Tokens != nil {
		t.Fatalf("unexpected release operation view: %+v, err=%v", releaseView, err)
	}
}
