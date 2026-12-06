package sandbox_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestCommandAdmissionEnforcesScopeAndActionVocabulary(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixture(t)
	ctx := t.Context()
	owner := auth.Principal{
		TenantID: "tenant",
	}
	claimed := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "scope-target", nil, types.Policy{
		Mode: "none",
	})
	sandboxPrincipal := auth.Principal{
		TenantID:  "tenant",
		SandboxID: claimed.Result.SandboxID,
	}

	// A sandbox capability may only renew or release its own sandbox.
	for _, forbidden := range []workflow.Intent{
		{
			Action:    "configure",
			SandboxID: claimed.Result.SandboxID,
		},
		{
			Action:    "checkpoint",
			SandboxID: claimed.Result.SandboxID,
		},
		{
			Action:    "renew",
			SandboxID: "other-sandbox",
		},
		{
			Action:    "release",
			SandboxID: "other-sandbox",
		},
	} {
		if _, err := service.CommandAdmission.Submit(ctx, sandboxPrincipal, "forbid-"+forbidden.Action+"-"+forbidden.SandboxID, forbidden); !errors.Is(err, errs.ErrNotFound) {
			t.Fatalf("sandbox capability %+v returned %v, want ErrNotFound", forbidden, err)
		}
	}

	// Unknown actions fail at the admission boundary with ErrInvalid.
	if _, err := service.CommandAdmission.Submit(ctx, owner, "unknown-action", workflow.Intent{
		Action:    "suspend",
		SandboxID: claimed.Result.SandboxID,
	}); !errors.Is(err, errs.ErrInvalid) {
		t.Fatalf("unsupported action returned %v, want ErrInvalid", err)
	}

	// Every action declared submittable by workflow must dispatch past the
	// unsupported-action guard into its concrete admission service.
	for _, action := range workflow.SubmittableActions() {
		_, err := service.CommandAdmission.Submit(ctx, owner, "dispatch-"+action, workflow.Intent{
			Action: action,
		})
		if err != nil && strings.Contains(err.Error(), "unsupported sandbox action") {
			t.Fatalf("declared submittable action %q was not wired in CommandAdmission: %v", action, err)
		}
	}
}
