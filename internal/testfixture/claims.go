package testfixture

import (
	"context"
	"testing"
	"time"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/egress"
	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// ColdImage and ColdShape are the fixture image material and capacity every
// claim, build and pool target in tests uses. A claim names them directly;
// there is no template registry to resolve.
const ColdImage = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

// ColdShape is the fixture capacity matching the materialized image.
var ColdShape = types.Shape{
	VCPUs:     1,
	MemoryMiB: 128,
	DiskMiB:   64,
}

// sandboxClaims borrows the App used by both claim admission and its operation
// wait, keeping the test's execution target fixed across those steps.
type SandboxClaims struct {
	App *application.App
}

func (fixture SandboxClaims) Claim(t *testing.T, key string, env map[string]types.EnvVar, policy egress.Policy) workflow.State {
	return fixture.claim(t, key, env, policy)
}

// VersionedClaim accepts an env whose secret entries carry only injection
// descriptors. The truth values are stored as one credential version under
// the tenant, matching the production credential-version flow.
func (fixture SandboxClaims) VersionedClaim(t *testing.T, key string, env map[string]types.EnvVar, values map[string]string, policy egress.Policy) workflow.State {
	version, err := fixture.App.State.Credentials().WriteSecretVersion("tenant", values)
	if err != nil {
		t.Fatal(err)
	}
	return fixture.claim(t, key, env, policy, version)
}

func (fixture SandboxClaims) claim(t *testing.T, key string, env map[string]types.EnvVar, policy egress.Policy, versions ...string) workflow.State {
	service := fixture.App
	t.Helper()
	version := ""
	for _, candidate := range versions {
		version = candidate
	}
	acceptedOperation, err := service.Sandboxes.AdmitClaim(context.Background(), authorization.Principal{
		TenantID: "tenant",
	}, key, workflow.Intent{
		Action:             "claim",
		Image:              ColdImage,
		Shape:              ColdShape,
		TTLSeconds:         60,
		Env:                env,
		Policy:             policy,
		CredentialsVersion: version,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	acceptedOperation, err = service.OperationMonitor.Wait(ctx, authorization.Principal{
		TenantID: "tenant",
	}, acceptedOperation.ID)
	if err != nil {
		reason := service.Workers.State(acceptedOperation.ID).Err
		t.Fatal("sandbox claim failed", acceptedOperation, err, reason)
	}
	return acceptedOperation
}
