package sandbox

import (
	"context"
	"database/sql"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/workflow"
)

// WarmClaimRequest carries the prepared claim credentials and verified golden
// snapshot used to try admitting a sandbox from the warm pool.
type WarmClaimRequest struct {
	Principal auth.Principal
	Key       string
	Admission ClaimAdmission
	Spec      ProvisionSpec
	Restore   machine.SnapshotSource
}

// WarmSandboxAssignment carries the fields committed atomically when a warm
// pool member is assigned to an incoming tenant claim.
type WarmSandboxAssignment struct {
	SandboxID         string
	TenantID          string
	VMID              string
	Instance          string
	SourceOperationID string
	ClaimOperationID  string
	SlotInputHash     string
	Birth             SandboxBirth
	Settings          Settings
	Activation        ActivationInput
}

// WarmPoolCustody provides stateless transactional warm-pool proof and custody
// operations executed inside the caller's SQLite transaction.
type WarmPoolCustody interface {
	// CompleteActivationInTx transfers warm-pool custody when a warm or fallback activation succeeds.
	CompleteActivationInTx(ctx context.Context, tx *sql.Tx, activation ActivationStep) error
	// RetireSupersededInTx retires a warm claim superseded by a sandbox release.
	RetireSupersededInTx(ctx context.Context, tx *sql.Tx, release LifecycleStep) ([]workflow.Transition, error)
	// SlotBudgetInTx resolves the tenant slot budget for a sandbox carrying a warm slot assignment.
	SlotBudgetInTx(ctx context.Context, tx *sql.Tx, record SandboxRecord, source machine.ResourceStep) (tenant.SlotBudget, error)
	// VerifyClaimDestinationInTx verifies a claim-kind slot destination during warm release.
	VerifyClaimDestinationInTx(ctx context.Context, tx *sql.Tx, source machine.ResourceStep) error
	// RetireSelectedPoolInTx finalizes pool retirement inside a warm-release completion transaction.
	RetireSelectedPoolInTx(ctx context.Context, tx *sql.Tx, source machine.ResourceStep) error
	// VMUsers counts unclaimed warm-pool entries still referencing vmID.
	VMUsers(ctx context.Context, db store.DBTX, vmID string) (int64, error)
}

// WarmClaimer admits incoming golden-snapshot claims from the warm pool.
type WarmClaimer interface {
	// TryAdmit attempts to serve a golden-snapshot claim from an unclaimed warm member.
	TryAdmit(ctx context.Context, request WarmClaimRequest) (workflow.State, bool, error)
}

// SupplyAdmitter exposes golden build and warm refill command admission to
// CommandAdmission without importing supply from sandbox.
type SupplyAdmitter interface {
	// AdmitBuild admits a golden snapshot build command.
	AdmitBuild(ctx context.Context, principal auth.Principal, key string, command workflow.Intent) (workflow.State, error)
	// AdmitRefill admits a warm pool refill command.
	AdmitRefill(ctx context.Context, principal auth.Principal, key string, command workflow.Intent) (workflow.State, error)
}

// ReleaseParentAuthority optionally selects a frozen slot destination before
// admission. The boolean distinguishes selection from leaving the source intact.
type ReleaseParentAuthority interface {
	// ReleaseDestination selects the slot handoff authorized by the parent and reports whether one was selected.
	ReleaseDestination(ctx context.Context, tx *sql.Tx, sandbox SandboxRecord, source machine.ResourceStep) (*machine.QuotaDestination, bool, error)
}
