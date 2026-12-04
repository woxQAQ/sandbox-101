package authorization

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/types"
)

// AdmissionChecker verifies that control-plane writes are currently permitted.
type AdmissionChecker interface {
	// Check rejects new durable effects when the daemon is closing or in manual recovery.
	Check() error
}

// Tenants manages credentials and admission budgets.
type Tenants struct {
	database      store.TransactionalDB
	admissionGate AdmissionChecker
}

type TenantDependencies struct {
	AdmissionGate AdmissionChecker
}

func NewTenants(database store.TransactionalDB, dependencies TenantDependencies) *Tenants {
	return &Tenants{
		database:      database,
		admissionGate: dependencies.AdmissionGate,
	}
}

func (t *Tenants) PutTenant(ctx context.Context, principal Principal, tenant types.Tenant) (types.Tenant, error) {
	if !principal.Root || principal.SandboxID != "" {
		return types.Tenant{}, errs.ErrForbidden
	}
	if tenant.ID == "" || tenant.Token == "" || tenant.MaxSandboxes < 0 || tenant.MaxStorageMiB < 0 {
		return types.Tenant{}, fmt.Errorf("%w: tenant administration requires token and finite budgets", errs.ErrInvalid)
	}
	var check func() error
	if t.admissionGate != nil {
		check = t.admissionGate.Check
	}
	if err := store.WithWriteTxIf(ctx, t.database, check, func(tx *sql.Tx) error {
		return New(tx).PutTenant(ctx, tenant.ID, tenant.Token, Limits{
			MaxSandboxes:  tenant.MaxSandboxes,
			MaxStorageMiB: tenant.MaxStorageMiB,
		})
	}); err != nil {
		return types.Tenant{}, err
	}
	tenant.Token = ""
	return tenant, nil
}
