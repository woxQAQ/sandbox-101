package tenant

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// Service manages tenant credentials and admission budgets.
type Service struct {
	database      store.TransactionalDB
	admissionGate *workflow.AdmissionGate
}

type Dependencies struct {
	AdmissionGate *workflow.AdmissionGate
}

func NewService(database store.TransactionalDB, dependencies Dependencies) *Service {
	return &Service{
		database:      database,
		admissionGate: dependencies.AdmissionGate,
	}
}

func (s *Service) PutTenant(ctx context.Context, principal auth.Principal, tenant types.Tenant) (types.Tenant, error) {
	if !principal.Root || principal.SandboxID != "" {
		return types.Tenant{}, errs.ErrForbidden
	}
	if tenant.ID == "" || tenant.Token == "" || tenant.MaxSandboxes < 0 || tenant.MaxStorageMiB < 0 {
		return types.Tenant{}, fmt.Errorf("%w: tenant administration requires token and finite budgets", errs.ErrInvalid)
	}
	if err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		return NewRepository(tx).PutTenant(ctx, tenant.ID, tenant.Token, Limits{
			MaxSandboxes:  tenant.MaxSandboxes,
			MaxStorageMiB: tenant.MaxStorageMiB,
		})
	}); err != nil {
		return types.Tenant{}, err
	}
	tenant.Token = ""
	return tenant, nil
}
