package tenant

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/syncutil"
	"github.com/woxQAQ/haven/types"
)

// Service manages tenant credentials and admission budgets.
type Service struct {
	database      store.TransactionalDB
	admissionGate *syncutil.AdmissionGate
}

type Dependencies struct {
	AdmissionGate *syncutil.AdmissionGate
}

func NewService(database store.TransactionalDB, dependencies Dependencies) *Service {
	return &Service{
		database:      database,
		admissionGate: dependencies.AdmissionGate,
	}
}

func (s *Service) PutTenant(ctx context.Context, principal auth.Principal, value types.Tenant) (types.Tenant, error) {
	if !principal.Root || principal.SandboxID != "" {
		return types.Tenant{}, errs.ErrForbidden
	}
	if value.ID == "" || value.Token == "" || value.MaxSandboxes < 0 || value.MaxStorageMiB < 0 {
		return types.Tenant{}, fmt.Errorf("%w: tenant administration requires token and finite budgets", errs.ErrInvalid)
	}
	if err := store.WithWriteTxIf(ctx, s.database, s.admissionGate.Check, func(tx *sql.Tx) error {
		return NewRepository(tx).PutTenant(ctx, value.ID, value.Token, Limits{
			MaxSandboxes:  value.MaxSandboxes,
			MaxStorageMiB: value.MaxStorageMiB,
		})
	}); err != nil {
		return types.Tenant{}, err
	}
	value.Token = ""
	return value, nil
}
