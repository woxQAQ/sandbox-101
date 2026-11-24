package dataplane

import (
	"context"
	"fmt"
	"time"

	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	operation "github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/store"
)

type auditLog interface {
	// AppendAudit persists the encoded audit event before credential injection can proceed.
	AppendAudit(ctx context.Context, event []byte) error
}

// Audits commits sanitized proxy events before credential substitution.
type Audits struct {
	journal        auditLog
	storeWriteMu   execution.Guard
	lifetime       *execution.Lifetime
	manualRecovery bool
}

func NewAudits(state *store.State, storeWriteMu execution.Guard, lifetime *execution.Lifetime) *Audits {
	return &Audits{
		journal:        state,
		storeWriteMu:   storeWriteMu,
		lifetime:       lifetime,
		manualRecovery: state.ManualRecovery(),
	}
}

func (a *Audits) Audit(ctx context.Context, event any) error {
	if a.manualRecovery || !a.lifetime.Begin() {
		return fmt.Errorf("%w: sandbox data admission is closed", errs.ErrConflict)
	}
	defer a.lifetime.End()
	a.storeWriteMu.Lock()
	defer a.storeWriteMu.Unlock()
	body := operation.Encode(struct {
		Time  time.Time `json:"time"`
		Event any       `json:"event"`
	}{time.Now().UTC(), event})
	return a.journal.AppendAudit(ctx, body)
}
