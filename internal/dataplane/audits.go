package dataplane

import (
	"context"
	"fmt"

	"github.com/woxQAQ/haven/internal/audit"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/workflow"
)

// Audits commits sanitized proxy events to the node-private JSONL audit log
// before credential substitution. The writer owns serialization, rotation and
// fsync; Lifetime custody prevents App.Close from closing the audit writer
// while any append is in flight.
type Audits struct {
	writer         *audit.Writer
	lifetime       *workflow.Lifetime
	manualRecovery bool
}

// NewAudits binds the audit log writer for one Haven process.
func NewAudits(writer *audit.Writer, lifetime *workflow.Lifetime, manualRecovery bool) *Audits {
	return &Audits{
		writer:         writer,
		lifetime:       lifetime,
		manualRecovery: manualRecovery,
	}
}

// Audit persists one sanitized event as a single JSON line and returns only
// after the log is synced. Injection callers treat a persistence failure as a
// fixed denial before any credential header changes.
func (a *Audits) Audit(ctx context.Context, event any) error {
	_ = ctx
	if a.manualRecovery || !a.lifetime.Begin() {
		return fmt.Errorf("%w: sandbox data admission is closed", errs.ErrConflict)
	}
	defer a.lifetime.End()
	return a.writer.Append(event)
}
