package dataplane

import (
	"context"
	"fmt"
	"sync"

	"github.com/woxQAQ/haven/audit"
	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
)

// Audits commits sanitized proxy events to the node-private JSONL audit log
// before credential substitution. The writer owns serialization, rotation and
// fsync; this service keeps the data-plane admission, business mutex and
// shutdown custody.
type Audits struct {
	writer         *audit.Writer
	storeWriteMu   *sync.Mutex
	lifetime       *execution.Lifetime
	manualRecovery bool
}

// NewAudits binds the audit log writer for one Haven process.
func NewAudits(writer *audit.Writer, storeWriteMu *sync.Mutex, lifetime *execution.Lifetime, manualRecovery bool) *Audits {
	return &Audits{
		writer:         writer,
		storeWriteMu:   storeWriteMu,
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
	a.storeWriteMu.Lock()
	defer a.storeWriteMu.Unlock()
	return a.writer.Append(event)
}
