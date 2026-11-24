package execution

import (
	"fmt"
	"sync"

	"github.com/woxQAQ/haven/internal/errs"
)

// AdmissionGate borrows the existing registration guard and closing state.
// ManualRecovery metadata is immutable for this store lifetime.
type AdmissionGate struct {
	registrationMu sync.Locker
	lifetime       *Lifetime
	manualRecovery bool
}

func NewAdmissionGate(registrationMu sync.Locker, lifetime *Lifetime, manualRecovery bool) AdmissionGate {
	return AdmissionGate{
		registrationMu: registrationMu,
		lifetime:       lifetime,
		manualRecovery: manualRecovery,
	}
}

func (gate AdmissionGate) Check() error {
	gate.registrationMu.Lock()
	defer gate.registrationMu.Unlock()
	if gate.manualRecovery {
		return fmt.Errorf("%w: manual recovery mode does not authorize new effects", errs.ErrManualRecovery)
	}
	if gate.lifetime.Closing() {
		return fmt.Errorf("%w: Haven is closing", errs.ErrConflict)
	}
	return nil
}
