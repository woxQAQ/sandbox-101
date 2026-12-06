package application

import (
	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/syncutil"
	"github.com/woxQAQ/haven/types"
)

// NodeControl exposes node status inspection and admission draining over the
// shared control-plane admission gate.
type NodeControl struct {
	admission *syncutil.AdmissionGate
}

// Status reports whether node admission is draining.
func (n *NodeControl) Status(principal auth.Principal) (types.NodeStatus, error) {
	if !principal.Root || principal.SandboxID != "" {
		return types.NodeStatus{}, errs.ErrForbidden
	}
	return types.NodeStatus{
		Draining: n.admission.Draining(),
	}, nil
}

// Drain closes admission for new workload claims, forks, builds, and warm refills.
func (n *NodeControl) Drain(principal auth.Principal) error {
	if !principal.Root || principal.SandboxID != "" {
		return errs.ErrForbidden
	}
	n.admission.Drain()
	return nil
}

// InspectState verifies offline SQLite integrity under the exclusive writer lock.
func InspectState(directory string) (types.NodeStatus, error) {
	state, err := OpenStore(directory, false)
	if err != nil {
		return types.NodeStatus{}, err
	}
	return types.NodeStatus{}, state.Close()
}
