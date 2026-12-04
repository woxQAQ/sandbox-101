package application

import (
	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// NodeControl exposes node status inspection and admission draining over the
// shared control-plane admission gate.
type NodeControl struct {
	admission workflow.AdmissionGate
}

// Status reports the store's recovery-review state and whether admission is draining.
func (n *NodeControl) Status(principal authorization.Principal) (types.NodeStatus, error) {
	if !principal.Root || principal.SandboxID != "" {
		return types.NodeStatus{}, errs.ErrForbidden
	}
	return types.NodeStatus{
		RecoveryReviewed: n.admission.ManualRecovery(),
		Draining:         n.admission.Draining(),
	}, nil
}

// Drain closes admission for new workload claims, forks, and warm refills.
func (n *NodeControl) Drain(principal authorization.Principal) error {
	if !principal.Root || principal.SandboxID != "" {
		return errs.ErrForbidden
	}
	n.admission.Drain()
	return nil
}

// InspectState validates offline metadata under the normal exclusive writer lock.
// It never constructs a runtime or dispatches retained workflows.
func InspectState(directory string) (types.NodeStatus, error) {
	state, err := openStore(directory, false)
	if err != nil {
		return types.NodeStatus{}, err
	}
	return types.NodeStatus{
		RecoveryReviewed: state.ManualRecovery(),
	}, state.Close()
}
