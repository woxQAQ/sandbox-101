package application

import (
	"context"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/syncx"
	"github.com/woxQAQ/silo/types"
)

// NodeControl exposes node status inspection and admission draining over the
// shared control-plane admission gate.
type NodeControl struct {
	admission *syncx.AdmissionGate
	db        store.DBTX
}

// Status reports whether node admission is draining and any quarantined counts.
func (n *NodeControl) Status(principal auth.Principal) (types.NodeStatus, error) {
	if !principal.Root || principal.SandboxID != "" {
		return types.NodeStatus{}, errs.Fail(auth.ErrForbidden, "node.status")
	}
	status := types.NodeStatus{
		Draining: n.admission.Draining(),
	}
	if n.db != nil {
		sbs, vms, err := sandbox.QuarantineCounts(context.Background(), n.db)
		if err != nil {
			return types.NodeStatus{}, err
		}
		status.QuarantinedSandboxes = sbs
		status.QuarantinedVMs = vms
	}
	return status, nil
}

// Drain closes admission for new workload claims, forks, builds, and warm refills.
func (n *NodeControl) Drain(principal auth.Principal) error {
	if !principal.Root || principal.SandboxID != "" {
		return errs.Fail(auth.ErrForbidden, "node.drain")
	}
	n.admission.Drain()
	return nil
}
