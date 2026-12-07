package application

import (
	"context"
	"errors"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/syncutil"
	"github.com/woxQAQ/silo/types"
)

// NodeControl exposes node status inspection and admission draining over the
// shared control-plane admission gate.
type NodeControl struct {
	admission *syncutil.AdmissionGate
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

// InspectState verifies offline SQLite integrity and ready snapshot SHA-256
// checksums under the exclusive writer lock.
func InspectState(directory string) (types.NodeStatus, error) {
	_, err := InspectStateReport(context.Background(), directory)
	return types.NodeStatus{}, err
}

// InspectStateReport runs offline SQLite quick_check, foreign_key_check, and
// full SHA-256 verification of all ready snapshots under the exclusive writer lock.
func InspectStateReport(ctx context.Context, directory string) (int, error) {
	state, err := OpenStore(directory, false)
	if err != nil {
		return 0, err
	}
	var verified int
	if err = state.QuickCheck(ctx); err == nil {
		verified, err = sandbox.VerifyReadySnapshots(ctx, state.Database())
	}
	return verified, errors.Join(err, state.Close())
}
