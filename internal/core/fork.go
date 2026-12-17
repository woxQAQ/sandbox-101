package core

import (
	"context"

	"github.com/woxQAQ/silo/types"
)

// ForkSandbox derives an independent child Sandbox (published at Revision=1)
// in one step from a running or paused same-namespace parent without creating
// a persistent Snapshot record or snapshots/ artifact.
//   - Rejects new forks with Unavailable when Draining is enabled, and runs
//     under (namespace, idempotencyKey) coalescing and persisted 3-phase
//     side-effect tracking with a pre-bound child sandbox ID.
//   - Under the parent's Level 2 lock, verifies same-namespace ownership
//     (NotFound across namespaces) and running|paused state with empty
//     PendingOp (Conflict otherwise), then pre-reserves hard capacity for
//     parent.Shape via AcquireCapacityWithPreemption (returning Exhausted with
//     zero side effects without touching the parent if capacity is short).
//   - Child receives a fresh TTLSeconds / ExpiresAt, takes Labels strictly
//     from req.Labels (never cloning parent labels), and inherits Guest,
//     Lifecycle, and Egress (same-namespace SealedBlob AAD=[]byte(namespace))
//     when corresponding request pointers are nil.
//   - Paused parent: stays paused untouched; child clones its writable volume
//     and restores with Resume=false from the parent's internal sleep snapshot.
//   - Running parent: holds new parent admissions (existing streams remain
//     open), quiesces and pauses the parent briefly to save VMM state directly
//     into the child instance's private volume backing directory and clone the
//     frozen writable volume, immediately resumes and unquiesces the parent
//     with zero revision or stream impact, then restores the child with
//     Resume=false.
//   - Binds silo-egress for the child while its vCPUs remain paused before
//     resuming, running guest hygiene activation (ResetIdentity=true,
//     ResetWorkloads=true), committing running (Revision=1), opening the
//     AdmissionGate, and starting liveness monitoring.
func (s *Service) ForkSandbox(ctx context.Context, namespace, idempotencyKey string, req types.ForkSandboxRequest) (types.Sandbox, error) {
	panic("unimplemented")
}
