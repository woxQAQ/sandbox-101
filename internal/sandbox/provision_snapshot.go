package sandbox

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
)

// snapshotAdmission binds preflight material to the proof required to admit a
// new reader. The resource step persists the verified source and its own lease.
type snapshotAdmission struct {
	source    machine.SnapshotSource
	authority snapshotAuthority
	lease     machine.SourceLease
	sandboxID string
}

type snapshotAuthority int

const (
	publicSnapshot snapshotAuthority = iota + 1
	parentSourceLease
	pausedSleepHolder
	trustedResource
)

// PublishedSnapshot requires the tenant's publication to still accept readers.
func PublishedSnapshot(source machine.SnapshotSource) *snapshotAdmission {
	return &snapshotAdmission{
		source:    source,
		authority: publicSnapshot,
	}
}

// LeasedSnapshot requires a parent-held snapshot source lease to remain valid.
func LeasedSnapshot(source machine.SnapshotSource, operationID, stepKey string) *snapshotAdmission {
	return &snapshotAdmission{
		source:    source,
		authority: parentSourceLease,
		lease: machine.SourceLease{
			SnapshotID:  source.Snapshot.ID,
			OperationID: operationID,
			StepKey:     stepKey,
		},
	}
}

func sleepSnapshot(source machine.SnapshotSource, sandboxID string) *snapshotAdmission {
	return &snapshotAdmission{
		source:    source,
		authority: pausedSleepHolder,
		sandboxID: sandboxID,
	}
}

// trustedResourceSnapshot is the tenant-owned capture accepted by the direct
// machine clone and stopped-target restore entry points.
func trustedResourceSnapshot(source machine.SnapshotSource) *snapshotAdmission {
	return &snapshotAdmission{
		source:    source,
		authority: trustedResource,
	}
}

// Verify rechecks the snapshot's authorization and immutable manifest inside tx.
func (s snapshotAdmission) Verify(ctx context.Context, tx *sql.Tx, proofs machine.SnapshotProofs, tenantID string) error {
	id := s.source.Snapshot.ID
	load := proofs.LoadSnapshotSourceForRestoreInTx
	switch s.authority {
	case publicSnapshot:
		load = proofs.LoadPublishedRestoreSourceInTx
	case parentSourceLease:
		if err := machine.VerifySnapshotSourceLease(ctx, tx, s.lease); err != nil {
			return err
		}
	case pausedSleepHolder:
		holder, err := LoadSandbox(ctx, tx, s.sandboxID, tenantID)
		if err != nil {
			return err
		}
		if holder.State != "paused" || holder.SnapshotID != id || holder.VMID != "" || holder.Instance != "" {
			return fmt.Errorf("%w: paused sandbox no longer holds its sleep snapshot", errs.ErrConflict)
		}
	case trustedResource:
		// Capture ownership and compatibility are checked by the loader below.
	default:
		return fmt.Errorf("%w: restore source authority missing", errs.ErrInvalid)
	}
	current, err := load(ctx, tx, tenantID, id)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(current, s.source) {
		return fmt.Errorf("%w: snapshot source changed during preflight", errs.ErrConflict)
	}
	return nil
}
