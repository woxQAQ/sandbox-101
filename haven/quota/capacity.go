package quota

import (
	"context"

	"github.com/woxQAQ/haven/quota/internal/dbgen"
	"github.com/woxQAQ/haven/store"
)

// HostBound is one conservative host upper bound: disk bytes, memory MiB and
// vCPUs. Zero is a real answer (a cold start owes no copy peak); a caller that
// cannot derive a bound must fail instead of reporting zero.
type HostBound struct {
	Bytes     int64
	MemoryMiB int64
	CPUs      int64
}

// FitsDisk reports whether a new peak fits after the held bytes and safety margin.
// Subtract each charge from the observed free space to avoid summing large bounds.
func (held HostBound) FitsDisk(freeBytes, safetyBytes, needBytes int64) bool {
	return held.Bytes <= freeBytes &&
		safetyBytes <= freeBytes-held.Bytes &&
		needBytes >= 0 &&
		needBytes <= freeBytes-held.Bytes-safetyBytes
}

// HostUsage derives the node host budget from every durable row that still owes
// host space: live VMs, retained generations, publications, image rows, landed
// caches and the unfinished steps that froze a peak. It assigns nothing to a
// new owner, so callers must read it inside the locked admission transaction:
// two admissions that read the same snapshot would otherwise share capacity.
func HostUsage(ctx context.Context, db store.DBTX) (HostBound, error) {
	row, err := dbgen.New(db).HostUsage(ctx)
	return HostBound{
		Bytes:     row.Bytes,
		MemoryMiB: row.MemoryMib,
		CPUs:      row.Vcpus,
	}, err
}

// SetStepHostCharge freezes bound on the uncharged step (operationID, stepKey)
// in the caller's admission transaction. A step that already carries a bound is
// refused, so a resumed admission cannot silently replace the frozen peak.
func SetStepHostCharge(ctx context.Context, db store.DBTX, operationID, stepKey string, bound HostBound) error {
	return store.RequireOne(dbgen.New(db).SetStepHostCharge(ctx, dbgen.SetStepHostChargeParams{
		HostBytes:     bound.Bytes,
		HostMemoryMib: bound.MemoryMiB,
		HostVcpus:     bound.CPUs,
		OperationID:   operationID,
		StepKey:       stepKey,
	}))
}

// ClearStepHostCharge retires the exact frozen peak of a step whose successor
// rows took the responsibility over in the same transaction. A changed amount
// refuses the handoff instead of hiding an unknown effect.
func ClearStepHostCharge(ctx context.Context, db store.DBTX, operationID, stepKey string, bound HostBound) error {
	return store.RequireOne(dbgen.New(db).ClearStepHostCharge(ctx, dbgen.ClearStepHostChargeParams{
		OperationID:   operationID,
		StepKey:       stepKey,
		HostBytes:     bound.Bytes,
		HostMemoryMib: bound.MemoryMiB,
		HostVcpus:     bound.CPUs,
	}))
}

// CountStepHostCharge reports whether the step still carries exactly bound.
// Callers use it where a frozen peak is the proof of the step's responsibility.
func CountStepHostCharge(ctx context.Context, db store.DBTX, operationID, stepKey string, bound HostBound) (int64, error) {
	return dbgen.New(db).CountStepHostCharge(ctx, dbgen.CountStepHostChargeParams{
		OperationID:   operationID,
		StepKey:       stepKey,
		HostBytes:     bound.Bytes,
		HostMemoryMib: bound.MemoryMiB,
		HostVcpus:     bound.CPUs,
	})
}
