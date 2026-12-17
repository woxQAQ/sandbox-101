package core

import (
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// Reservation represents an active Level 4 in-flight capacity hold deducted
// before external physical I/O so concurrent requests cannot oversubscribe the
// node ceiling.
type Reservation struct {
	ID    uint64
	Delta types.Capacity
}

// CapacitySnapshot summarizes current hard node accounting.
// RawFree equals Total minus Committed minus InFlight (clamped at zero), and
// Available equals RawFree plus PreemptibleStandby (the exact value exposed via
// NodeStatus.AvailableCapacity without revealing cache internals).
type CapacitySnapshot struct {
	Total              types.Capacity
	Committed          types.Capacity
	InFlight           types.Capacity
	PreemptibleStandby types.Capacity
	StaticDiskBytes    uint64
	RawFree            types.Capacity
	Available          types.Capacity
}

// CapacityLedger enforces Level 4 hard physical resource accounting across all
// unreleased instances, unremoved images/snapshots, and in-flight reservations.
// Quota returns to the ledger only after physical deletion or released state is
// confirmed and persisted.
type CapacityLedger struct{}

// NewCapacityLedger initializes a CapacityLedger bounded by total.
func NewCapacityLedger(total types.Capacity) *CapacityLedger {
	panic("unimplemented")
}

// SyncFromStore aligns persisted occupancy from store.ComputeCapacityLedger().
func (l *CapacityLedger) SyncFromStore(persisted store.CapacityLedger) {
	panic("unimplemented")
}

// Reserve atomically deducts delta from available hard capacity or returns
// types.ErrCodeExhausted (Retryable) with zero side effects.
func (l *CapacityLedger) Reserve(delta types.Capacity) (*Reservation, error) {
	panic("unimplemented")
}

// Release idempotently releases an active in-flight reservation after pre-effect
// rollback or after committed bytes have been reconciled into persisted totals.
func (l *CapacityLedger) Release(res *Reservation) {
	panic("unimplemented")
}

// CommitAndSync releases res and updates persisted occupancy atomically under
// the ledger lock once a physical operation commits to store.
func (l *CapacityLedger) CommitAndSync(res *Reservation, persisted store.CapacityLedger) {
	panic("unimplemented")
}

// Snapshot computes the current hard accounting and schedulable Available
// capacity (raw free + preemptible standby cache).
func (l *CapacityLedger) Snapshot() CapacitySnapshot {
	panic("unimplemented")
}
