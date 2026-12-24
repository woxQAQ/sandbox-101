package core

import (
	"context"
	"sync"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// Reservation represents an active Level 4 in-flight capacity hold deducted
// before external physical I/O so concurrent requests cannot oversubscribe the
// node ceiling.
type Reservation struct {
	ID uint64
}

// CapacitySnapshot summarizes current hard node accounting.
// Committed includes standby instances and static image and snapshot bytes.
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
type CapacityLedger struct {
	mu        sync.Mutex
	total     types.Capacity
	persisted store.CapacityLedger
	inFlight  types.Capacity
	nextID    uint64
	holds     map[*Reservation]types.Capacity
}

// NewCapacityLedger initializes a CapacityLedger bounded by total.
func NewCapacityLedger(total types.Capacity) *CapacityLedger {
	return &CapacityLedger{
		total: total,
		holds: make(map[*Reservation]types.Capacity),
	}
}

// load initializes persisted occupancy from store.ComputeCapacityLedger().
func (l *CapacityLedger) load(ctx context.Context, st *store.Store) error {
	var persisted store.CapacityLedger
	if err := st.ReadTx(ctx, func(r store.Reader) error {
		var err error
		persisted, err = r.ComputeCapacityLedger()
		return err
	}); err != nil {
		return err
	}
	l.mu.Lock()
	l.persisted = persisted
	l.mu.Unlock()
	return nil
}

// Reserve atomically deducts delta from available hard capacity or returns
// types.ErrCodeExhausted (Retryable) with zero side effects.
func (l *CapacityLedger) Reserve(delta types.Capacity) (*Reservation, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	free, fits := remainingCapacity(l.total, l.persisted, l.inFlight)
	if !fits || !capacityFits(free, delta) {
		return nil, types.NewError(types.ErrCodeExhausted, "capacity.reserve", "", nil)
	}
	l.nextID++
	res := &Reservation{
		ID: l.nextID,
	}
	l.holds[res] = delta
	l.inFlight = addCapacity(l.inFlight, delta)
	return res, nil
}

// Release idempotently releases an active in-flight reservation after pre-effect
// rollback or after committed bytes have been reconciled into persisted totals.
func (l *CapacityLedger) Release(res *Reservation) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.release(res)
}

// Snapshot computes the current hard accounting and schedulable Available
// capacity (raw free + preemptible standby cache).
func (l *CapacityLedger) Snapshot() CapacitySnapshot {
	l.mu.Lock()
	defer l.mu.Unlock()

	p := l.persisted
	static := saturatingAdd(p.ImageDiskBytes, p.SnapshotDiskBytes)
	committed := addCapacity(p.Committed, p.PreemptibleStandby)
	committed.DiskBytes = saturatingAdd(committed.DiskBytes, static)
	free, _ := remainingCapacity(l.total, p, l.inFlight)
	return CapacitySnapshot{
		Total:              l.total,
		Committed:          committed,
		InFlight:           l.inFlight,
		PreemptibleStandby: p.PreemptibleStandby,
		StaticDiskBytes:    static,
		RawFree:            free,
		Available:          addCapacity(free, p.PreemptibleStandby),
	}
}

func (l *CapacityLedger) release(res *Reservation) {
	l.inFlight = subCapacity(l.inFlight, l.holds[res])
	delete(l.holds, res)
}

// write takes the ledger lock before SQLite's writer lock. The callback must
// only use tx. When tx executes any capacity-affecting mutation (or consumes
// res), persisted occupancy is recomputed automatically before commit; pure
// metadata, lease, and idempotency writes skip the aggregation query.
func (l *CapacityLedger) write(ctx context.Context, st *store.Store, res *Reservation, fn func(tx store.Tx) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	delta, active := l.holds[res]
	if res != nil && !active {
		return types.NewError(types.ErrCodeConflict, "capacity.write", "", nil)
	}
	remaining := subCapacity(l.inFlight, delta)
	var persisted store.CapacityLedger
	var synced bool
	err := st.WriteTx(ctx, func(tx store.Tx) error {
		if err := fn(tx); err != nil {
			return err
		}
		if !tx.CapacityDirty() && res == nil {
			return nil
		}
		var err error
		persisted, err = tx.ComputeCapacityLedger()
		if err != nil {
			return err
		}
		synced = true
		if res == nil {
			return nil
		}
		if _, fits := remainingCapacity(l.total, persisted, remaining); !fits {
			return types.NewError(types.ErrCodeExhausted, "capacity.write", "", nil)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if synced {
		l.persisted = persisted
	}
	l.inFlight = remaining
	delete(l.holds, res)
	return nil
}

// Deduct each charge separately so overflow cannot turn an overfull node
// into a valid exact fit, even at the maximum representable limit.
func remainingCapacity(total types.Capacity, p store.CapacityLedger, inFlight types.Capacity) (types.Capacity, bool) {
	fits := true
	for _, charge := range [...]types.Capacity{
		p.Committed,
		p.PreemptibleStandby,
		inFlight,
		{
			DiskBytes: p.ImageDiskBytes,
		},
		{
			DiskBytes: p.SnapshotDiskBytes,
		},
	} {
		fits = fits && capacityFits(total, charge)
		total = subCapacity(total, charge)
	}
	return total, fits
}

func capacityFits(free, charge types.Capacity) bool {
	return charge.VCPUs <= free.VCPUs && charge.MemoryMiB <= free.MemoryMiB && charge.DiskBytes <= free.DiskBytes
}

func subCapacity(a, b types.Capacity) types.Capacity {
	return types.Capacity{
		VCPUs:     a.VCPUs - min(a.VCPUs, b.VCPUs),
		MemoryMiB: a.MemoryMiB - min(a.MemoryMiB, b.MemoryMiB),
		DiskBytes: a.DiskBytes - min(a.DiskBytes, b.DiskBytes),
	}
}

func addCapacity(a, b types.Capacity) types.Capacity {
	return types.Capacity{
		VCPUs:     saturatingAdd(a.VCPUs, b.VCPUs),
		MemoryMiB: saturatingAdd(a.MemoryMiB, b.MemoryMiB),
		DiskBytes: saturatingAdd(a.DiskBytes, b.DiskBytes),
	}
}

func saturatingAdd[T uint32 | uint64](a, b T) T {
	return a + min(b, ^a)
}
