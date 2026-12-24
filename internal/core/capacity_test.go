package core

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

func capacityImage(digest string, size uint64) func(store.Tx) error {
	return func(tx store.Tx) error {
		return tx.CreateImage(store.ImageRecord{
			Image: types.Image{
				Digest:    digest,
				State:     types.ImageStateReady,
				SizeBytes: size,
			},
		})
	}
}

func requireExhausted(t *testing.T, err error) {
	t.Helper()
	if e, ok := types.AsDomainError(err); !ok || e.Code != types.ErrCodeExhausted || e.Recovery() != types.RecoveryRetryable {
		t.Fatalf("expected retryable exhaustion, got %v", err)
	}
}

func TestCapacityRollbackAndStandbyRelease(t *testing.T) {
	st := openTestStore(t)
	ctx := t.Context()
	total := types.Capacity{
		VCPUs:     2,
		MemoryMiB: 512,
		DiskBytes: 4<<20 + 10,
	}
	l := NewCapacityLedger(total)
	res, err := l.Reserve(total)
	if err != nil {
		t.Fatal(err)
	}
	abort := errors.New("abort import")
	err = l.write(ctx, st, res, func(tx store.Tx) error {
		if err := capacityImage("root", 10)(tx); err != nil {
			return err
		}
		return abort
	})
	if !errors.Is(err, abort) || l.Snapshot().InFlight != total {
		t.Fatalf("lost reservation after rollback: %v, %+v", err, l.Snapshot())
	}
	err = l.write(ctx, st, res, func(tx store.Tx) error {
		if err := capacityImage("root", 10)(tx); err != nil {
			return err
		}
		return tx.CreateInstance(store.InstanceRecord{
			ID:          "warm",
			ImageDigest: "root",
			State:       store.InstanceStateStarting,
			CgroupPath:  "/silo/warm",
			Shape: types.Shape{
				VCPUs:     2,
				MemoryMiB: 512,
				DiskMiB:   4,
			},
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	l.Release(res)
	standby := types.Capacity{
		VCPUs:     2,
		MemoryMiB: 512,
		DiskBytes: 4 << 20,
	}
	if s := l.Snapshot(); s.RawFree != (types.Capacity{}) || s.Available != standby || s.StaticDiskBytes != 10 {
		t.Fatalf("standby accounting: %+v", s)
	}
	_, err = l.Reserve(types.Capacity{
		VCPUs: 1,
	})
	requireExhausted(t, err)

	// Restart with smaller limits. Both cleanup commits still exceed disk capacity.
	l = NewCapacityLedger(types.Capacity{
		VCPUs:     1,
		DiskBytes: 5,
	})
	now := time.Now()
	if err := l.write(ctx, st, nil, func(tx store.Tx) error {
		return tx.MarkInstanceReleasing("warm", now)
	}); err != nil {
		t.Fatal(err)
	}
	if s := l.Snapshot(); s.Available != (types.Capacity{}) || s.Committed != total {
		t.Fatalf("premature refund: %+v", s)
	}
	if err := l.write(ctx, st, nil, func(tx store.Tx) error {
		return tx.MarkInstanceReleased("warm", now)
	}); err != nil {
		t.Fatal(err)
	}
	if s := l.Snapshot(); s.RawFree.VCPUs != 1 || s.RawFree.DiskBytes != 0 || s.Committed.DiskBytes != 10 {
		t.Fatalf("release accounting: %+v", s)
	}
}

func TestCapacitySyncPreservesHoldsAndRejectsOverflow(t *testing.T) {
	st := openTestStore(t)
	ctx := t.Context()
	l := NewCapacityLedger(types.Capacity{
		DiskBytes: 10,
	})
	res, err := l.Reserve(types.Capacity{
		DiskBytes: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Non-capacity writes must leave CapacityDirty false and preserve holds.
	var dirty bool
	if err := l.write(ctx, st, nil, func(tx store.Tx) error {
		if err := tx.UpsertNodeState(store.NodeState{
			UpdatedAt: time.Now(),
		}); err != nil {
			return err
		}
		dirty = tx.CapacityDirty()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if dirty || l.Snapshot().InFlight.DiskBytes != 4 {
		t.Fatalf("metadata write marked dirty=%v or altered hold %+v", dirty, l.Snapshot())
	}
	// Forged or already-released reservations must be rejected without losing holds.
	forged := *res
	l.Release(&forged)
	err = l.write(ctx, st, &forged, capacityImage("forged", 1))
	sourceCode(t, err, types.ErrCodeConflict)
	if l.Snapshot().InFlight.DiskBytes != 4 || l.Snapshot().StaticDiskBytes != 0 {
		t.Fatalf("forged write disturbed ledger: %+v", l.Snapshot())
	}
	// A write committing more bytes than reserved must still fit under total.
	if err := l.write(ctx, st, res, capacityImage("big", 11)); err == nil {
		t.Fatal("oversubscribed commit succeeded")
	} else {
		requireExhausted(t, err)
	}
	if err := l.write(ctx, st, res, func(tx store.Tx) error {
		if err := capacityImage("fit", 10)(tx); err != nil {
			return err
		}
		dirty = tx.CapacityDirty()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !dirty || l.Snapshot().InFlight.DiskBytes != 0 || l.Snapshot().StaticDiskBytes != 10 {
		t.Fatalf("capacity write did not sync: dirty=%v snap=%+v", dirty, l.Snapshot())
	}
	// Separate charge deduction must reject overflow at math.MaxUint64.
	free, fits := remainingCapacity(types.Capacity{
		DiskBytes: math.MaxUint64,
	}, store.CapacityLedger{
		ImageDiskBytes:    math.MaxUint64,
		SnapshotDiskBytes: 1,
	}, types.Capacity{})
	if fits || free.DiskBytes != 0 {
		t.Fatalf("overflow treated as valid fit: free=%+v fits=%v", free, fits)
	}
}
