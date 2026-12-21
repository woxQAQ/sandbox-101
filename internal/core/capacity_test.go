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
	l := NewCapacityLedger(types.Capacity{
		DiskBytes: math.MaxUint64,
	})
	res, err := l.Reserve(types.Capacity{
		DiskBytes: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	l.SyncFromStore(store.CapacityLedger{
		ImageDiskBytes:    math.MaxUint64 - 2,
		SnapshotDiskBytes: 1,
	})
	_, err = l.Reserve(types.Capacity{
		DiskBytes: 1,
	})
	requireExhausted(t, err)
	l.Release(res)
	next, err := l.Reserve(types.Capacity{
		DiskBytes: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	l.Release(res)
	forged := *next
	l.Release(&forged)
	l.CommitAndSync(&forged, store.CapacityLedger{})
	_, err = l.Reserve(types.Capacity{
		DiskBytes: 1,
	})
	requireExhausted(t, err)
	l.CommitAndSync(next, store.CapacityLedger{
		ImageDiskBytes:    math.MaxUint64,
		SnapshotDiskBytes: 1,
	})
	if s := l.Snapshot(); s.InFlight.DiskBytes != 0 || s.RawFree.DiskBytes != 0 {
		t.Fatalf("overflow refunded disk: %+v", s)
	}
}
