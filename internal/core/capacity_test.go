package core

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

func capacityStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(t.Context(), store.Config{
		Path: filepath.Join(t.TempDir(), "node.db"),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Error(err)
		}
	})
	return st
}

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

func TestCapacityConcurrentReservationsAndCommits(t *testing.T) {
	st := capacityStore(t)
	ctx := t.Context()
	const slots = 8
	l := NewCapacityLedger(types.Capacity{
		DiskBytes: 2*slots + 1,
	})
	type result struct {
		res *Reservation
		err error
	}
	results := make(chan result, slots*2)
	start := make(chan struct{})
	for range slots * 2 {
		go func() {
			<-start
			res, err := l.Reserve(types.Capacity{
				DiskBytes: 2,
			})
			results <- result{res, err}
		}()
	}
	close(start)
	var holds []*Reservation
	for range slots * 2 {
		r := <-results
		if r.err != nil {
			requireExhausted(t, r.err)
			continue
		}
		holds = append(holds, r.res)
	}
	if len(holds) != slots {
		t.Fatalf("admitted %d reservations for %d slots", len(holds), slots)
	}

	// Only one import can use the last byte beyond its estimate.
	for _, res := range holds {
		go func() {
			err := l.write(ctx, st, res, capacityImage(fmt.Sprint(res.ID), 3))
			results <- result{res, err}
		}()
	}
	var retry []*Reservation
	for range holds {
		r := <-results
		if r.err != nil {
			requireExhausted(t, r.err)
			retry = append(retry, r.res)
		}
	}
	if s := l.Snapshot(); len(retry) != slots-1 || s.InFlight.DiskBytes != 2*(slots-1) || s.Committed.DiskBytes != 3 {
		t.Fatalf("%d retries, ledger %+v", len(retry), s)
	}
	for _, res := range retry {
		if err := l.write(ctx, st, res, capacityImage(fmt.Sprint(res.ID), 2)); err != nil {
			t.Fatal(err)
		}
	}
	if s := l.Snapshot(); s.Committed != s.Total || s.InFlight != (types.Capacity{}) || s.RawFree.DiskBytes != 0 {
		t.Fatalf("lost or double-charged import: %+v", s)
	}
}

func TestCapacityRollbackAndStandbyRelease(t *testing.T) {
	st := capacityStore(t)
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
