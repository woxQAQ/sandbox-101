package core

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

func TestStandbyHeatAndCapacity(t *testing.T) {
	now := time.Now()
	clock := func() time.Time {
		return now
	}
	policy := StandbyPolicy{
		MaxPerTuple: 2,
		TotalMax:    3,
		HeatWindow:  time.Minute,
	}
	heat := NewStandbyHeatTracker(policy, clock)
	manager := NewStandbyManager(policy, heat, clock)
	small := StandbyTuple{
		ImageDigest: "one",
		Shape: types.Shape{
			VCPUs:     1,
			MemoryMiB: 64,
			DiskMiB:   2,
		},
	}
	large := small
	large.Shape.DiskMiB++
	other := small
	other.ImageDigest = "two"
	heat.RecordProvision(small)
	if heat.DesiredCount(small) != 1 {
		t.Fatal("first demand did not request exactly one spare")
	}
	for range 3 {
		heat.RecordProvision(large)
	}
	now = now.Add(time.Second)
	heat.RecordProvision(small)
	heat.RecordProvision(other)
	if heat.DesiredCount(large) != 2 || !slices.Equal(heat.HotTuples(), []StandbyTuple{large, small, other}) {
		t.Fatal("target saturation lost demand order")
	}
	starting := []store.InstanceRecord{
		{
			State:       store.InstanceStateStarting,
			ImageDigest: large.ImageDigest,
			Shape:       large.Shape,
		},
	}
	free := types.Capacity{
		VCPUs:     4,
		MemoryMiB: 256,
		DiskBytes: 5 << 20,
	}
	if got := manager.PlanReplenish(starting, free); !slices.Equal(got, []StandbyTuple{large, small}) {
		t.Fatalf("plan %v", got)
	}
	free.DiskBytes = (3 << 20) - 1
	if got := manager.PlanReplenish(nil, free); !slices.Equal(got, []StandbyTuple{small}) {
		t.Fatalf("disk-limited plan %v", got)
	}
	now = now.Add(59 * time.Second)
	if heat.DesiredCount(small) != 1 || heat.DesiredCount(large) != 0 {
		t.Fatal("request timestamps did not expire independently")
	}
	heat.RecordProvision(large)
	heat.ForgetImage(small.ImageDigest)
	if !slices.Equal(heat.HotTuples(), []StandbyTuple{other}) {
		t.Fatal("image invalidation crossed digest boundaries or missed a shape")
	}
}

func TestStandbyEvictionOrder(t *testing.T) {
	now := time.Now()
	m := NewStandbyManager(StandbyPolicy{
		MaxPerTuple: 1,
		TotalMax:    2,
		IdleTTL:     time.Minute,
	}, nil, func() time.Time {
		return now
	})
	entry := func(id, digest string, age time.Duration) store.InstanceRecord {
		return store.InstanceRecord{
			ID:          id,
			ImageDigest: digest,
			State:       store.InstanceStateStandby,
			CreatedAt:   now.Add(-age),
		}
	}
	owned := entry("owned", "one", time.Hour)
	owned.State = store.InstanceStateStarting
	owned.SandboxID = "sandbox"
	entries := []store.InstanceRecord{
		entry("new", "one", 0),
		owned,
		entry("expired", "four", time.Minute),
		entry("old", "two", time.Second*3),
		entry("extra", "one", time.Second),
		entry("keep", "three", 2*time.Second),
	}
	got := m.SelectEvictions(entries, false)
	if len(got) != 3 || got[0].ID != "expired" || got[1].ID != "old" || got[2].ID != "extra" {
		t.Fatalf("evictions %v", got)
	}
	if got := m.SelectEvictions(entries, true); len(got) != 5 || got[0].ID != "expired" {
		t.Fatalf("drain %v", got)
	}
	if got := m.SelectEvictions(entries[2:3], false); len(got) != 1 {
		t.Fatal("idle entry survived below both limits")
	}
}

func TestStandbyPreemptionSkipsBlockedAndKeepsCharge(t *testing.T) {
	s, rt, vol := releaseService(t, store.InstanceRecord{
		ID:          "a",
		ImageDigest: "one",
		State:       store.InstanceStateStarting,
	}, store.InstanceRecord{
		ID:          "b",
		ImageDigest: "two",
		State:       store.InstanceStateStandby,
	})
	rt.blocked = "a"
	before := s.ledger.Snapshot()
	_, err := s.AcquireCapacityWithPreemption(t.Context(), types.Capacity{
		VCPUs: before.Total.VCPUs + 1,
	})
	sourceCode(t, err, types.ErrCodeExhausted)
	if len(rt.destroyed) != 0 || s.ledger.Snapshot() != before {
		t.Fatal("impossible request disturbed the cache")
	}
	charge := types.Capacity{
		VCPUs:     1,
		MemoryMiB: 64,
		DiskBytes: 2 << 20,
	}
	res, err := s.AcquireCapacityWithPreemption(t.Context(), charge)
	sourceOK(t, err)
	defer s.ledger.Release(res)
	checkReleaseState(t, s.db, "a", store.InstanceStateReleasing)
	checkReleaseState(t, s.db, "b", store.InstanceStateReleased)
	got := s.ledger.Snapshot()
	if got.Committed != subCapacity(before.Committed, charge) || got.InFlight != charge || got.Available != before.RawFree || !slices.Equal(vol.removed, []string{"b"}) {
		t.Fatalf("blocked charge or volume lost: %+v, removed %v", got, vol.removed)
	}
	_, err = s.AcquireCapacityWithPreemption(t.Context(), charge)
	if e, ok := types.AsDomainError(err); !ok || e.Code != types.ErrCodeExhausted || e.Recovery() != types.RecoveryRetryable {
		t.Fatalf("spent blocked capacity: %v", err)
	}
}

type standbyRuntime struct {
	*lifecycleHost

	onPing func(runtime.InstanceReceipt) error
}

func (h *standbyRuntime) PingControl(ctx context.Context, r runtime.InstanceReceipt) (protocol.ControlPingResponse, error) {
	h.record("ping")
	if h.onPing != nil {
		if err := h.onPing(r); err != nil {
			return protocol.ControlPingResponse{}, err
		}
	}
	return h.lifecycleHost.PingControl(ctx, r)
}

// Simulate a preemption pass that selected this VM before Create took ownership.
func (h *standbyRuntime) VerifyAndAdopt(ctx context.Context, r runtime.InstanceReceipt) (runtime.AdoptResult, error) {
	err := h.service.evictStandby(ctx, store.InstanceRecord{
		ID:    r.InstanceID,
		State: store.InstanceStateStandby,
	})
	return runtime.AdoptResult{
		Receipt: r,
		State:   runtime.VMStatePaused,
	}, err
}

func TestStandbyStaleEvictionCannotDestroyClaim(t *testing.T) {
	s, h, req := newLifecycle(t)
	s.cfg.Runtime = &standbyRuntime{
		lifecycleHost: h,
	}
	s.heat.RecordProvision(StandbyTuple{
		ImageDigest: req.Source.ID,
		Shape:       req.Shape,
	})
	sourceOK(t, s.ReplenishStandbyCache(t.Context()))
	h.expect(t, "prepare", "start", "ping", "pause")
	box, err := s.CreateSandbox(t.Context(), "a", "warm", req)
	sourceOK(t, err)
	h.expect(t, "bind", "resume", "clock", "reseed", "activate")
	ticket := liveTicket(t, s, h, box.ID)
	checkReleaseState(t, s.db, ticket.InstanceID, store.InstanceStateActive)
}

func standbyFixture(t *testing.T) (*Service, *standbyRuntime, StandbyTuple) {
	t.Helper()
	s, h, req := newLifecycle(t)
	vm := &standbyRuntime{
		lifecycleHost: h,
	}
	s.cfg.Runtime = vm
	tuple := StandbyTuple{
		ImageDigest: req.Source.ID,
		Shape:       req.Shape,
	}
	s.heat.RecordProvision(tuple)
	return s, vm, tuple
}

func TestStandbyOnlyWarmsIdleCapacity(t *testing.T) {
	s, h, tuple := standbyFixture(t)
	ctx := t.Context()
	s.foreground.Add(1)
	sourceOK(t, s.ReplenishStandbyCache(ctx))
	s.foreground.Add(-1)
	res, err := s.ledger.Reserve(s.ledger.Snapshot().RawFree)
	sourceOK(t, err)
	sourceOK(t, s.ReplenishStandbyCache(ctx))
	s.ledger.Release(res)
	h.expect(t)
	sourceOK(t, s.ReplenishStandbyCache(ctx))
	sourceOK(t, s.ReplenishStandbyCache(ctx))
	h.expect(t, "prepare", "start", "ping", "pause")
	sourceOK(t, s.db.ReadTx(ctx, func(r store.Reader) error {
		rows, err := r.ListStandbyInstances(tuple.ImageDigest, tuple.Shape)
		if err == nil && (len(rows) != 1 || watchReceipt(rows[0]) == nil) {
			t.Errorf("missing paused receipt: %v", rows)
		}
		return err
	}))
	if got := s.ledger.Snapshot().PreemptibleStandby; got != shapeCapacity(tuple.Shape) {
		t.Fatalf("standby occupancy %+v", got)
	}
	_, err = s.SetDraining(ctx, types.SetDrainingRequest{
		Draining: true,
	})
	sourceOK(t, err)
	sourceOK(t, s.ReplenishStandbyCache(ctx))
	h.expect(t, "destroy", "remove-volume")
}

func TestStandbyInterruptedBoot(t *testing.T) {
	for _, mode := range []string{"cancel", "failure", "preempt"} {
		t.Run(mode, func(t *testing.T) {
			s, h, _ := standbyFixture(t)
			before := s.ledger.Snapshot()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var id string
			h.onPing = func(r runtime.InstanceReceipt) error {
				id = r.InstanceID
				checkReleaseState(t, s.db, id, store.InstanceStateStarting)
				switch mode {
				case "cancel":
					cancel()
				case "failure":
					return errors.New("control unavailable")
				case "preempt":
					s.cfg.StandbyPreemptTimeout = 50 * time.Millisecond
					_, err := s.AcquireCapacityWithPreemption(ctx, before.RawFree)
					sourceCode(t, err, types.ErrCodeExhausted)
					checkReleaseState(t, s.db, id, store.InstanceStateReleasing)
					if s.ledger.Snapshot().RawFree == before.RawFree {
						t.Fatal("preemption destroyed a starting VM during ping")
					}
				}
				return nil
			}
			if err := s.ReplenishStandbyCache(ctx); (err == nil) != (mode == "preempt") {
				t.Fatalf("unexpected result for %s: %v", mode, err)
			}
			checkReleaseState(t, s.db, id, store.InstanceStateReleased)
			if got := s.ledger.Snapshot(); got != before {
				t.Fatalf("leaked charge %+v", got)
			}
		})
	}
}

func TestStandbyRefusedBindingRetiresClaim(t *testing.T) {
	s, h, req := newLifecycle(t)
	s.cfg.Runtime = &standbyRuntime{
		lifecycleHost: h,
	}
	before := s.ledger.Snapshot()
	s.heat.RecordProvision(StandbyTuple{
		ImageDigest: req.Source.ID,
		Shape:       req.Shape,
	})
	sourceOK(t, s.ReplenishStandbyCache(t.Context()))
	h.bindErr = types.NewError(types.ErrCodeInvalidInput, "bind", "", nil)
	_, err := s.CreateSandbox(t.Context(), "a", "warm", req)
	sourceCode(t, err, types.ErrCodeInvalidInput)
	h.expect(t, "prepare", "start", "ping", "pause", "bind", "revoke", "destroy", "remove-volume")
	checkReleaseState(t, s.db, h.binding.InstanceID, store.InstanceStateReleased)
	if before != s.ledger.Snapshot() {
		t.Fatal("failed takeover returned to cache or leaked capacity")
	}
}
