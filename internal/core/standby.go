package core

import (
	"cmp"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// StandbyTuple identifies a public image and immutable machine shape.
type StandbyTuple struct {
	ImageDigest string
	Shape       types.Shape
}

type StandbyPolicy struct {
	MaxPerTuple int
	TotalMax    int
	IdleTTL     time.Duration
	HeatWindow  time.Duration
}

// StandbyHeatTracker keeps individual demand times so each request ages out
// independently. Ranking uses the full count even after the target saturates.
type StandbyHeatTracker struct {
	mu     sync.Mutex
	policy StandbyPolicy
	clock  func() time.Time
	demand map[StandbyTuple][]time.Time
}

func NewStandbyHeatTracker(policy StandbyPolicy, clock func() time.Time) *StandbyHeatTracker {
	return &StandbyHeatTracker{
		policy: policy,
		clock:  clock,
		demand: make(map[StandbyTuple][]time.Time),
	}
}

func (t *StandbyHeatTracker) recent(tuple StandbyTuple, now time.Time) []time.Time {
	cutoff := now.Add(-t.policy.HeatWindow)
	times := t.demand[tuple]
	for len(times) > 0 && !times[0].After(cutoff) {
		times = times[1:]
	}
	if len(times) == 0 {
		delete(t.demand, tuple)
	} else {
		t.demand[tuple] = times
	}
	return times
}

func (t *StandbyHeatTracker) RecordProvision(tuple StandbyTuple) {
	if tuple.ImageDigest == "" || tuple.Shape.Validate() != nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.clock()
	t.demand[tuple] = append(t.recent(tuple, now), now)
}

func (t *StandbyHeatTracker) DesiredCount(tuple StandbyTuple) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return min(len(t.recent(tuple, t.clock())), t.policy.MaxPerTuple)
}

func (t *StandbyHeatTracker) HotTuples() []StandbyTuple {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.clock()
	var hot []StandbyTuple
	for tuple := range t.demand {
		if len(t.recent(tuple, now)) > 0 && t.policy.MaxPerTuple > 0 {
			hot = append(hot, tuple)
		}
	}
	slices.SortFunc(hot, func(a, b StandbyTuple) int {
		x, y := t.demand[a], t.demand[b]
		return cmp.Or(cmp.Compare(len(y), len(x)), y[len(y)-1].Compare(x[len(x)-1]),
			cmp.Compare(a.ImageDigest, b.ImageDigest), cmp.Compare(a.Shape.VCPUs, b.Shape.VCPUs),
			cmp.Compare(a.Shape.MemoryMiB, b.Shape.MemoryMiB), cmp.Compare(a.Shape.DiskMiB, b.Shape.DiskMiB))
	})
	return hot
}

func (t *StandbyHeatTracker) ForgetImage(imageDigest string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	maps.DeleteFunc(t.demand, func(tuple StandbyTuple, _ []time.Time) bool {
		return tuple.ImageDigest == imageDigest
	})
}

type StandbyManager struct {
	maintenance sync.Mutex
	policy      StandbyPolicy
	heat        *StandbyHeatTracker
	clock       func() time.Time
}

func NewStandbyManager(policy StandbyPolicy, heat *StandbyHeatTracker, clock func() time.Time) *StandbyManager {
	return &StandbyManager{
		policy: policy,
		heat:   heat,
		clock:  clock,
	}
}

func cacheMember(inst store.InstanceRecord) bool {
	return inst.SandboxID == "" && (inst.State == store.InstanceStateStarting || inst.State == store.InstanceStateStandby)
}

// SelectEvictions keeps the newest entries that satisfy both limits. Claimed
// instances never return, so creation order is also the cache's LRU order.
func (m *StandbyManager) SelectEvictions(standby []store.InstanceRecord, draining bool) []store.InstanceRecord {
	ordered := slices.Clone(standby)
	slices.SortFunc(ordered, func(a, b store.InstanceRecord) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.ID, b.ID))
	})
	cutoff := m.clock().Add(-m.policy.IdleTTL)
	counts := make(map[StandbyTuple]int)
	remaining := m.policy.TotalMax
	var evict []store.InstanceRecord
	for _, inst := range slices.Backward(ordered) {
		if !cacheMember(inst) {
			continue
		}
		tuple := StandbyTuple{
			ImageDigest: inst.ImageDigest,
			Shape:       inst.Shape,
		}
		if draining || !inst.CreatedAt.After(cutoff) || remaining <= 0 || counts[tuple] >= m.policy.MaxPerTuple {
			evict = append(evict, inst)
			continue
		}
		counts[tuple]++
		remaining--
	}
	slices.Reverse(evict)
	return evict
}

// PlanReplenish charges starting entries against both limits and skips shapes
// that cannot fit, leaving room for smaller requests later in heat order.
func (m *StandbyManager) PlanReplenish(standby []store.InstanceRecord, rawFree types.Capacity) []StandbyTuple {
	remaining := m.policy.TotalMax
	counts := make(map[StandbyTuple]int)
	for _, inst := range standby {
		if cacheMember(inst) {
			counts[StandbyTuple{
				ImageDigest: inst.ImageDigest,
				Shape:       inst.Shape,
			}]++
			remaining--
		}
	}
	var plan []StandbyTuple
	for _, tuple := range m.heat.HotTuples() {
		if remaining <= 0 {
			break
		}
		charge := shapeCapacity(tuple.Shape)
		missing := min(remaining, m.heat.DesiredCount(tuple)-counts[tuple])
		for range missing {
			if !capacityFits(rawFree, charge) {
				break
			}
			plan = append(plan, tuple)
			rawFree = subCapacity(rawFree, charge)
			remaining--
		}
	}
	return plan
}
