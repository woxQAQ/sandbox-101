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

// standbyTuple identifies a public image and immutable machine shape.
type standbyTuple struct {
	ImageDigest string
	Shape       types.Shape
}

type standbyPolicy struct {
	MaxPerTuple int
	TotalMax    int
	IdleTTL     time.Duration
	HeatWindow  time.Duration
}

// standbyHeatTracker keeps individual demand times so each request ages out
// independently. Ranking uses the full count even after the target saturates.
type standbyHeatTracker struct {
	mu     sync.Mutex
	policy standbyPolicy
	clock  func() time.Time
	demand map[standbyTuple][]time.Time
}

func newStandbyHeatTracker(policy standbyPolicy, clock func() time.Time) *standbyHeatTracker {
	return &standbyHeatTracker{
		policy: policy,
		clock:  clock,
		demand: make(map[standbyTuple][]time.Time),
	}
}

func (t *standbyHeatTracker) recent(tuple standbyTuple, now time.Time) []time.Time {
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

func (t *standbyHeatTracker) recordProvision(tuple standbyTuple) {
	if tuple.ImageDigest == "" || tuple.Shape.Validate() != nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.clock()
	t.demand[tuple] = append(t.recent(tuple, now), now)
}

func (t *standbyHeatTracker) desiredCount(tuple standbyTuple) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return min(len(t.recent(tuple, t.clock())), t.policy.MaxPerTuple)
}

func (t *standbyHeatTracker) hotTuples() []standbyTuple {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.clock()
	var hot []standbyTuple
	for tuple := range t.demand {
		if len(t.recent(tuple, now)) > 0 && t.policy.MaxPerTuple > 0 {
			hot = append(hot, tuple)
		}
	}
	slices.SortFunc(hot, func(a, b standbyTuple) int {
		x, y := t.demand[a], t.demand[b]
		return cmp.Or(cmp.Compare(len(y), len(x)), y[len(y)-1].Compare(x[len(x)-1]),
			cmp.Compare(a.ImageDigest, b.ImageDigest), cmp.Compare(a.Shape.VCPUs, b.Shape.VCPUs),
			cmp.Compare(a.Shape.MemoryMiB, b.Shape.MemoryMiB), cmp.Compare(a.Shape.DiskMiB, b.Shape.DiskMiB))
	})
	return hot
}

func (t *standbyHeatTracker) forgetImage(imageDigest string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	maps.DeleteFunc(t.demand, func(tuple standbyTuple, _ []time.Time) bool {
		return tuple.ImageDigest == imageDigest
	})
}

// standbyCache owns standby policy, demand heat tracking, and maintenance
// serialization without taking over store or runtime lifecycle coordination.
type standbyCache struct {
	policy      standbyPolicy
	heat        *standbyHeatTracker
	clock       func() time.Time
	maintenance sync.Mutex
}

func newStandbyCache(policy standbyPolicy, clock func() time.Time) *standbyCache {
	return &standbyCache{
		policy: policy,
		heat:   newStandbyHeatTracker(policy, clock),
		clock:  clock,
	}
}

func (c *standbyCache) recordProvision(tuple standbyTuple) {
	c.heat.recordProvision(tuple)
}

func (c *standbyCache) forgetImage(imageDigest string) {
	c.heat.forgetImage(imageDigest)
}

func (c *standbyCache) tryMaintain(fn func() error) (bool, error) {
	if !c.maintenance.TryLock() {
		return false, nil
	}
	defer c.maintenance.Unlock()
	return true, fn()
}

func cacheMember(inst store.InstanceRecord) bool {
	return inst.SandboxID == "" && (inst.State == store.InstanceStateStarting || inst.State == store.InstanceStateStandby)
}

// selectEvictions keeps the newest entries that satisfy both limits. Claimed
// instances never return, so creation order is also the cache's LRU order.
func (c *standbyCache) selectEvictions(standby []store.InstanceRecord, draining bool) []store.InstanceRecord {
	ordered := slices.Clone(standby)
	slices.SortFunc(ordered, func(a, b store.InstanceRecord) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.ID, b.ID))
	})
	cutoff := c.clock().Add(-c.policy.IdleTTL)
	counts := make(map[standbyTuple]int)
	remaining := c.policy.TotalMax
	var evict []store.InstanceRecord
	for _, inst := range slices.Backward(ordered) {
		if !cacheMember(inst) {
			continue
		}
		tuple := standbyTuple{
			ImageDigest: inst.ImageDigest,
			Shape:       inst.Shape,
		}
		if draining || !inst.CreatedAt.After(cutoff) || remaining <= 0 || counts[tuple] >= c.policy.MaxPerTuple {
			evict = append(evict, inst)
			continue
		}
		counts[tuple]++
		remaining--
	}
	slices.Reverse(evict)
	return evict
}

// planReplenish charges starting entries against both limits and skips shapes
// that cannot fit, leaving room for smaller requests later in heat order.
func (c *standbyCache) planReplenish(standby []store.InstanceRecord, rawFree types.Capacity) []standbyTuple {
	remaining := c.policy.TotalMax
	counts := make(map[standbyTuple]int)
	for _, inst := range standby {
		if cacheMember(inst) {
			counts[standbyTuple{
				ImageDigest: inst.ImageDigest,
				Shape:       inst.Shape,
			}]++
			remaining--
		}
	}
	var plan []standbyTuple
	for _, tuple := range c.heat.hotTuples() {
		if remaining <= 0 {
			break
		}
		charge := shapeCapacity(tuple.Shape)
		missing := min(remaining, c.heat.desiredCount(tuple)-counts[tuple])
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
