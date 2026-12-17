package core

import (
	"context"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// StandbyTuple identifies a node-public (ImageDigest, Shape) pair eligible for
// hidden internal Standby Cache pre-warming.
type StandbyTuple struct {
	ImageDigest string
	Shape       types.Shape
}

// StandbyPolicy bounds internal heat-driven standby caching and per-instance
// foreground preemption timeouts. Standby pools and watermarks are strictly
// internal and never exposed in external APIs.
type StandbyPolicy struct {
	MaxPerTuple    int
	TotalMax       int
	IdleTTL        time.Duration
	HeatWindow     time.Duration
	PreemptTimeout time.Duration
}

// StandbyHeatTracker records recent cold-start provisioning heat per public
// (ImageDigest, Shape) tuple to derive dynamic standby targets without static
// user-managed pool declarations.
type StandbyHeatTracker struct{}

// NewStandbyHeatTracker constructs a StandbyHeatTracker governed by policy.
func NewStandbyHeatTracker(policy StandbyPolicy, clock func() time.Time) *StandbyHeatTracker {
	panic("unimplemented")
}

// RecordProvision records one foreground provisioning demand for tuple.
func (t *StandbyHeatTracker) RecordProvision(tuple StandbyTuple) {
	panic("unimplemented")
}

// DesiredCount returns the target standby count for tuple within policy bounds.
func (t *StandbyHeatTracker) DesiredCount(tuple StandbyTuple) int {
	panic("unimplemented")
}

// HotTuples returns tuples with non-zero desired standby counts ordered by
// descending recent provisioning heat.
func (t *StandbyHeatTracker) HotTuples() []StandbyTuple {
	panic("unimplemented")
}

// ForgetImage drops tracked heat for imageDigest when an image is deleted.
func (t *StandbyHeatTracker) ForgetImage(imageDigest string) {
	panic("unimplemented")
}

// StandbyManager evaluates StandbyPolicy and StandbyHeatTracker state to plan
// hidden internal standby evictions and replenishment without exposing pool
// metadata externally. Standby instances hold no sandbox_id, namespace,
// credentials, or egress binding, are paused immediately after guest Control
// Ping readiness, and transfer strictly one-way into Sandbox ownership.
type StandbyManager struct{}

// NewStandbyManager constructs a StandbyManager backed by policy and heat.
func NewStandbyManager(policy StandbyPolicy, heat *StandbyHeatTracker, clock func() time.Time) *StandbyManager {
	panic("unimplemented")
}

// SelectEvictions chooses standby instances to mark releasing because Draining
// is enabled, the instance exceeded IdleTTL, or counts exceed MaxPerTuple /
// TotalMax.
func (m *StandbyManager) SelectEvictions(standby []store.InstanceRecord, draining bool) []store.InstanceRecord {
	panic("unimplemented")
}

// PlanReplenish computes the ordered list of hot public (ImageDigest, Shape)
// tuples to pre-warm given existing standby instances and rawFree capacity.
func (m *StandbyManager) PlanReplenish(standby []store.InstanceRecord, rawFree types.Capacity) []StandbyTuple {
	panic("unimplemented")
}

// AcquireCapacityWithPreemption reserves delta in CapacityLedger. When raw
// free capacity is insufficient and PreemptibleStandby is available, it marks
// evictable starting|standby instances releasing one by one and drives
// TeardownReleasingInstance with per-instance StandbyPreemptTimeout. If a
// standby instance stalls with runtime.ErrReleaseBlocked, it remains releasing
// (continuing to charge hard capacity for background backoff retry) and
// preemption skips immediately to the next standby candidate. Returns
// types.ErrCodeExhausted (Retryable) with zero side effects if capacity
// remains insufficient.
func (s *Service) AcquireCapacityWithPreemption(ctx context.Context, delta types.Capacity) (*Reservation, error) {
	panic("unimplemented")
}

// ReplenishStandbyCache evicts idle or excess standby instances (and drains
// all standby instances when Draining is enabled) and pre-boots paused public
// (ImageDigest, Shape) instances for hot tuples when node headroom permits.
func (s *Service) ReplenishStandbyCache(ctx context.Context) error {
	panic("unimplemented")
}
