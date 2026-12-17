package core

import (
	"context"

	"github.com/woxQAQ/silo/types"
)

// Service is the concrete Engine implementation coordinating store, storage,
// runtime, and silo-egress IPC.
type Service struct{}

var _ Engine = (*Service)(nil)

// NewService validates cfg, opens StorePath when cfg.Store is nil, initializes
// lock tables, admission registry, and idempotency coordinator, and
// synchronizes the hard capacity ledger from store.
func NewService(cfg Config) (*Service, error) {
	panic("unimplemented")
}

// GetNodeStatus reports node health, draining state, architecture,
// compatibility fingerprint, egress sealing public key, total capacity, and
// schedulable available capacity (raw free + preemptible standby cache).
func (s *Service) GetNodeStatus(ctx context.Context) (types.NodeStatus, error) {
	panic("unimplemented")
}

// SetDraining toggles node draining mode in store. When enabling Draining,
// standby cache instances are invalidated to releasing so new provisioning and
// imports are rejected with types.ErrCodeUnavailable.
func (s *Service) SetDraining(ctx context.Context, req types.SetDrainingRequest) (types.NodeStatus, error) {
	panic("unimplemented")
}

// ForkSandbox derives a child Sandbox (Revision=1) from a running or paused
// same-namespace parent without persisting a Snapshot.
func (s *Service) ForkSandbox(ctx context.Context, namespace, idempotencyKey string, req types.ForkSandboxRequest) (types.Sandbox, error) {
	panic("unimplemented")
}

// ReconcileStartup sweeps staging artifacts, seals crossed_effect idempotency
// records as OutcomeUnknown, hot-adopts verified running instances, and drives
// stale instances to released before serving traffic.
func (s *Service) ReconcileStartup(ctx context.Context) error {
	panic("unimplemented")
}

// RunPeriodicMaintenance drives lease expiration, releasing-instance teardown
// retries, Standby Cache maintenance, and deleting-source reclamation.
func (s *Service) RunPeriodicMaintenance(ctx context.Context) error {
	panic("unimplemented")
}

// Close stops background liveness monitors, closes all open admission gates,
// and closes any SQLite store opened via Config.StorePath during graceful
// daemon shutdown.
func (s *Service) Close() error {
	panic("unimplemented")
}
