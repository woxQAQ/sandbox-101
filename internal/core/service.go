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

// Close stops background liveness monitors, closes all open admission gates,
// and closes any SQLite store opened via Config.StorePath during graceful
// daemon shutdown.
func (s *Service) Close() error {
	panic("unimplemented")
}
