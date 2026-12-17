package core

import (
	"context"
	"time"

	"github.com/woxQAQ/silo/protocol"
)

// EgressClient is the local UDS IPC client seam used by core to control the
// independent unprivileged silo-egress process without importing internal/egress.
type EgressClient interface {
	Ping(ctx context.Context) (protocol.EgressPingResponse, error)
	BindEgress(ctx context.Context, req protocol.BindEgressRequest) (protocol.BindEgressResponse, error)
	UpdateEgress(ctx context.Context, req protocol.UpdateEgressRequest) (protocol.UpdateEgressResponse, error)
	RevokeEgress(ctx context.Context, req protocol.RevokeEgressRequest) (protocol.RevokeEgressResponse, error)
}

// UDSEgressClient talks to silo-egress over a local Unix domain socket using
// protocol/egress_ipc.go length-prefixed JSON framing.
type UDSEgressClient struct{}

var _ EgressClient = (*UDSEgressClient)(nil)

// NewUDSEgressClient constructs a local control IPC client targeting socketPath.
func NewUDSEgressClient(socketPath string, dialTimeout time.Duration) (*UDSEgressClient, error) {
	panic("unimplemented")
}

// Ping queries silo-egress readiness, public sealing key, public CA PEM, audit
// health, and active instance bindings.
func (c *UDSEgressClient) Ping(ctx context.Context) (protocol.EgressPingResponse, error) {
	panic("unimplemented")
}

// BindEgress registers an instance's outbound allowlist, SealedBlob, and vsock
// endpoint in silo-egress prior to opening the Admission Gate.
func (c *UDSEgressClient) BindEgress(ctx context.Context, req protocol.BindEgressRequest) (protocol.BindEgressResponse, error) {
	panic("unimplemented")
}

// UpdateEgress atomically swaps an instance's outbound policy in silo-egress
// memory and severs non-compliant live outbound flows.
func (c *UDSEgressClient) UpdateEgress(ctx context.Context, req protocol.UpdateEgressRequest) (protocol.UpdateEgressResponse, error) {
	panic("unimplemented")
}

// RevokeEgress idempotently removes an instance binding and severs all active
// outbound flows before leaving running state.
func (c *UDSEgressClient) RevokeEgress(ctx context.Context, req protocol.RevokeEgressRequest) (protocol.RevokeEgressResponse, error) {
	panic("unimplemented")
}
