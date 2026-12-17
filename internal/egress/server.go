package egress

import (
	"context"

	"github.com/woxQAQ/silo/protocol"
)

// Service owns silo-egress's in-memory per-instance egress bindings, decrypted
// exact-host secret bundles, per-instance vsock proxy listeners (HTTP 2049 and
// SOCKS5 2050), and active outbound flow registry for surgical SetEgress
// narrowing and RevokeEgress teardown.
type Service struct{}

// NewService validates cfg, loads or creates KeyMaterial in KeyDir, opens the
// synchronous AuditSink, and constructs an unprivileged Service.
func NewService(cfg Config) (*Service, error) {
	panic("unimplemented")
}

// Ping returns readiness, sealing public key, public MITM CA PEM, audit sink
// health, and active instance binding summaries for core startup reconciliation.
func (s *Service) Ping(ctx context.Context) (protocol.EgressPingResponse, error) {
	panic("unimplemented")
}

// BindEgress validates req, decrypts SealedBlob with AAD=[]byte(req.Namespace),
// opens the instance's <socket>_2049 and <socket>_2050 vsock listeners, and
// idempotently registers or smoothly replaces the binding.
func (s *Service) BindEgress(ctx context.Context, req protocol.BindEgressRequest) (protocol.BindEgressResponse, error) {
	panic("unimplemented")
}

// UpdateEgress validates and decrypts the new EgressSpec (zero side effects on
// failure), atomically swaps the in-memory policy table for future requests,
// and severs every live outbound flow whose host is no longer allowed or whose
// host secret rules were removed or modified. Unknown bindings return NotFound.
func (s *Service) UpdateEgress(ctx context.Context, req protocol.UpdateEgressRequest) (protocol.UpdateEgressResponse, error) {
	panic("unimplemented")
}

// RevokeEgress idempotently removes a binding, closes and removes its vsock
// listeners, severs all active outbound flows, and zeroes in-memory plaintext
// credentials for that instance.
func (s *Service) RevokeEgress(ctx context.Context, req protocol.RevokeEgressRequest) (protocol.RevokeEgressResponse, error) {
	panic("unimplemented")
}

// Close shuts down all instance listeners, severs active outbound flows, zeroes
// all in-memory plaintext secrets, and closes the audit sink.
func (s *Service) Close() error {
	panic("unimplemented")
}

// Server serves protocol/egress_ipc.go length-prefixed JSON RPCs over the local
// control Unix domain socket between core and silo-egress.
type Server struct{}

// NewServer creates a local control UDS IPC Server backed by svc.
func NewServer(cfg Config, svc *Service) (*Server, error) {
	panic("unimplemented")
}

// Serve accepts and dispatches local control IPC connections until ctx is
// canceled, then shuts down cleanly.
func (s *Server) Serve(ctx context.Context) error {
	panic("unimplemented")
}

// Close stops accepting IPC connections and removes the control socket.
func (s *Server) Close() error {
	panic("unimplemented")
}

// Run enforces fail-closed non-root execution (unless cfg.AllowRoot is set for
// controlled tests), initializes Service and Server, and serves until ctx
// cancellation.
func Run(ctx context.Context, cfg Config) error {
	panic("unimplemented")
}
