// Package api implements Silo's dual-listener protocol boundary: remote TCP
// capability-authenticated business routes and local Unix SO_PEERCRED node
// admin routes, plus direct vsock workload stream bridging.
package api

import (
	"context"
	"crypto/ed25519"
	"net"
	"time"

	"github.com/woxQAQ/silo/internal/core"
	"github.com/woxQAQ/silo/types"
)

// Wire headers, upgrade protocol identifier, and request bounds shared across
// Silo HTTP business routes and SDK clients.
const (
	UpgradeProtocol      = "silo-v1"
	HeaderIdempotencyKey = "Idempotency-Key"
	HeaderRequestID      = "X-Request-Id"
	HeaderStreamStatus   = "X-Silo-Stream-Status"
	HeaderPortStatus     = "X-Silo-Port-Status"

	StreamStatusReady = "ready"
	PortStatusReady   = "ready"
	PortStatusRefused = "refused"

	MaxIdempotencyKeyLen       = 256
	MaxRequestBodyBytes  int64 = 1 << 20
)

// BusinessConfig configures the remote TCP HTTP handler enforcing offline
// Ed25519 Capability authentication and direct workload vsock bridging.
type BusinessConfig struct {
	Engine             core.Engine
	Keys               types.CapabilityKeyResolver
	Clock              func() time.Time
	DialVsock          func(ctx context.Context, socketPath string, port uint32) (net.Conn, error)
	RequestIDGenerator func() string
}

// Validate checks required dependencies on BusinessConfig.
func (c BusinessConfig) Validate() error {
	panic("unimplemented")
}

// AdminConfig configures the local Unix domain socket admin handler enforcing
// kernel SO_PEERCRED UID authorization.
type AdminConfig struct {
	Engine             core.Engine
	AllowedUIDs        []uint32
	RequestIDGenerator func() string
}

// Validate checks required dependencies on AdminConfig.
func (c AdminConfig) Validate() error {
	panic("unimplemented")
}

// StaticKeyResolver resolves trusted Ed25519 Capability verification keys from
// an immutable in-memory map keyed by KeyID.
type StaticKeyResolver struct{}

var _ types.CapabilityKeyResolver = (*StaticKeyResolver)(nil)

// NewStaticKeyResolver validates and copies the trusted Ed25519 public key set.
func NewStaticKeyResolver(keys map[string]ed25519.PublicKey) (*StaticKeyResolver, error) {
	panic("unimplemented")
}

// PublicKey returns the Ed25519 public key for keyID when configured.
func (r *StaticKeyResolver) PublicKey(keyID string) (ed25519.PublicKey, bool) {
	panic("unimplemented")
}
