// Package api implements Silo's dual-listener protocol boundary: remote TCP
// capability-authenticated business routes and local Unix SO_PEERCRED node
// admin routes, plus direct vsock workload stream bridging.
package api

import (
	"context"
	"crypto/ed25519"
	"errors"
	"net"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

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
	OnInternalError    func(requestID, pattern string, err error)
}

// Validate checks required dependencies on BusinessConfig.
func (c BusinessConfig) Validate() error {
	if c.Engine == nil || c.Keys == nil {
		return errors.New("business engine and capability keys are required")
	}
	return nil
}

// AdminConfig configures the local Unix domain socket admin handler enforcing
// kernel SO_PEERCRED UID authorization.
type AdminConfig struct {
	Engine             core.Engine
	AllowedUIDs        []uint32
	RequestIDGenerator func() string
	OnInternalError    func(requestID, pattern string, err error)
}

// Validate checks required dependencies on AdminConfig.
func (c AdminConfig) Validate() error {
	if c.Engine == nil {
		return errors.New("admin engine is required")
	}
	return nil
}

// StaticKeyResolver resolves trusted Ed25519 Capability verification keys from
// an immutable in-memory map keyed by KeyID.
type StaticKeyResolver struct {
	keys map[string]ed25519.PublicKey
}

var _ types.CapabilityKeyResolver = (*StaticKeyResolver)(nil)

// NewStaticKeyResolver validates and copies the trusted Ed25519 public key set.
func NewStaticKeyResolver(keys map[string]ed25519.PublicKey) (*StaticKeyResolver, error) {
	if len(keys) == 0 {
		return nil, errors.New("empty capability key set")
	}
	r := &StaticKeyResolver{
		keys: make(map[string]ed25519.PublicKey, len(keys)),
	}
	for id, key := range keys {
		if !validID(id) || len(key) != ed25519.PublicKeySize {
			return nil, errors.New("invalid capability key")
		}
		r.keys[id] = slices.Clone(key)
	}
	return r, nil
}

// PublicKey returns the Ed25519 public key for keyID when configured.
func (r *StaticKeyResolver) PublicKey(keyID string) (ed25519.PublicKey, bool) {
	key, ok := r.keys[keyID]
	return slices.Clone(key), ok
}

func validID(id string) bool {
	return id != "" && strings.TrimSpace(id) == id && utf8.ValidString(id) && strings.IndexFunc(id, unicode.IsControl) < 0
}
