// Package egress implements Silo's unprivileged vsock egress proxy, host-exact
// credential injection, streaming response scrubbing, post-DNS IP guardrails,
// synchronous fail-closed local audit logging, and local UDS IPC server.
// Only cmd/silo-egress may import this package (enforced by depguard).
package egress

import (
	"context"
	"crypto/tls"
	"io/fs"
	"net"
	"net/netip"
	"time"
)

// Default filesystem permissions, MITM leaf certificate bounds, and scrubbing
// constants for silo-egress.
const (
	DefaultSocketMode              fs.FileMode = 0o660
	DefaultKeyDirMode              fs.FileMode = 0o700
	DefaultLeafCertCacheCap                    = 1024
	DefaultLeafCertTTL                         = 24 * time.Hour
	DefaultMaxPlaceholderBodyBytes int64       = 16 << 20
	DefaultDialTimeout                         = 10 * time.Second
	RedactedMarker                             = "[REDACTED]"
)

// HostResolver resolves destination hostnames to IP addresses prior to
// post-DNS IP guard evaluation.
type HostResolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

// UpstreamDialer opens verified TCP connections directly to validated
// (ip, port) endpoints without re-resolving hostnames.
type UpstreamDialer interface {
	DialContext(ctx context.Context, network, addr string) (net.Conn, error)
}

// Config configures the unprivileged silo-egress process and its proxy/IPC
// server. AllowRoot and AllowLoopbackForTesting default to false (fail-closed)
// and are intended solely for controlled tests.
type Config struct {
	ControlSocketPath       string
	KeyDir                  string
	AuditLogPath            string
	AuditSink               AuditSink
	SocketMode              fs.FileMode
	AllowRoot               bool
	AllowLoopbackForTesting bool
	Resolver                HostResolver
	UpstreamDialer          UpstreamDialer
	UpstreamTLSConfig       *tls.Config
	LeafCertCacheCap        int
	LeafCertTTL             time.Duration
	MaxPlaceholderBodyBytes int64
	LogLevel                string
	LogFormat               string
}

// Validate checks required socket/key/audit paths, permission bits, and
// fail-closed privilege constraints.
func (c Config) Validate() error {
	panic("unimplemented")
}
