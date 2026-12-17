// Package egress implements Silo's unprivileged vsock egress proxy, host-exact
// credential injection, streaming response scrubbing, post-DNS IP guardrails,
// synchronous fail-closed local audit logging, and local UDS IPC server.
// Only cmd/silo-egress may import this package (enforced by depguard).
package egress

import (
	"context"
	"crypto/tls"
	"errors"
	"io/fs"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"syscall"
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

func (c Config) defaults() Config {
	if c.SocketMode == 0 {
		c.SocketMode = DefaultSocketMode
	}
	if c.Resolver == nil {
		c.Resolver = upstreamResolver
	}
	if c.UpstreamDialer == nil {
		c.UpstreamDialer = &net.Dialer{
			Timeout: DefaultDialTimeout,
		}
	}
	if c.UpstreamTLSConfig == nil {
		c.UpstreamTLSConfig = &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
	}
	if c.LeafCertCacheCap == 0 {
		c.LeafCertCacheCap = DefaultLeafCertCacheCap
	}
	if c.LeafCertTTL == 0 {
		c.LeafCertTTL = DefaultLeafCertTTL
	}
	if c.MaxPlaceholderBodyBytes == 0 {
		c.MaxPlaceholderBodyBytes = DefaultMaxPlaceholderBodyBytes
	}
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}
	if c.LogFormat == "" {
		c.LogFormat = "json"
	}
	return c
}

func validPath(path string) bool {
	return filepath.IsAbs(path) && path != "/" && filepath.Clean(path) == path && !strings.ContainsRune(path, 0)
}

func validateSocket(path string, mode fs.FileMode) error {
	if !validPath(path) || len(path) >= len(syscall.RawSockaddrUnix{}.Path) {
		return errors.New("invalid Unix socket path")
	}
	if mode&^DefaultSocketMode != 0 || mode&0o600 != 0o600 {
		return errors.New("socket mode requires owner read/write and at most group read/write")
	}
	return nil
}

// Validate checks required socket/key/audit paths, permission bits, and
// fail-closed privilege constraints.
func (c Config) Validate() error {
	if !c.AllowRoot && (os.Geteuid() == 0 || os.Getuid() == 0) {
		return errors.New("silo-egress requires an unprivileged user")
	}
	c = c.defaults()
	if err := validateSocket(c.ControlSocketPath, c.SocketMode); err != nil {
		return err
	}
	if !validPath(c.KeyDir) || c.KeyDir == c.ControlSocketPath {
		return errors.New("invalid key directory")
	}
	if c.AuditSink == nil || c.AuditLogPath != "" {
		if !validPath(c.AuditLogPath) || c.AuditLogPath == c.ControlSocketPath || c.AuditLogPath == c.KeyDir || c.AuditLogPath == filepath.Join(c.KeyDir, keyFile) {
			return errors.New("invalid audit log path")
		}
	}
	if c.LeafCertCacheCap < 0 || c.LeafCertTTL < 0 || c.MaxPlaceholderBodyBytes < 0 {
		return errors.New("egress limits must be positive")
	}
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		return errors.New("invalid log level")
	}
	if c.LogFormat != "json" && c.LogFormat != "text" {
		return errors.New("invalid log format")
	}
	return nil
}
