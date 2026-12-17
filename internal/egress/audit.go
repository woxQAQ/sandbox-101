package egress

import (
	"encoding/json"
	"errors"
	"os"
	"regexp"
	"sync"
	"syscall"
	"time"

	"github.com/woxQAQ/silo/types"
)

// AuditDecision records the fail-closed policy verdict for one outbound request.
type AuditDecision string

const (
	AuditDecisionAllow  AuditDecision = "allow"
	AuditDecisionInject AuditDecision = "inject"
	AuditDecisionDeny   AuditDecision = "deny"
)

// Valid reports whether d is a defined AuditDecision.
func (d AuditDecision) Valid() bool {
	return d == AuditDecisionAllow || d == AuditDecisionInject || d == AuditDecisionDeny
}

// AuditProtocol identifies the proxy protocol handling an outbound connection.
type AuditProtocol string

const (
	AuditProtocolHTTP   AuditProtocol = "http"
	AuditProtocolHTTPS  AuditProtocol = "https"
	AuditProtocolSOCKS5 AuditProtocol = "socks5"
)

// Valid reports whether p is a defined AuditProtocol.
func (p AuditProtocol) Valid() bool {
	return p == AuditProtocolHTTP || p == AuditProtocolHTTPS || p == AuditProtocolSOCKS5
}

// AuditRecord is a single-line sanitized JSON audit event persisted
// synchronously before any upstream connection or credential injection occurs.
// It never includes plaintext secrets, substituted placeholder values,
// Authorization/Cookie header values, upstream URL paths/queries, or stack traces.
type AuditRecord struct {
	Timestamp       time.Time     `json:"timestamp"`
	Namespace       string        `json:"namespace"`
	SandboxID       string        `json:"sandbox_id"`
	InstanceID      string        `json:"instance_id"`
	Protocol        AuditProtocol `json:"protocol"`
	Host            string        `json:"host,omitempty"`
	Port            uint16        `json:"port,omitempty"`
	Decision        AuditDecision `json:"decision"`
	InjectedHeaders []string      `json:"injected_headers,omitempty"`
	RuleCount       int           `json:"rule_count,omitempty"`
	Reason          string        `json:"reason,omitempty"`
}

var (
	auditID         = regexp.MustCompile(`^[a-zA-Z0-9_.-]+$`)
	auditReason     = regexp.MustCompile(`^[a-z][a-z0-9]*(_[a-z0-9]+)*$`)
	errInvalidAudit = errors.New("invalid audit record")
)

// Validate rejects free-form diagnostics and header values before encoding.
// A denial can precede successful parsing of the requested authority.
func (r AuditRecord) Validate() error {
	if r.Timestamp.IsZero() || !r.Decision.Valid() || !r.Protocol.Valid() || r.RuleCount < 0 {
		return errInvalidAudit
	}
	if !auditID.MatchString(r.Namespace) || !auditID.MatchString(r.SandboxID) || !auditID.MatchString(r.InstanceID) {
		return errInvalidAudit
	}
	if r.Decision != AuditDecisionDeny && (r.Host == "" || r.Port == 0) {
		return errInvalidAudit
	}
	if r.Host != "" && types.ValidateExactHost(r.Host) != nil {
		return errInvalidAudit
	}
	if r.Reason != "" && !auditReason.MatchString(r.Reason) {
		return errInvalidAudit
	}
	for _, name := range r.InjectedHeaders {
		if err := types.ValidateInjectionHeader(name); err != nil {
			return errInvalidAudit
		}
	}
	return nil
}

// AuditSink synchronously persists sanitized outbound audit records.
// Any WriteSync failure must reject the outbound request (fail-closed).
type AuditSink interface {
	WriteSync(rec AuditRecord) error
	Healthy() bool
	Close() error
}

// FileAuditSink writes newline-delimited JSON audit records to a local host
// file and fsyncs every record before returning.
type FileAuditSink struct {
	mu      sync.Mutex
	file    *os.File
	healthy bool
}

var _ AuditSink = (*FileAuditSink)(nil)

// OpenFileAuditSink opens or creates the append-only local audit log file.
func OpenFileAuditSink(path string) (*FileAuditSink, error) {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0o600)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err == nil && (!info.Mode().IsRegular() || info.Sys().(*syscall.Stat_t).Nlink != 1) {
		err = errors.New("audit log must be a regular file with one link")
	}
	if err == nil {
		err = file.Sync()
	}
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	return &FileAuditSink{
		file:    file,
		healthy: true,
	}, nil
}

// WriteSync encodes rec as one JSON line, writes it, and calls Sync on disk.
func (s *FileAuditSink) WriteSync(rec AuditRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.healthy = false
	if s.file == nil {
		return os.ErrClosed
	}
	if err := rec.Validate(); err != nil {
		return err
	}
	if err := json.NewEncoder(s.file).Encode(rec); err != nil {
		return err
	}
	if err := s.file.Sync(); err != nil {
		return err
	}
	s.healthy = true
	return nil
}

// Healthy reports whether the last synchronous audit write succeeded.
func (s *FileAuditSink) Healthy() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.healthy
}

// Close flushes and closes the underlying audit file descriptor.
func (s *FileAuditSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	file := s.file
	s.file = nil
	s.healthy = false
	return errors.Join(file.Sync(), file.Close())
}
