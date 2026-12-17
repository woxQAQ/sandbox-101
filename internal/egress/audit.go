package egress

import "time"

// AuditDecision records the fail-closed policy verdict for one outbound request.
type AuditDecision string

const (
	AuditDecisionAllow  AuditDecision = "allow"
	AuditDecisionInject AuditDecision = "inject"
	AuditDecisionDeny   AuditDecision = "deny"
)

// Valid reports whether d is a defined AuditDecision.
func (d AuditDecision) Valid() bool {
	panic("unimplemented")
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
	panic("unimplemented")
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
	Host            string        `json:"host"`
	Port            uint16        `json:"port"`
	Decision        AuditDecision `json:"decision"`
	InjectedHeaders []string      `json:"injected_headers,omitempty"`
	RuleCount       int           `json:"rule_count,omitempty"`
	Reason          string        `json:"reason,omitempty"`
}

// Validate checks required audit fields and decision/protocol enums.
func (r AuditRecord) Validate() error {
	panic("unimplemented")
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
type FileAuditSink struct{}

var _ AuditSink = (*FileAuditSink)(nil)

// OpenFileAuditSink opens or creates the append-only local audit log file.
func OpenFileAuditSink(path string) (*FileAuditSink, error) {
	panic("unimplemented")
}

// WriteSync encodes rec as one JSON line, writes it, and calls Sync on disk.
func (s *FileAuditSink) WriteSync(rec AuditRecord) error {
	panic("unimplemented")
}

// Healthy reports whether the last synchronous audit write succeeded.
func (s *FileAuditSink) Healthy() bool {
	panic("unimplemented")
}

// Close flushes and closes the underlying audit file descriptor.
func (s *FileAuditSink) Close() error {
	panic("unimplemented")
}
