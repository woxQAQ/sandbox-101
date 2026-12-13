// Package egress defines the zero-dependency contract vocabulary exchanged
// between Silo's control plane, dataplane, audit sink, and host-side egress
// portal adapters (internal/egress/proxy).
package egress

import (
	"context"
	"time"

	"github.com/woxQAQ/silo/types"
)

// Secret values are never serialized. Hosts are exact names, without wildcards.
// Value is the complete replacement, e.g. "Bearer sk-real".
type Secret struct {
	Value       string   `json:"-"`
	Hosts       []string `json:"hosts"`
	Header      string   `json:"header"`
	Placeholder string   `json:"placeholder,omitempty"`
}

func (Secret) String() string {
	return "egress.Secret{redacted}"
}

func (Secret) GoString() string {
	return "egress.Secret{redacted}"
}

// Binding contains public activation metadata only, never secret material.
type Binding struct {
	SandboxID string `json:"sandbox_id"`
	TenantID  string `json:"tenant_id"`
	Mode      string `json:"mode"`
	VSockPath string `json:"vsock_path"`
	Revision  int64  `json:"revision,omitempty"`
	HTTPPath  string `json:"http_path,omitempty"`
	SOCKSPath string `json:"socks_path,omitempty"`
}

// AuditEvent records one sanitized egress access or credential-injection decision.
type AuditEvent struct {
	Time      time.Time `json:"time"`
	TenantID  string    `json:"tenant_id"`
	SandboxID string    `json:"sandbox_id"`
	Host      string    `json:"host,omitempty"`
	Method    string    `json:"method,omitempty"`
	Action    string    `json:"action"`
	Reason    string    `json:"reason,omitempty"`
}

// DirectPolicy verifies and tears down host-enforced direct network policy
// rules for one sandbox binding.
type DirectPolicy interface {
	// Verify confirms the direct policy is active on the host VM before binding commits.
	Verify(ctx context.Context) error
	// Teardown disables the VM NIC and clears host direct rules when the binding is revoked.
	Teardown() error
}

// BindingTarget identifies the sandbox, tenant and verified vsock endpoint to
// which one policy and its ephemeral credentials will be bound.
type BindingTarget struct {
	SandboxID string
	TenantID  string
	VSockPath string
	Revision  int64
	// Direct supplies the host-side direct policy verifier and teardown handle
	// required when binding a direct-mode policy.
	Direct DirectPolicy
}

// Portal is the full lifecycle contract satisfied by host egress portal adapters.
// Control-plane and dataplane consumers typically depend on narrower local interfaces.
type Portal interface {
	// Bind activates the egress policy and in-memory credentials for target.
	Bind(ctx context.Context, target BindingTarget, policy types.Policy, secrets map[string]Secret) error
	// Binding returns the currently active egress binding metadata for sandboxID, if any.
	Binding(sandboxID string) (Binding, bool)
	// Revoke retires the sandbox's active egress binding idempotently.
	Revoke(sandboxID string) error
	// Close shuts down active portals and releases their host resources.
	Close() error
}
