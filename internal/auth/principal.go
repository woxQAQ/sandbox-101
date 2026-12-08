// Package auth resolves bearer tokens into root, tenant, or sandbox
// principals and evaluates principal scope visibility. It owns no database
// schema, workflow state, or tenant administration.
package auth

import (
	"crypto/sha256"
	"encoding/hex"
)

// TokenDigest is the stable SHA-256 hex digest formula for bearer tokens.
// Persistent authorization rows store only this digest; token truth stays in
// node-private credential files or caller possession.
func TokenDigest(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// Principal identifies the authority established by authentication. Root grants
// node-wide scope. A tenant principal is scoped to TenantID, and a nonempty
// SandboxID further restricts that scope to a single sandbox.
type Principal struct {
	TenantID  string
	SandboxID string
	Root      bool
}

// Global reports whether the principal has node-wide administrative scope
// rather than being restricted to a single tenant or sandbox.
func (p Principal) Global() bool {
	return p.Root && p.SandboxID == "" && (p.TenantID == "" || p.TenantID == "root" || p.TenantID == "node-admin")
}

// Visible reports whether the tenant and sandbox fall within the principal's
// scope. Data access also requires lease, settings, and resource checks.
func (p Principal) Visible(tenant, sandbox string) bool {
	return (p.Root || p.TenantID == tenant) && (p.SandboxID == "" || p.SandboxID == sandbox)
}
