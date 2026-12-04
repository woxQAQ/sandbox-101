// Package auth resolves bearer tokens into root, tenant, or sandbox
// principals and evaluates principal scope visibility. It owns no database
// schema, workflow state, or tenant administration.
package auth

// Principal identifies the authority established by authentication. Root grants
// node-wide scope. A tenant principal is scoped to TenantID, and a nonempty
// SandboxID further restricts that scope to a single sandbox.
type Principal struct {
	TenantID  string
	SandboxID string
	Root      bool
}

// Visible reports whether the tenant and sandbox fall within the principal's
// scope. Data access also requires lease, settings, and resource checks.
func (p Principal) Visible(tenant, sandbox string) bool {
	return (p.Root || p.TenantID == tenant) && (p.SandboxID == "" || p.SandboxID == sandbox)
}
