// Package types defines Silo's wire data without host execution dependencies.
package types

import "time"

// Provision sources identify how a sandbox's initial physical VM was produced.
const (
	ProvisionCold  = "cold"  // Fresh VM booted from the OCI/EROFS image.
	ProvisionClone = "clone" // Fresh VM restored from an immutable snapshot via COW.
	ProvisionWarm  = "warm"  // Already-running unbound warm pool VM bound to the tenant.
	ProvisionFork  = "fork"  // Branch produced by the batch Fork clone path.
)

// Policy modes select the sandbox outbound network model.
const (
	PolicyModeNone   = "none"
	PolicyModeProxy  = "proxy"
	PolicyModeDirect = "direct"
)

// Lease expiration actions choose what happens when a running sandbox lease expires.
const (
	OnExpirePause = "pause"
	OnExpireKill  = "kill"
)

// Sandbox states describe the tenant-visible lifecycle of a logical sandbox.
const (
	StateProvisioning = "provisioning"
	StateRunning      = "running"
	StatePaused       = "paused"
	StateFailed       = "failed"
	StateDeleting     = "deleting"
	StateTerminated   = "terminated"
	StateQuarantined  = "quarantined"
)

// Shape fixes the CPU, RAM and writable-disk capacity of a sandbox or build.
// Memory and disk sizes use MiB (1 << 20 bytes).
type Shape struct {
	VCPUs     int   `json:"vcpus" yaml:"vcpus" mapstructure:"vcpus"`
	MemoryMiB int64 `json:"memory_mib" yaml:"memory_mib" mapstructure:"memory_mib"`
	DiskMiB   int64 `json:"disk_mib" yaml:"disk_mib" mapstructure:"disk_mib"`
}

// Policy controls outbound access. Mode is none, proxy or direct.
type Policy struct {
	Mode           string   `json:"mode"`
	AllowedHosts   []string `json:"allowed_hosts,omitempty"`   // Proxy-only host allowlist.
	AllowedCIDRs   []string `json:"allowed_cidrs,omitempty"`   // Canonical IPv4 prefixes for direct mode.
	MaxConnections int      `json:"max_connections,omitempty"` // Direct-mode tracked flow limit.
}

// Tenant defines the admission quotas and bearer credential for one owner.
type Tenant struct {
	ID            string `json:"id"`
	Token         string `json:"token,omitempty"` // Sensitive credential; returned when created or replaced.
	MaxSandboxes  int64  `json:"max_sandboxes"`
	MaxStorageMiB int64  `json:"max_storage_mib"`
}

// CreateTemplateRequest is the request body for POST /v1/templates.
type CreateTemplateRequest struct {
	Image      string `json:"image"`                 // Docker image reference or local OCI manifest digest.
	Shape      Shape  `json:"shape"`                 // Template capacity.
	Warmup     string `json:"warmup,omitempty"`      // Guest command executed before capture.
	TTLSeconds int64  `json:"ttl_seconds,omitempty"` // Optional retention TTL; 0 never expires.
}

// Template is a tenant-owned reusable VM snapshot produced by POST /v1/templates.
type Template struct {
	ID        string     `json:"id"` // tpl-*
	TenantID  string     `json:"tenant_id"`
	Image     string     `json:"image"`
	Shape     Shape      `json:"shape"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	CreatedAt time.Time  `json:"created_at"`
}

// CreateCheckpointRequest is the optional request body for POST /v1/sandboxes/:id/checkpoint.
type CreateCheckpointRequest struct {
	TTLSeconds int64 `json:"ttl_seconds,omitempty"` // Optional retention TTL; 0 never expires.
}

// ClaimSandboxRequest selects an image or template for POST /v1/claim.
type ClaimSandboxRequest struct {
	Image              string            `json:"image,omitempty"`       // Docker image reference or local OCI manifest digest.
	Shape              *Shape            `json:"shape,omitempty"`       // Required with Image, optional exact match with TemplateID.
	TemplateID         string            `json:"template_id,omitempty"` // Mutually exclusive with Image.
	TTLSeconds         int64             `json:"ttl_seconds,omitempty"` // Lease duration in seconds. Zero selects 300s.
	OnExpire           string            `json:"on_expire,omitempty"`   // "kill" (default) or "pause".
	AutoRenew          bool              `json:"auto_renew,omitempty"`  // Renew the lease on data-plane admission.
	Env                map[string]string `json:"env,omitempty"`
	Metadata           map[string]string `json:"metadata,omitempty"`
	Policy             Policy            `json:"policy"`
	CredentialsVersion string            `json:"credentials_version,omitempty"`
}

// ClaimCheckpointRequest sets the new sandbox's lease and runtime settings
// for POST /v1/checkpoints/:id/claim. The path identifies the checkpoint (ckpt-*).
type ClaimCheckpointRequest struct {
	Shape              *Shape            `json:"shape,omitempty"`       // Optional exact match with the checkpoint.
	TTLSeconds         int64             `json:"ttl_seconds,omitempty"` // Lease duration in seconds. Zero selects 300s.
	OnExpire           string            `json:"on_expire,omitempty"`   // "kill" (default) or "pause".
	AutoRenew          bool              `json:"auto_renew,omitempty"`  // Renew the lease on data-plane admission.
	Env                map[string]string `json:"env,omitempty"`
	Metadata           map[string]string `json:"metadata,omitempty"`
	Policy             Policy            `json:"policy"`
	CredentialsVersion string            `json:"credentials_version,omitempty"`
}

// ConfigureSandboxRequest is the request body for POST /v1/sandboxes/:id/configure.
type ConfigureSandboxRequest struct {
	Env                map[string]string `json:"env,omitempty"`
	Policy             Policy            `json:"policy"`
	CredentialsVersion string            `json:"credentials_version,omitempty"`
}

// RenewSandboxRequest is the optional request body for POST /v1/sandboxes/:id/renew.
type RenewSandboxRequest struct {
	TTLSeconds int64 `json:"ttl_seconds,omitempty"` // Lease extension; 0 selects 300s.
}

// ForkRequest is the optional request body for POST /v1/{sandboxes,templates,checkpoints}/:id/fork.
type ForkRequest struct {
	Count              int               `json:"count,omitempty"` // 1-32; 0 selects 1.
	TTLSeconds         int64             `json:"ttl_seconds,omitempty"`
	OnExpire           string            `json:"on_expire,omitempty"`
	AutoRenew          bool              `json:"auto_renew,omitempty"`
	Env                map[string]string `json:"env,omitempty"`
	Metadata           map[string]string `json:"metadata,omitempty"`
	Policy             Policy            `json:"policy"` // Empty inherits source policy when forking a sandbox.
	CredentialsVersion string            `json:"credentials_version,omitempty"`
}

// CredentialInput supplies one host-only secret truth value with its
// authorized injection descriptor.
type CredentialInput struct {
	Value       string   `json:"value"`
	Hosts       []string `json:"hosts"`
	Header      string   `json:"header"`
	Placeholder string   `json:"placeholder,omitempty"`
}

// CredentialsRequest freezes one immutable set of host-only credentials.
type CredentialsRequest struct {
	Credentials map[string]CredentialInput `json:"credentials"`
}

// CredentialsVersion returns the immutable version identifier created for the
// submitted credentials.
type CredentialsVersion struct {
	Version string `json:"version"`
}

// Sandbox is the tenant-visible state of a logical sandbox.
type Sandbox struct {
	ID               string            `json:"id"`
	TenantID         string            `json:"tenant_id"`
	State            string            `json:"state"`
	VMID             string            `json:"vm_id,omitempty"`
	Instance         string            `json:"instance,omitempty"`
	Image            string            `json:"image"`
	ProvisionSource  string            `json:"provision_source,omitempty"`
	Shape            Shape             `json:"shape"`
	Deadline         time.Time         `json:"deadline"`
	PausedUntil      time.Time         `json:"paused_until"`
	TTLSeconds       int64             `json:"ttl_seconds"`
	OnExpire         string            `json:"on_expire"`
	AutoRenew        bool              `json:"auto_renew"`
	Env              map[string]string `json:"-"` // Never included in public JSON.
	Metadata         map[string]string `json:"metadata,omitempty"`
	Policy           Policy            `json:"policy"`
	ConfigRevision   int64             `json:"config_revision"`
	Fenced           bool              `json:"fenced,omitempty"`
	QuarantineReason string            `json:"quarantine_reason,omitempty"`
	Epoch            string            `json:"creation_epoch"`
	LastError        string            `json:"last_error,omitempty"`
	CreatedAt        time.Time         `json:"created_at"`
}

// Checkpoint is a tenant-owned reference to a sandbox's state at capture time.
type Checkpoint struct {
	ID        string     `json:"id"` // ckpt-*
	TenantID  string     `json:"tenant_id"`
	SandboxID string     `json:"sandbox_id"` // Always non-empty.
	Image     string     `json:"image"`
	Shape     Shape      `json:"shape"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	CreatedAt time.Time  `json:"created_at"`
}

// SandboxDelivery is returned synchronously when claiming a sandbox.
type SandboxDelivery struct {
	Sandbox Sandbox `json:"sandbox"`
	Token   string  `json:"token,omitempty"`
}

// ForkDelivery is returned synchronously when forking 1-32 sandboxes.
type ForkDelivery struct {
	Sandboxes []Sandbox         `json:"sandboxes"`
	Tokens    map[string]string `json:"tokens,omitempty"`
}
