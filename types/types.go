// Package types defines Silo's wire data without host execution dependencies.
package types

import "time"

// Command actions identify the public business intents accepted by Silo.
const (
	ActionClaim            = "claim"
	ActionConfigure        = "configure"
	ActionRenew            = "renew"
	ActionCheckpoint       = "checkpoint"
	ActionCheckpointDelete = "checkpoint_delete"
	ActionDeleteCheckpoint = "delete_checkpoint"
	ActionPause            = "pause"
	ActionResume           = "resume"
	ActionRollback         = "rollback"
	ActionRelease          = "release"
	ActionFork             = "fork"
	ActionBuild            = "build"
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
	VCPUs     int   `json:"vcpus"`
	MemoryMiB int64 `json:"memory_mib"`
	DiskMiB   int64 `json:"disk_mib"`
}

// Policy controls outbound access. Mode is none, proxy or direct.
type Policy struct {
	Mode           string   `json:"mode"`
	AllowedHosts   []string `json:"allowed_hosts,omitempty"`   // Proxy-only host allowlist.
	AllowedCIDRs   []string `json:"allowed_cidrs,omitempty"`   // Canonical IPv4 prefixes for direct mode.
	MaxConnections int      `json:"max_connections,omitempty"` // Direct-mode tracked flow limit.
}

// Injection supplies a host-only credential to matching proxy HTTP requests.
type Injection struct {
	Hosts       []string `json:"hosts"`
	Header      string   `json:"header"`
	Placeholder string   `json:"placeholder,omitempty"` // Harmless replacement exposed to the guest.
}

// Tenant defines the admission quotas and bearer credential for one owner.
type Tenant struct {
	ID            string `json:"id"`
	Token         string `json:"token,omitempty"` // Sensitive credential; returned when created or replaced.
	MaxSandboxes  int64  `json:"max_sandboxes"`
	MaxStorageMiB int64  `json:"max_storage_mib"`
}

// Command is a business intent. Action selects the applicable fields; unused
// fields do not grant authority. Idempotency-Key is optional on mutation routes.
type Command struct {
	Action             string            `json:"action,omitempty"`
	SandboxID          string            `json:"sandbox_id,omitempty"`
	CheckpointID       string            `json:"checkpoint_id,omitempty"`
	Image              string            `json:"image,omitempty"`       // Cold start or build source: published OCI manifest digest.
	Shape              Shape             `json:"shape"`                 // Cold start or build capacity; snapshots carry their own.
	SnapshotID         string            `json:"snapshot_id,omitempty"` // Published snapshot source for clone/restore.
	Warmup             string            `json:"warmup,omitempty"`      // Guest command executed while building a golden snapshot.
	TTLSeconds         int64             `json:"ttl_seconds,omitempty"` // Lease duration for claim/renew (0 selects 300s), or optional snapshot retention for checkpoint/build (0 never expires).
	OnExpire           string            `json:"on_expire,omitempty"`   // pause or kill.
	AutoRenew          bool              `json:"auto_renew,omitempty"`  // Renew on connection admission, not continuously on an open stream.
	LeaseDeadline      time.Time         `json:"lease_deadline"`        // Optional expected deadline guard for expiry release.
	Env                map[string]string `json:"env,omitempty"`         // Guest-visible environment variables.
	Policy             Policy            `json:"policy"`
	Count              int               `json:"count,omitempty"`               // Fork branches: 1-32; zero selects one.
	CredentialsVersion string            `json:"credentials_version,omitempty"` // Immutable host-side credential reference.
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
	SnapshotID       string            `json:"snapshot_id,omitempty"`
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
	Policy           Policy            `json:"policy"`
	ConfigRevision   int64             `json:"config_revision"`
	Fenced           bool              `json:"fenced,omitempty"`
	QuarantineReason string            `json:"quarantine_reason,omitempty"`
	Epoch            string            `json:"creation_epoch"`
	LastError        string            `json:"last_error,omitempty"`
	CreatedAt        time.Time         `json:"created_at"`
}

// Checkpoint is an authorized business binding to a published snapshot.
type Checkpoint struct {
	ID         string     `json:"id"`
	TenantID   string     `json:"tenant_id"`
	SandboxID  string     `json:"sandbox_id,omitempty"`
	SnapshotID string     `json:"snapshot_id"`
	Shape      Shape      `json:"shape"`
	ExpiresAt  *time.Time `json:"expires_at,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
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
