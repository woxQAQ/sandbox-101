package types

import "time"

// NodeStatus reports the node's current admission state and quarantined counts.
type NodeStatus struct {
	Draining             bool `json:"draining"`
	QuarantinedSandboxes int  `json:"quarantined_sandboxes,omitempty"`
	QuarantinedVMs       int  `json:"quarantined_vms,omitempty"`
}

// DrainResult reports the node's draining state after an operator drain request.
type DrainResult struct {
	Draining bool `json:"draining"`
}

// ImageImport selects either a local OCI layout and digest or a named archive.
// Zero MaxBytes/MaxFiles selects importer defaults.
type ImageImport struct {
	Reference       string `json:"reference,omitempty"`
	Archive         string `json:"archive,omitempty"`
	Layout          string `json:"layout"`
	Digest          string `json:"digest"`
	Materialization string `json:"materialization"`
	MaxBytes        int64  `json:"max_bytes"`
	MaxFiles        int64  `json:"max_files"`
}

// ImageInfo describes an imported image available for cold starts and builds.
type ImageInfo struct {
	Digest    string    `json:"digest"`
	Layout    string    `json:"layout"`
	CreatedAt time.Time `json:"created_at"`
}

// GCOptions bounds one collection pass. Budget is encoded as nanoseconds in JSON;
// CLI --gc-budget accepts Go duration syntax. DryRun never modifies state.
type GCOptions struct {
	DryRun bool          `json:"dry_run"`
	Batch  int           `json:"batch"`
	Budget time.Duration `json:"budget"`
}

// GCItem records a candidate and the reason for its disposition.
type GCItem struct {
	Kind         string `json:"kind"`
	CacheBuilder string `json:"cache_builder,omitempty"`
	CacheDiffID  string `json:"cache_diff_id,omitempty"`
	ID           string `json:"id"`
	TenantID     string `json:"tenant_id,omitempty"`
	Reason       string `json:"reason,omitempty"`
}

// GCRoot records a retained control or resource reference.
type GCRoot struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
	Path string `json:"path,omitempty"`
}

// GCReport distinguishes candidates from collected and deferred items.
type GCReport struct {
	DryRun     bool      `json:"dry_run"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	Roots      []GCRoot  `json:"roots"`
	Candidates []GCItem  `json:"candidates"`
	Collected  []GCItem  `json:"collected"`
	Deferred   []GCItem  `json:"deferred"`
	Blocked    bool      `json:"blocked"`
}

// Quarantine operations accepted by ManagementActionQuarantine.
const (
	QuarantineOpList    = "list"
	QuarantineOpInspect = "inspect"
	QuarantineOpPurge   = "purge"
)

// Quarantine object kinds accepted by inspect and purge operations.
const (
	QuarantineKindSandbox = "sandbox"
	QuarantineKindVM      = "vm"
)

// QuarantineOptions selects a local quarantine management operation.
type QuarantineOptions struct {
	Op    string `json:"op"`
	Kind  string `json:"kind,omitempty"`
	ID    string `json:"id,omitempty"`
	Force bool   `json:"force,omitempty"`
}

// QuarantineHostState reports physical host diagnostics for a quarantined VM.
type QuarantineHostState struct {
	DirectoryExists bool     `json:"directory_exists"`
	ProcessAlive    bool     `json:"process_alive"`
	InspectError    string   `json:"inspect_error,omitempty"`
	LivePIDs        []int    `json:"live_pids,omitempty"`
	CgroupScopes    []string `json:"cgroup_scopes,omitempty"`
	NetworkPresent  bool     `json:"network_present"`
	NetworkError    string   `json:"network_error,omitempty"`
}

// QuarantineItem describes one quarantined sandbox or VM object and its held resources.
type QuarantineItem struct {
	Kind              string               `json:"kind"`
	ID                string               `json:"id"`
	State             string               `json:"state"`
	TenantID          string               `json:"tenant_id,omitempty"`
	SandboxID         string               `json:"sandbox_id,omitempty"`
	VMID              string               `json:"vm_id,omitempty"`
	SnapshotID        string               `json:"snapshot_id,omitempty"`
	BackingSnapshotID string               `json:"backing_snapshot_id,omitempty"`
	Purpose           string               `json:"purpose,omitempty"`
	Slot              int                  `json:"slot,omitempty"`
	Directory         string               `json:"directory,omitempty"`
	HostBytes         int64                `json:"host_bytes,omitempty"`
	HostMemoryMiB     int64                `json:"host_memory_mib,omitempty"`
	HostVCPUs         int64                `json:"host_vcpus,omitempty"`
	Reason            string               `json:"reason,omitempty"`
	MetadataError     string               `json:"metadata_error,omitempty"`
	CreatedAt         time.Time            `json:"created_at"`
	Host              *QuarantineHostState `json:"host,omitempty"`
}

// QuarantinePurgeResult summarizes the side effects of purging one quarantined object.
type QuarantinePurgeResult struct {
	Kind                string   `json:"kind"`
	ID                  string   `json:"id"`
	Forced              bool     `json:"forced,omitempty"`
	RemovedVMIDs        []string `json:"removed_vm_ids,omitempty"`
	TerminatedSandboxID string   `json:"terminated_sandbox_id,omitempty"`
	ReleasedBytes       int64    `json:"released_bytes,omitempty"`
	ReleasedMemoryMiB   int64    `json:"released_memory_mib,omitempty"`
	ReleasedVCPUs       int64    `json:"released_vcpus,omitempty"`
}

// QuarantineReport carries the synchronous result of list, inspect, or purge.
type QuarantineReport struct {
	Op     string                 `json:"op"`
	Items  []QuarantineItem       `json:"items,omitempty"`
	Item   *QuarantineItem        `json:"item,omitempty"`
	Purged *QuarantinePurgeResult `json:"purged,omitempty"`
}

// Management actions accepted on the private administration socket.
const (
	ManagementActionImport     = "import"
	ManagementActionGC         = "gc"
	ManagementActionQuarantine = "quarantine"
)

// ManagementRequest is a node-scoped intent authenticated by local peer credentials.
type ManagementRequest struct {
	Action     string             `json:"action"`
	Import     *ImageImport       `json:"import,omitempty"`
	GC         *GCOptions         `json:"gc,omitempty"`
	Quarantine *QuarantineOptions `json:"quarantine,omitempty"`
}

// ManagementResponse carries the synchronous result of a management action.
type ManagementResponse struct {
	Image      *ImageInfo        `json:"image,omitempty"`
	GC         *GCReport         `json:"gc,omitempty"`
	Quarantine *QuarantineReport `json:"quarantine,omitempty"`
}
