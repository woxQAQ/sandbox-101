package types

import "time"

// NodeStatus reports the node's current admission state.
type NodeStatus struct {
	Draining bool `json:"draining"`
}

// DrainResult reports the node's draining state after an operator drain request.
type DrainResult struct {
	Draining bool `json:"draining"`
}

// ImageImport selects a local OCI manifest and bounded materialization profile.
// Zero MaxBytes/MaxFiles selects importer defaults.
type ImageImport struct {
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

// Management actions accepted on the private administration socket.
const (
	ManagementActionImport = "import"
	ManagementActionGC     = "gc"
)

// ManagementRequest is a node-scoped intent authenticated by local peer credentials.
type ManagementRequest struct {
	Action string       `json:"action"`
	Import *ImageImport `json:"import,omitempty"`
	GC     *GCOptions   `json:"gc,omitempty"`
}

// ManagementResponse carries the synchronous result of a management action.
type ManagementResponse struct {
	Image *ImageInfo `json:"image,omitempty"`
	GC    *GCReport  `json:"gc,omitempty"`
}
