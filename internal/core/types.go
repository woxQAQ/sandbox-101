// Package core owns Silo's domain state machine, strict lock ordering,
// idempotency side-effect boundaries, hard capacity ledger, admission gate,
// and reconciliation. Only core imports internal/store (enforced by depguard);
// workload and outbound byte streams never traverse core.
package core

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/storage"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// Default capacity reservation, remote pull concurrency, standby cache,
// auto-renew, and maintenance bounds.
const (
	DefaultImageImportReserveBytes        uint64 = 512 << 20
	DefaultMaxConcurrentPulls                    = 4
	DefaultMaxConcurrentPullsPerNamespace        = 2
	DefaultStandbyPreemptTimeout                 = 2 * time.Second
	DefaultStandbyMaxPerTuple                    = 2
	DefaultStandbyTotalMax                       = 8
	DefaultStandbyIdleTTL                        = 10 * time.Minute
	DefaultStandbyHeatWindow                     = 10 * time.Minute
	DefaultAutoRenewThrottle                     = 30 * time.Second
	DefaultMonitorInterval                       = 2 * time.Second
	DefaultStuckReleasingAge                     = time.Minute
	DefaultReleasedRetention                     = 24 * time.Hour
)

// PullConfig controls business admission and concurrency quotas for on-demand
// remote OCI image pulls.
type PullConfig struct {
	AllowCreatePull                bool `json:"allow_create_pull,omitempty"`
	MaxConcurrentPulls             int  `json:"max_concurrent_pulls,omitempty"`
	MaxConcurrentPullsPerNamespace int  `json:"max_concurrent_pulls_per_namespace,omitempty"`
}

// Resolve fills unset concurrency quotas with node defaults and validates
// global vs. per-namespace pull limits.
func (c PullConfig) Resolve() (PullConfig, error) {
	c.MaxConcurrentPulls = cmp.Or(c.MaxConcurrentPulls, DefaultMaxConcurrentPulls)
	c.MaxConcurrentPullsPerNamespace = cmp.Or(c.MaxConcurrentPullsPerNamespace, min(DefaultMaxConcurrentPullsPerNamespace, c.MaxConcurrentPulls))
	if c.MaxConcurrentPullsPerNamespace < 1 || c.MaxConcurrentPullsPerNamespace > c.MaxConcurrentPulls {
		return PullConfig{}, errors.New("invalid registry pull concurrency limits")
	}
	return c, nil
}

// Config wires core's stateless host mechanisms, embedded store, egress IPC
// client, and node physical capacity ceiling. Callers outside internal/core
// supply StorePath so NewService opens and owns the SQLite store internally;
// Store may be supplied directly when injecting an already-open store.
type Config struct {
	HostArch                string
	TotalCapacity           types.Capacity
	Store                   *store.Store
	StorePath               string
	StoreBusyTimeout        time.Duration
	StoreReadPoolSize       int
	Storage                 storage.Manager
	Runtime                 runtime.Manager
	Egress                  EgressClient
	IDGenerator             func(prefix string) (string, error)
	Clock                   func() time.Time
	ImageImportReserveBytes uint64
	Pull                    PullConfig
	PullTimeout             time.Duration
	StandbyPreemptTimeout   time.Duration
	StandbyMaxPerTuple      int
	StandbyTotalMax         int
	StandbyIdleTTL          time.Duration
	StandbyHeatWindow       time.Duration
	AutoRenewThrottle       time.Duration
	MonitorInterval         time.Duration
	StuckReleasingAge       time.Duration
	ReleasedRetention       time.Duration
}

// Validate checks required dependencies, HostArch, and positive TotalCapacity.
func (c Config) Validate() error {
	switch {
	case strings.TrimSpace(c.HostArch) == "":
		return errors.New("missing host architecture")
	case c.TotalCapacity.VCPUs == 0 || c.TotalCapacity.MemoryMiB == 0 || c.TotalCapacity.DiskBytes == 0:
		return errors.New("node capacity must be positive in every dimension")
	case c.Store == nil && strings.TrimSpace(c.StorePath) == "":
		return errors.New("missing store or store path")
	case c.Storage == nil || c.Runtime == nil || c.Egress == nil:
		return errors.New("storage, runtime and egress are required")
	case min(c.StoreReadPoolSize, c.StandbyMaxPerTuple, c.StandbyTotalMax) < 0:
		return errors.New("negative pool size or standby limit")
	case min(c.PullTimeout, c.StoreBusyTimeout, c.StandbyPreemptTimeout, c.StandbyIdleTTL, c.StandbyHeatWindow,
		c.AutoRenewThrottle, c.MonitorInterval, c.StuckReleasingAge, c.ReleasedRetention) < 0:
		return errors.New("negative core duration")
	}
	_, err := c.Pull.Resolve()
	return err
}

func (c *Config) defaults() {
	if c.Clock == nil {
		c.Clock = func() time.Time {
			return time.Now().UTC()
		}
	}
	if c.IDGenerator == nil {
		c.IDGenerator = func(prefix string) (string, error) {
			return prefix + rand.Text(), nil
		}
	}
	c.Pull, _ = c.Pull.Resolve()
	c.PullTimeout = cmp.Or(c.PullTimeout, storage.DefaultRegistryPullTimeout)
	c.ImageImportReserveBytes = cmp.Or(c.ImageImportReserveBytes, DefaultImageImportReserveBytes)
	c.StandbyPreemptTimeout = cmp.Or(c.StandbyPreemptTimeout, DefaultStandbyPreemptTimeout)
	c.StandbyMaxPerTuple = cmp.Or(c.StandbyMaxPerTuple, DefaultStandbyMaxPerTuple)
	c.StandbyTotalMax = cmp.Or(c.StandbyTotalMax, DefaultStandbyTotalMax)
	c.StandbyIdleTTL = cmp.Or(c.StandbyIdleTTL, DefaultStandbyIdleTTL)
	c.StandbyHeatWindow = cmp.Or(c.StandbyHeatWindow, DefaultStandbyHeatWindow)
	c.AutoRenewThrottle = cmp.Or(c.AutoRenewThrottle, DefaultAutoRenewThrottle)
	c.MonitorInterval = cmp.Or(c.MonitorInterval, DefaultMonitorInterval)
	c.StuckReleasingAge = cmp.Or(c.StuckReleasingAge, DefaultStuckReleasingAge)
	c.ReleasedRetention = cmp.Or(c.ReleasedRetention, DefaultReleasedRetention)
}

// WorkloadTicket is the admission grant issued by core so internal/api can
// bridge Workload vsock bytes directly without traffic traversing core.
// Context is canceled synchronously when AdmissionGate.CloseAndSever runs;
// Release must be called when the stream terminates.
type WorkloadTicket struct {
	SandboxID       string
	InstanceID      string
	VsockSocketPath string
	Context         context.Context
	Release         func()
}

// WorkloadAccessRequest carries authenticated workload admission inputs
// verified at the API boundary for OpenSession or OpenPort.
type WorkloadAccessRequest struct {
	Namespace         string
	SandboxID         string
	Action            types.Action
	Port              uint16
	AllowWakeOnAccess bool
	AllowAutoRenew    bool
}

// Validate checks namespace, sandbox identity, and workload action invariants.
func (r WorkloadAccessRequest) Validate() error {
	for _, id := range []string{r.Namespace, r.SandboxID} {
		if id == "" || strings.TrimSpace(id) != id || !utf8.ValidString(id) || strings.ContainsAny(id, "\x00\r\n\t") {
			return types.NewError(types.ErrCodeInvalidInput, "workload.identity", "", nil)
		}
	}
	if (r.Action == types.ActionSessionOpen && r.Port == 0) || (r.Action == types.ActionPortOpen && r.Port != 0) {
		return nil
	}
	return types.NewError(types.ErrCodeInvalidInput, "workload.action", "", nil)
}

// Engine defines Silo's top-level control and admission service contract
// consumed by internal/api and cmd/silo.
type Engine interface {
	// Node administration and static source lifecycle.
	GetNodeStatus(ctx context.Context) (types.NodeStatus, error)
	SetDraining(ctx context.Context, req types.SetDrainingRequest) (types.NodeStatus, error)
	ImportImage(ctx context.Context, req types.ImportImageRequest) (types.Image, error)
	GetImage(ctx context.Context, digest string) (types.Image, error)
	ListImages(ctx context.Context, req types.ListImagesRequest) (types.ListImagesResponse, error)
	DeleteImage(ctx context.Context, req types.DeleteImageRequest) error
	CaptureSnapshot(ctx context.Context, namespace, idempotencyKey string, req types.CaptureSnapshotRequest) (types.Snapshot, error)
	GetSnapshot(ctx context.Context, namespace, snapshotID string) (types.Snapshot, error)
	ListSnapshots(ctx context.Context, namespace string, req types.ListSnapshotsRequest) (types.ListSnapshotsResponse, error)
	DeleteSnapshot(ctx context.Context, namespace, idempotencyKey string, req types.DeleteSnapshotRequest) error
	ReclaimDeletingSources(ctx context.Context) error

	// Sandbox lifecycle and workload admission.
	CreateSandbox(ctx context.Context, namespace, idempotencyKey string, req types.CreateSandboxRequest) (types.Sandbox, error)
	GetSandbox(ctx context.Context, namespace, sandboxID string) (types.Sandbox, error)
	ListSandboxes(ctx context.Context, namespace string, req types.ListSandboxesRequest) (types.ListSandboxesResponse, error)
	RenewSandbox(ctx context.Context, namespace, idempotencyKey string, req types.RenewSandboxRequest) (types.Sandbox, error)
	SetEgress(ctx context.Context, namespace, idempotencyKey string, req types.SetEgressRequest) (types.Sandbox, error)
	PauseSandbox(ctx context.Context, namespace, idempotencyKey string, req types.PauseSandboxRequest) (types.Sandbox, error)
	ResumeSandbox(ctx context.Context, namespace, idempotencyKey string, req types.ResumeSandboxRequest) (types.Sandbox, error)
	DestroySandbox(ctx context.Context, namespace, idempotencyKey string, req types.DestroySandboxRequest) error
	AcquireWorkloadTicket(ctx context.Context, req WorkloadAccessRequest) (*WorkloadTicket, error)

	// Forking, standby maintenance, and reconciliation.
	ForkSandbox(ctx context.Context, namespace, idempotencyKey string, req types.ForkSandboxRequest) (types.Sandbox, error)
	ReconcileStartup(ctx context.Context) error
	RunPeriodicMaintenance(ctx context.Context) error

	Close() error
}
