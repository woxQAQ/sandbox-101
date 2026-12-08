// Package gc coordinates synchronous and background tombstone garbage collection
// across VMs, snapshots, images, layer caches, and host-only credential versions.
package gc

import (
	"context"
	"sync"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/image"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/syncutil"
	"github.com/woxQAQ/silo/types"
)

const (
	defaultBatchSize = 64
	maxBatchSize     = 1024
)

// CollectorDependencies wires domain collectors and lifetime gates into Collector.
type CollectorDependencies struct {
	AdmissionGate *syncutil.AdmissionGate
	Lifetime      *syncutil.Lifetime
	Sandbox       *sandbox.Service
	Images        *image.Service
}

// CollectorOptions configures grace periods for host-only credentials.
type CollectorOptions struct {
	CredentialGracePeriod time.Duration
}

// Collector performs synchronous dry-run or mutating garbage collection passes.
type Collector struct {
	mu                    sync.Mutex
	store                 store.Handle
	admissionGate         *syncutil.AdmissionGate
	lifetime              *syncutil.Lifetime
	sandbox               *sandbox.Service
	images                *image.Service
	credentialGracePeriod time.Duration
}

func NewCollector(state *store.State, dependencies CollectorDependencies, options CollectorOptions) *Collector {
	return &Collector{
		store:                 state.Handle(),
		admissionGate:         dependencies.AdmissionGate,
		lifetime:              dependencies.Lifetime,
		sandbox:               dependencies.Sandbox,
		images:                dependencies.Images,
		credentialGracePeriod: options.CredentialGracePeriod,
	}
}

// Collect runs one garbage-collection sweep across deleting VMs, deleting or
// unreferenced snapshots, deleting images, unreferenced layer caches, and
// expired/unreferenced host-only credential versions. DryRun inspects state
// without mutating SQLite or deleting any files.
func (c *Collector) Collect(ctx context.Context, principal auth.Principal, opts types.GCOptions) (types.GCReport, error) {
	if !principal.Root || principal.SandboxID != "" {
		return types.GCReport{}, errs.Fail(auth.ErrForbidden, "gc.collect")
	}
	if err := c.admissionGate.Check(); err != nil {
		return types.GCReport{}, err
	}
	if !c.lifetime.Begin() {
		return types.GCReport{}, errs.Fail(syncutil.ErrClosing, "gc.collect")
	}
	defer c.lifetime.End()

	if opts.Batch < 0 || opts.Batch > maxBatchSize || opts.Budget < 0 {
		return types.GCReport{}, errs.InvalidInput("gc.collect", "gc batch must be 0..1024 and budget nonnegative")
	}
	batch := opts.Batch
	if batch == 0 {
		batch = defaultBatchSize
	}
	if opts.Budget > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, opts.Budget)
		defer cancel()
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now().UTC()
	report := types.GCReport{
		DryRun:     opts.DryRun,
		StartedAt:  now,
		Roots:      []types.GCRoot{},
		Candidates: []types.GCItem{},
		Collected:  []types.GCItem{},
		Deferred:   []types.GCItem{},
	}

	sbResult, err := c.sandbox.Collect(ctx, opts.DryRun, batch)
	if err != nil {
		return report, err
	}
	report.Candidates = append(report.Candidates, sbResult.Candidates...)
	report.Collected = append(report.Collected, sbResult.Collected...)
	report.Deferred = append(report.Deferred, sbResult.Deferred...)

	refs, err := c.sandbox.ActiveReferences(ctx)
	if err != nil {
		return report, err
	}
	for digest := range refs.ImageDigests {
		report.Roots = append(report.Roots, types.GCRoot{
			Kind: "image",
			ID:   digest,
		})
	}

	imgResult, err := c.images.Collect(ctx, opts.DryRun, refs.ImageDigests)
	if err != nil {
		return report, err
	}
	if imgResult.Blocked {
		report.Blocked = true
	}
	report.Candidates = append(report.Candidates, imgResult.Candidates...)
	report.Collected = append(report.Collected, imgResult.Collected...)
	report.Deferred = append(report.Deferred, imgResult.Deferred...)

	if err := c.collectCredentials(ctx, credCollectParams{
		DryRun:     opts.DryRun,
		Now:        now,
		Referenced: refs.CredentialVersions,
	}, &report); err != nil {
		return report, err
	}

	report.FinishedAt = time.Now().UTC()
	return report, nil
}

// RunBackground executes one bounded non-dry-run sweep for periodic maintenance.
func (c *Collector) RunBackground(ctx context.Context) error {
	_, err := c.Collect(ctx, auth.Principal{
		Root: true,
	}, types.GCOptions{
		DryRun: false,
		Batch:  32,
		Budget: 15 * time.Second,
	})
	return err
}
