package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host/guest"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/types"
)

// Subject identifies one running sandbox for background binding reconciliation.
type Subject struct {
	ID       string
	TenantID string
}

// Catalog provides read-only scoped views of sandboxes, checkpoints, and
// running VM metadata for API handlers and the dataplane.
type Catalog struct {
	db        store.TransactionalDB
	dataDir   string
	snapshots *snapshot.Store
}

func NewCatalog(state store.Handle) *Catalog {
	return &Catalog{
		db:        state.Database,
		dataDir:   state.DataDir,
		snapshots: state.Snapshots,
	}
}

func (c *Catalog) List(ctx context.Context, principal auth.Principal) ([]types.Sandbox, error) {
	if principal.SandboxID != "" {
		sb, err := c.Get(ctx, principal, principal.SandboxID)
		if err != nil {
			return nil, err
		}
		return []types.Sandbox{sb}, nil
	}
	q := dbgen.New(c.db)
	var rows []dbgen.Sandbox
	var err error
	if principal.Global() {
		rows, err = q.ListSandboxes(ctx)
	} else {
		rows, err = q.ListTenantSandboxes(ctx, principal.TenantID)
	}
	if err != nil {
		return nil, err
	}
	out := make([]types.Sandbox, 0, len(rows))
	for _, row := range rows {
		view, err := c.projectSandbox(ctx, q, row)
		if err != nil {
			return nil, err
		}
		out = append(out, view)
	}
	return out, nil
}

func (c *Catalog) Get(ctx context.Context, principal auth.Principal, id string) (types.Sandbox, error) {
	q := dbgen.New(c.db)
	row, err := q.GetSandbox(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return types.Sandbox{}, errs.Fail(ErrNotFound, "sandbox.catalog.get", slog.String("sandbox", id))
	}
	if err != nil {
		return types.Sandbox{}, err
	}
	if err := authorizeSandbox(principal, row.ID, row.TenantID); err != nil {
		return types.Sandbox{}, err
	}
	return c.projectSandbox(ctx, q, row)
}

// Checkpoints lists the tenant-visible published checkpoints. System goldens
// and tenant templates never appear here.
func (c *Catalog) Checkpoints(ctx context.Context, principal auth.Principal) ([]types.Checkpoint, error) {
	if principal.SandboxID != "" {
		return nil, errs.Fail(auth.ErrForbidden, "sandbox.catalog.checkpoints")
	}
	q := dbgen.New(c.db)
	var rows []dbgen.Snapshot
	var err error
	if principal.Global() {
		rows, err = q.ListCheckpoints(ctx)
	} else {
		rows, err = q.ListTenantCheckpoints(ctx, principal.TenantID)
	}
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	out := make([]types.Checkpoint, 0, len(rows))
	for _, row := range rows {
		if isSnapshotExpired(row, now) {
			continue
		}
		manifest, err := c.snapshots.LoadManifest(row.ID, row.ManifestSha256)
		if err != nil {
			return nil, err
		}
		out = append(out, projectCheckpoint(row, manifest))
	}
	return out, nil
}

// GetCheckpoint returns one tenant-visible published checkpoint. Cross-kind,
// cross-tenant, deleted, and expired IDs all collapse to not-found.
func (c *Catalog) GetCheckpoint(ctx context.Context, principal auth.Principal, id string) (types.Checkpoint, error) {
	if principal.SandboxID != "" {
		return types.Checkpoint{}, errs.Fail(auth.ErrForbidden, "sandbox.catalog.get_checkpoint")
	}
	row, err := dbgen.New(c.db).GetSnapshot(ctx, id)
	if err != nil || !publishedSnapshotVisible(principal, row, snapshot.KindNameCheckpoint, time.Now().UTC()) {
		return types.Checkpoint{}, errs.Fail(ErrNotFound, "sandbox.catalog.get_checkpoint", slog.String("checkpoint", id))
	}
	manifest, err := c.snapshots.LoadManifest(row.ID, row.ManifestSha256)
	if err != nil {
		return types.Checkpoint{}, err
	}
	return projectCheckpoint(row, manifest), nil
}

// Templates lists the tenant-visible published templates. System goldens and
// checkpoints never appear here.
func (c *Catalog) Templates(ctx context.Context, principal auth.Principal) ([]types.Template, error) {
	if principal.SandboxID != "" {
		return nil, errs.Fail(auth.ErrForbidden, "sandbox.catalog.templates")
	}
	q := dbgen.New(c.db)
	var rows []dbgen.Snapshot
	var err error
	if principal.Global() {
		rows, err = q.ListTemplates(ctx)
	} else {
		rows, err = q.ListTenantTemplates(ctx, principal.TenantID)
	}
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	out := make([]types.Template, 0, len(rows))
	for _, row := range rows {
		if isSnapshotExpired(row, now) {
			continue
		}
		manifest, err := c.snapshots.LoadManifest(row.ID, row.ManifestSha256)
		if err != nil {
			return nil, err
		}
		out = append(out, projectTemplate(row, manifest))
	}
	return out, nil
}

// GetTemplate returns one tenant-visible published template. Cross-kind,
// cross-tenant, deleted, and expired IDs all collapse to not-found.
func (c *Catalog) GetTemplate(ctx context.Context, principal auth.Principal, id string) (types.Template, error) {
	if principal.SandboxID != "" {
		return types.Template{}, errs.Fail(auth.ErrForbidden, "sandbox.catalog.get_template")
	}
	row, err := dbgen.New(c.db).GetSnapshot(ctx, id)
	if err != nil || !publishedSnapshotVisible(principal, row, snapshot.KindNameTemplate, time.Now().UTC()) {
		return types.Template{}, errs.Fail(ErrNotFound, "sandbox.catalog.get_template", slog.String("template", id))
	}
	manifest, err := c.snapshots.LoadManifest(row.ID, row.ManifestSha256)
	if err != nil {
		return types.Template{}, err
	}
	return projectTemplate(row, manifest), nil
}

// RequireUnfenced returns ErrConflict when sandboxID has an active configuration fence.
func (c *Catalog) RequireUnfenced(ctx context.Context, sandboxID string) error {
	row, err := dbgen.New(c.db).GetSandbox(ctx, sandboxID)
	if err != nil {
		return err
	}
	if row.Fenced != 0 {
		return errs.Fail(ErrConflict, "sandbox.catalog.fenced", slog.String("sandbox", sandboxID))
	}
	return nil
}

// ReadyVMForData loads the running VM record and host Resource for dataplane admission.
func (c *Catalog) ReadyVMForData(ctx context.Context, view types.Sandbox) (VMRecord, hosttypes.Resource, error) {
	if view.VMID == "" {
		return VMRecord{}, hosttypes.Resource{}, errs.Fail(ErrConflict, "sandbox.catalog.no_bound_vm", slog.String("sandbox", view.ID))
	}
	row, err := dbgen.New(c.db).GetVM(ctx, view.VMID)
	if err != nil {
		return VMRecord{}, hosttypes.Resource{}, err
	}
	vm, err := decodeVMRow(row)
	if err != nil {
		return VMRecord{}, hosttypes.Resource{}, err
	}
	if vm.State != "running" || vm.SandboxID != view.ID {
		return VMRecord{}, hosttypes.Resource{}, errs.Fail(ErrConflict, "sandbox.catalog.vm_not_running",
			slog.String("sandbox", view.ID),
			slog.String("vm", vm.ID),
			slog.String("state", vm.State),
		)
	}
	return vm, vm.Resource(c.dataDir), nil
}

// VMForProxyBinding verifies the sandbox/tenant ownership behind an egress
// proxy socket handoff and returns the matching active VM Resource. During
// initial claim/fork/resume/rollback activation, the target VM is already booted
// in state='creating' before its sandbox points to it as running.
func (c *Catalog) VMForProxyBinding(ctx context.Context, sandboxID, tenantID, vsockPath string) (hosttypes.Resource, error) {
	q := dbgen.New(c.db)
	row, err := q.GetSandbox(ctx, sandboxID)
	if errors.Is(err, sql.ErrNoRows) {
		return hosttypes.Resource{}, errs.Fail(ErrNotFound, "sandbox.catalog.proxy_binding", slog.String("sandbox", sandboxID))
	}
	if err != nil {
		return hosttypes.Resource{}, err
	}
	if row.TenantID != tenantID {
		return hosttypes.Resource{}, errs.Fail(ErrConflict, "sandbox.catalog.proxy_owner_changed", slog.String("sandbox", sandboxID))
	}
	switch row.State {
	case types.StateRunning:
		return c.runningProxyVM(ctx, row, vsockPath)
	case types.StateProvisioning, types.StatePaused:
		return c.findProxyVM(ctx, row, vsockPath, false)
	default:
		return hosttypes.Resource{}, errs.Fail(ErrConflict, "sandbox.catalog.proxy_invalid_state",
			slog.String("sandbox", sandboxID),
			slog.String("state", row.State),
		)
	}
}

func (c *Catalog) runningProxyVM(ctx context.Context, row dbgen.Sandbox, vsockPath string) (hosttypes.Resource, error) {
	if row.VmID == "" {
		return hosttypes.Resource{}, errs.Fail(ErrConflict, "sandbox.catalog.proxy_no_vm", slog.String("sandbox", row.ID))
	}
	vmRow, err := dbgen.New(c.db).GetVM(ctx, row.VmID)
	if err != nil {
		return hosttypes.Resource{}, err
	}
	vm, err := decodeVMRow(vmRow)
	if err != nil {
		return hosttypes.Resource{}, err
	}
	resource := vm.Resource(c.dataDir)
	if vm.State == "running" && vm.SandboxID == row.ID && vm.TenantID == row.TenantID && guest.Socket(resource) == vsockPath {
		return resource, nil
	}
	// Claim, fork, and resume activate a replacement VM (state='creating') while
	// the sandbox row still references the running VM until commit.
	candidate, err := c.findProxyVM(ctx, row, vsockPath, true)
	if err == nil {
		return candidate, nil
	}
	return hosttypes.Resource{}, errs.Fail(ErrConflict, "sandbox.catalog.proxy_path_changed", slog.String("sandbox", row.ID))
}

func (c *Catalog) findProxyVM(ctx context.Context, row dbgen.Sandbox, vsockPath string, creatingOnly bool) (hosttypes.Resource, error) {
	vmRows, err := dbgen.New(c.db).ListVMsBySandbox(ctx, row.ID)
	if err != nil {
		return hosttypes.Resource{}, err
	}
	for _, vmRow := range vmRows {
		if !creatingOnly && row.VmID != "" && vmRow.ID != row.VmID {
			continue
		}
		if creatingOnly && vmRow.State != "creating" {
			continue
		}
		vm, err := decodeVMRow(vmRow)
		if err != nil {
			return hosttypes.Resource{}, err
		}
		if vm.TenantID != row.TenantID || vm.SandboxID != row.ID {
			continue
		}
		resource := vm.Resource(c.dataDir)
		if guest.Socket(resource) == vsockPath {
			return resource, nil
		}
	}
	return hosttypes.Resource{}, errs.Fail(ErrConflict, "sandbox.catalog.proxy_no_matching_vm", slog.String("sandbox", row.ID))
}

// RunningSubjects returns all sandboxes currently in state='running'.
func RunningSubjects(ctx context.Context, db store.DBTX) ([]Subject, error) {
	rows, err := dbgen.New(db).ListSandboxesByState(ctx, types.StateRunning)
	if err != nil {
		return nil, err
	}
	out := make([]Subject, 0, len(rows))
	for _, row := range rows {
		out = append(out, Subject{
			ID:       row.ID,
			TenantID: row.TenantID,
		})
	}
	return out, nil
}

func (c *Catalog) projectSandbox(ctx context.Context, q *dbgen.Queries, row dbgen.Sandbox) (types.Sandbox, error) {
	settings, _, err := store.UnmarshalDoc[Settings](row.Settings)
	if err != nil {
		if row.State != types.StateQuarantined && (row.State != types.StateTerminated || row.QuarantineReason == "") {
			return types.Sandbox{}, err
		}
		settings = Settings{}
	}
	createdAt, _ := time.Parse(time.RFC3339Nano, row.CreatedAt)
	instance := ""
	if row.VmID != "" {
		if vmRow, vmErr := q.GetVM(ctx, row.VmID); vmErr == nil {
			instance = vmRow.Instance
		}
	}
	return types.Sandbox{
		ID:              row.ID,
		TenantID:        row.TenantID,
		State:           row.State,
		VMID:            row.VmID,
		Instance:        instance,
		Image:           row.ImageDigest,
		ProvisionSource: row.ProvisionSource,
		Shape: types.Shape{
			VCPUs:     int(row.Vcpus),
			MemoryMiB: row.MemoryMib,
			DiskMiB:   row.DiskMib,
		},
		Deadline:         settings.Deadline,
		PausedUntil:      settings.PausedUntil,
		TTLSeconds:       settings.TTLSeconds,
		OnExpire:         settings.OnExpire,
		AutoRenew:        settings.AutoRenew,
		Policy:           settings.Policy,
		ConfigRevision:   row.ConfigRevision,
		Fenced:           row.Fenced != 0,
		QuarantineReason: row.QuarantineReason,
		Epoch:            row.CreationEpoch,
		LastError:        row.LastError,
		CreatedAt:        createdAt,
	}, nil
}

func projectCheckpoint(row dbgen.Snapshot, manifest SnapshotManifest) types.Checkpoint {
	return types.Checkpoint{
		ID:        row.ID,
		TenantID:  row.TenantID,
		SandboxID: row.SourceSandboxID,
		Image:     manifest.Image,
		Shape:     manifest.Shape,
		ExpiresAt: snapshotExpiresAtPtr(row),
		CreatedAt: snapshotCreatedAt(row),
	}
}

func projectTemplate(row dbgen.Snapshot, manifest SnapshotManifest) types.Template {
	return types.Template{
		ID:        row.ID,
		TenantID:  row.TenantID,
		Image:     manifest.Image,
		Shape:     manifest.Shape,
		ExpiresAt: snapshotExpiresAtPtr(row),
		CreatedAt: snapshotCreatedAt(row),
	}
}

func snapshotCreatedAt(row dbgen.Snapshot) time.Time {
	createdAt, _ := time.Parse(time.RFC3339Nano, row.CreatedAt)
	return createdAt
}

func snapshotExpiresAtPtr(row dbgen.Snapshot) *time.Time {
	if parsed, ok := parseSnapshotExpiresAt(row.ExpiresAt); ok {
		return &parsed
	}
	return nil
}

// publishedSnapshotVisible reports whether row is a live, published snapshot of
// the requested kind that principal may observe.
func publishedSnapshotVisible(principal auth.Principal, row dbgen.Snapshot, kind string, now time.Time) bool {
	if row.Kind != kind || row.State != "ready" || row.Published != 1 || isSnapshotExpired(row, now) {
		return false
	}
	if principal.Global() {
		return true
	}
	return principal.TenantID == row.TenantID
}

func authorizeSandbox(principal auth.Principal, sandboxID, ownerTenantID string) error {
	if principal.SandboxID != "" {
		if principal.SandboxID != sandboxID {
			return errs.Fail(auth.ErrNotVisible, "sandbox.authorize", slog.String("sandbox", sandboxID))
		}
		return nil
	}
	if principal.Global() || (principal.Root && principal.TenantID == ownerTenantID) {
		return nil
	}
	if principal.TenantID != ownerTenantID {
		return errs.Fail(auth.ErrNotVisible, "sandbox.authorize", slog.String("sandbox", sandboxID))
	}
	return nil
}

// CapabilityLookup resolves sandbox bearer token digests for auth.Authenticator.
type CapabilityLookup struct {
	db store.DBTX
}

func NewCapabilityLookup(db store.DBTX) *CapabilityLookup {
	return &CapabilityLookup{
		db: db,
	}
}

func (l *CapabilityLookup) FindSandboxPrincipal(ctx context.Context, tokenDigest string) (auth.Principal, error) {
	row, err := dbgen.New(l.db).SandboxForTokenDigest(ctx, tokenDigest)
	if err != nil {
		return auth.Principal{}, err
	}
	if row.State == types.StateTerminated {
		return auth.Principal{}, sql.ErrNoRows
	}
	return auth.Principal{
		TenantID:  row.TenantID,
		SandboxID: row.ID,
	}, nil
}
