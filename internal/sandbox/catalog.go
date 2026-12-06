package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/loom/guest"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/types"
)

// Subject identifies one running sandbox for background binding reconciliation.
type Subject struct {
	ID       string
	TenantID string
}

// Catalog provides read-only scoped views of sandboxes, checkpoints, and
// running VM metadata for API handlers and the dataplane.
type Catalog struct {
	db       store.TransactionalDB
	stateDir string
}

func NewCatalog(db store.TransactionalDB, stateDir string) *Catalog {
	return &Catalog{
		db:       db,
		stateDir: stateDir,
	}
}

func (c *Catalog) List(ctx context.Context, principal auth.Principal) ([]types.Sandbox, error) {
	if principal.SandboxID != "" {
		sb, err := c.Get(ctx, principal, principal.SandboxID)
		if err != nil {
			return nil, err
		}
		return []types.Sandbox{
			sb,
		}, nil
	}
	q := dbgen.New(c.db)
	var rows []dbgen.Sandbox
	var err error
	if principal.Root && (principal.TenantID == "" || principal.TenantID == "root") {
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
		return types.Sandbox{}, fmt.Errorf("%w: sandbox %s", errs.ErrNotFound, id)
	}
	if err != nil {
		return types.Sandbox{}, err
	}
	if err := authorizeSandbox(principal, row.ID, row.TenantID); err != nil {
		return types.Sandbox{}, err
	}
	return c.projectSandbox(ctx, q, row)
}

func (c *Catalog) Checkpoints(ctx context.Context, principal auth.Principal) ([]types.Checkpoint, error) {
	if principal.SandboxID != "" {
		return nil, errs.ErrForbidden
	}
	q := dbgen.New(c.db)
	var rows []dbgen.Snapshot
	var err error
	if principal.Root && (principal.TenantID == "" || principal.TenantID == "root") {
		rows, err = q.ListPublishedSnapshots(ctx)
	} else {
		rows, err = q.ListTenantPublishedSnapshots(ctx, principal.TenantID)
	}
	if err != nil {
		return nil, err
	}
	out := make([]types.Checkpoint, 0, len(rows))
	for _, row := range rows {
		cp, err := projectCheckpoint(row)
		if err != nil {
			return nil, err
		}
		out = append(out, cp)
	}
	return out, nil
}

func (c *Catalog) GetCheckpoint(ctx context.Context, principal auth.Principal, id string) (types.Checkpoint, error) {
	if principal.SandboxID != "" {
		return types.Checkpoint{}, errs.ErrForbidden
	}
	row, err := dbgen.New(c.db).GetSnapshot(ctx, id)
	if errors.Is(err, sql.ErrNoRows) || row.State != "ready" || row.Published != 1 {
		return types.Checkpoint{}, fmt.Errorf("%w: checkpoint %s", errs.ErrNotFound, id)
	}
	if err != nil {
		return types.Checkpoint{}, err
	}
	if !principal.Root && row.TenantID != principal.TenantID {
		return types.Checkpoint{}, fmt.Errorf("%w: checkpoint %s", errs.ErrNotVisible, id)
	}
	return projectCheckpoint(row)
}

// RequireUnfenced returns ErrConflict when sandboxID has an active configuration fence.
func (c *Catalog) RequireUnfenced(ctx context.Context, sandboxID string) error {
	row, err := dbgen.New(c.db).GetSandbox(ctx, sandboxID)
	if err != nil {
		return err
	}
	if row.Fenced != 0 {
		return fmt.Errorf("%w: sandbox %s is fenced during configuration", errs.ErrConflict, sandboxID)
	}
	return nil
}

// ReadyVMForData loads the running VM record and Loom Resource for dataplane admission.
func (c *Catalog) ReadyVMForData(ctx context.Context, view types.Sandbox) (VMRecord, loomtypes.Resource, error) {
	if view.VMID == "" {
		return VMRecord{}, loomtypes.Resource{}, fmt.Errorf("%w: sandbox has no bound VM", errs.ErrConflict)
	}
	row, err := dbgen.New(c.db).GetVM(ctx, view.VMID)
	if err != nil {
		return VMRecord{}, loomtypes.Resource{}, err
	}
	vm, err := decodeVMRow(row)
	if err != nil {
		return VMRecord{}, loomtypes.Resource{}, err
	}
	if vm.State != "running" || vm.SandboxID != view.ID {
		return VMRecord{}, loomtypes.Resource{}, fmt.Errorf("%w: vm %s is not running for sandbox %s", errs.ErrConflict, vm.ID, view.ID)
	}
	return vm, vm.Resource(c.stateDir), nil
}

// VMForProxyBinding verifies the sandbox/tenant ownership behind an egress
// proxy socket handoff and returns the matching active VM Resource. During
// initial claim/fork/resume activation, the target VM is already booted in
// state='creating' before its sandbox transitions to state='running'.
func (c *Catalog) VMForProxyBinding(ctx context.Context, sandboxID, tenantID, vsockPath string) (loomtypes.Resource, error) {
	q := dbgen.New(c.db)
	row, err := q.GetSandbox(ctx, sandboxID)
	if errors.Is(err, sql.ErrNoRows) {
		return loomtypes.Resource{}, fmt.Errorf("%w: sandbox %s", errs.ErrNotFound, sandboxID)
	}
	if err != nil {
		return loomtypes.Resource{}, err
	}
	if row.TenantID != tenantID {
		return loomtypes.Resource{}, fmt.Errorf("%w: proxy binding ownership changed", errs.ErrConflict)
	}
	switch row.State {
	case types.StateRunning:
		if row.VmID == "" {
			return loomtypes.Resource{}, fmt.Errorf("%w: running sandbox has no bound VM", errs.ErrConflict)
		}
		vmRow, err := q.GetVM(ctx, row.VmID)
		if err != nil {
			return loomtypes.Resource{}, err
		}
		vm, err := decodeVMRow(vmRow)
		if err != nil {
			return loomtypes.Resource{}, err
		}
		resource := vm.Resource(c.stateDir)
		if vm.State != "running" || vm.SandboxID != sandboxID || vm.TenantID != tenantID || guest.Socket(resource) != vsockPath {
			return loomtypes.Resource{}, fmt.Errorf("%w: proxy runtime path changed", errs.ErrConflict)
		}
		return resource, nil

	case types.StateProvisioning, types.StatePaused:
		vmRows, err := q.ListVMsBySandbox(ctx, sandboxID)
		if err != nil {
			return loomtypes.Resource{}, err
		}
		for _, vmRow := range vmRows {
			if row.VmID != "" && vmRow.ID != row.VmID {
				continue
			}
			vm, err := decodeVMRow(vmRow)
			if err != nil {
				return loomtypes.Resource{}, err
			}
			if vm.TenantID != tenantID || vm.SandboxID != sandboxID {
				continue
			}
			resource := vm.Resource(c.stateDir)
			if guest.Socket(resource) == vsockPath {
				return resource, nil
			}
		}
		return loomtypes.Resource{}, fmt.Errorf("%w: no matching active VM for proxy binding", errs.ErrConflict)

	default:
		return loomtypes.Resource{}, fmt.Errorf("%w: sandbox %s is %s", errs.ErrConflict, sandboxID, row.State)
	}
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
		SnapshotID:      row.SnapshotID,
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

func projectCheckpoint(row dbgen.Snapshot) (types.Checkpoint, error) {
	manifest, err := decodeSnapshotManifest(row.Manifest)
	if err != nil {
		return types.Checkpoint{}, err
	}
	createdAt, _ := time.Parse(time.RFC3339Nano, row.CreatedAt)
	return types.Checkpoint{
		ID:         row.ID,
		TenantID:   row.TenantID,
		SandboxID:  row.SourceSandboxID,
		SnapshotID: row.ID,
		Shape:      manifest.Shape,
		CreatedAt:  createdAt,
	}, nil
}

func authorizeSandbox(principal auth.Principal, sandboxID, ownerTenantID string) error {
	if principal.SandboxID != "" {
		if principal.SandboxID != sandboxID {
			return fmt.Errorf("%w: sandbox %s", errs.ErrNotVisible, sandboxID)
		}
		return nil
	}
	if principal.Root && (principal.TenantID == "" || principal.TenantID == "root" || principal.TenantID == ownerTenantID) {
		return nil
	}
	if principal.TenantID != ownerTenantID {
		return fmt.Errorf("%w: sandbox %s", errs.ErrNotVisible, sandboxID)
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
