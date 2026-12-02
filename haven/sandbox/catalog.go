package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/types"
)

// Catalog projects domain facts and verified lifecycle state from the same
// connection or caller-owned transaction used for frozen publications.
type Catalog struct {
	database store.TransactionalDB
}

func NewCatalog(database store.TransactionalDB) *Catalog {
	return &Catalog{
		database: database,
	}
}

// OwnedRecord checks the persisted owner and authenticated visibility before
// returning the domain record used by admission and transaction proofs.
func (c *Catalog) OwnedRecord(ctx context.Context, principal authorization.Principal, id string) (ownership.SandboxRecord, error) {
	return ownedRecord(ctx, c.database, principal, id)
}

func ownedRecord(ctx context.Context, query store.DBTX, principal authorization.Principal, id string) (ownership.SandboxRecord, error) {
	tenant, err := sandboxOwner(ctx, query, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ownership.SandboxRecord{}, errs.ErrNotFound
		}
		return ownership.SandboxRecord{}, err
	}
	// Foreign and absent objects have the same public response. Check visibility
	// before decoding any private state belonging to the owner.
	if !principal.Visible(tenant, id) {
		return ownership.SandboxRecord{}, errs.ErrNotVisible
	}
	return LoadSandbox(ctx, query, id, tenant)
}

func (c *Catalog) Get(ctx context.Context, principal authorization.Principal, id string) (types.Sandbox, error) {
	return store.WithReadTx(ctx, c.database, func(tx *sql.Tx) (types.Sandbox, error) {
		return LoadSandboxViewInTx(ctx, tx, principal, id)
	})
}

func LoadSandboxViewInTx(ctx context.Context, tx *sql.Tx, principal authorization.Principal, id string) (types.Sandbox, error) {
	record, err := ownedRecord(ctx, tx, principal, id)
	if err != nil {
		return types.Sandbox{}, err
	}
	if record.Birth.Image == "" || record.Birth.Epoch == "" || record.Birth.CreatedAt.IsZero() {
		return types.Sandbox{}, fmt.Errorf("%w: sandbox birth identity is incomplete", errs.ErrManualRecovery)
	}

	settings, err := loadSettingsInTx(ctx, tx, id)
	if err != nil {
		return types.Sandbox{}, err
	}

	state, operationID := record.State, record.OperationID
	fence, fenceErr := LifecycleFence(ctx, tx, id)
	if fenceErr != nil && !errors.Is(fenceErr, sql.ErrNoRows) {
		return types.Sandbox{}, fenceErr
	}
	if fenceErr == nil {
		// Configure also holds this fence. Only a live lifecycle step changes the displayed state.
		lifecycle, err := LoadLifecycleStep(ctx, tx, fence)
		if err == nil && !operation.IsTerminal(lifecycle.Status) && lifecycle.Input.OwnerTenantID == record.TenantID && lifecycle.Input.Sandbox.ID == id {
			switch lifecycle.Input.Command.Action {
			case "rollback":
				state = "rolling_back"
			case "pause":
				state = "pausing"
			case "resume":
				state = "resuming"
			case "release":
				state = "terminated"
			}
			operationID = fence
		} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return types.Sandbox{}, err
		}
	}
	return types.Sandbox{
		Epoch:           record.Birth.Epoch,
		CreatedAt:       record.Birth.CreatedAt,
		ProvisionSource: record.Birth.ProvisionSource,
		LastError:       record.LastError,
		ID:              record.ID,
		TenantID:        record.TenantID,
		State:           state,
		VMID:            record.VMID,
		Instance:        record.Instance,
		SnapshotID:      record.SnapshotID,
		Image:           record.Birth.Image,
		Shape:           types.Shape(record.Birth.Shape),
		Deadline:        settings.Deadline,
		PausedUntil:     settings.PausedUntil,
		TTLSeconds:      settings.TTLSeconds,
		OnExpire:        settings.OnExpire,
		AutoRenew:       settings.AutoRenew,
		Policy:          settings.Policy,
		RequiresSecrets: len(settings.Secrets) > 0,
		OperationID:     operationID,
	}, nil
}

func (c *Catalog) List(ctx context.Context, principal authorization.Principal) ([]types.Sandbox, error) {
	if principal.SandboxID != "" {
		return nil, fmt.Errorf("%w: tenant access required", errs.ErrConflict)
	}
	ids, err := dbgen.New(c.database).ListSandboxIDs(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]types.Sandbox, 0, len(ids))
	for _, item := range ids {
		if !principal.Root && item.Tenant != principal.TenantID {
			continue
		}
		value, err := c.Get(ctx, principal, item.ID)
		if err != nil {
			return nil, err
		}
		out = append(out, value)
	}
	return out, nil
}

func (c *Catalog) GetCheckpoint(ctx context.Context, principal authorization.Principal, id string) (Checkpoint, error) {
	tenant := principal.TenantID
	if !principal.Root && principal.TenantID == "" {
		return Checkpoint{}, errs.ErrNotVisible
	}
	if principal.Root && principal.SandboxID != "" {
		return Checkpoint{}, errs.ErrNotVisible
	}
	checkpoint, err := loadPublicSnapshot(ctx, c.database, tenant, id)
	if errors.Is(err, sql.ErrNoRows) {
		return Checkpoint{}, errs.ErrNotFound
	}
	if err != nil {
		return checkpoint, err
	}
	if !principal.Root && checkpoint.TenantID != principal.TenantID {
		return Checkpoint{}, errs.ErrNotFound
	}
	return checkpoint, nil
}

func (c *Catalog) Checkpoints(ctx context.Context, principal authorization.Principal) ([]types.Checkpoint, error) {
	if principal.SandboxID != "" {
		return nil, fmt.Errorf("%w: tenant access required", errs.ErrConflict)
	}
	checkpoints, err := listPublicSnapshots(ctx, c.database, principal.TenantID)
	if err != nil {
		return nil, err
	}
	out := make([]types.Checkpoint, 0, len(checkpoints))
	for _, checkpoint := range checkpoints {
		out = append(out, checkpoint.Public())
	}
	return out, nil
}

// RunningSubject identifies a running sandbox with persisted settings. It does
// not establish runtime readiness or a current proxy binding.
type RunningSubject struct {
	ID       string
	TenantID string
}

func RunningSubjects(ctx context.Context, query store.DBTX) ([]RunningSubject, error) {
	rows, err := dbgen.New(query).ListRunningSubjects(ctx)
	if err != nil {
		return nil, err
	}
	var subjects []RunningSubject
	for _, row := range rows {
		subjects = append(subjects, RunningSubject{
			ID:       row.ID,
			TenantID: row.Tenant,
		})
	}
	return subjects, nil
}

// RequireUnfenced fails when a lifecycle or configure fence currently blocks
// data and configuration admission for this sandbox.
func (c *Catalog) RequireUnfenced(ctx context.Context, id string) error {
	_, err := LifecycleFence(ctx, c.database, id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("%w: sandbox configuration is fenced", errs.ErrConflict)
}

// ReadyInstanceForData verifies persisted source and instance readiness for an
// authorized view. Callers separately check the lease and live runtime state.
func (c *Catalog) ReadyInstanceForData(ctx context.Context, view types.Sandbox) (machine.ResourceStep, error) {
	return store.WithReadTx(ctx, c.database, func(tx *sql.Tx) (machine.ResourceStep, error) {
		record, err := LoadSandbox(ctx, tx, view.ID, view.TenantID)
		if err != nil {
			return machine.ResourceStep{}, err
		}
		return machine.LoadReadyInstance(ctx, tx, record.SourceOperation, view.Instance)
	})
}
