package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/woxQAQ/haven/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// SandboxBirth records how and when a logical sandbox was created.
type SandboxBirth struct {
	Image           string      `json:"image"`
	Shape           types.Shape `json:"shape"`
	Epoch           string      `json:"creation_epoch"`
	CreatedAt       time.Time   `json:"created_at"`
	ProvisionSource string      `json:"provision_source"`
}

const StateProvisioning = "provisioning"

// SandboxRecord holds the sandbox ownership fields read from the catalog or frozen in a workflow.
type SandboxRecord struct {
	Birth           SandboxBirth           `json:"identity"`
	LastError       string                 `json:"last_error,omitempty"`
	SlotAssignment  *workflow.StepInputRef `json:"slot_assignment,omitempty"`
	ID              string                 `json:"id"`
	TenantID        string                 `json:"tenant_id"`
	OperationID     string                 `json:"operation_id"`
	VMID            string                 `json:"vm_id"`
	Instance        string                 `json:"instance,omitempty"`
	State           string                 `json:"state"`
	SnapshotID      string                 `json:"snapshot_id,omitempty"`
	SourceOperation string                 `json:"source_operation"`
}

func optionalID(id string) sql.NullString {
	return sql.NullString{
		String: id,
		Valid:  id != "",
	}
}

func sandboxRow(record SandboxRecord) dbgen.Sandbox {
	birth := record.Birth
	row := dbgen.Sandbox{
		ID:                record.ID,
		Tenant:            record.TenantID,
		State:             record.State,
		Image:             birth.Image,
		CreationEpoch:     birth.Epoch,
		CreatedAt:         birth.CreatedAt.Format(time.RFC3339Nano),
		ProvisionSource:   birth.ProvisionSource,
		Vcpus:             int64(birth.Shape.VCPUs),
		MemoryMib:         birth.Shape.MemoryMiB,
		DiskMib:           birth.Shape.DiskMiB,
		OperationID:       optionalID(record.OperationID),
		SourceOperationID: optionalID(record.SourceOperation),
		LastError:         record.LastError,
		VmID:              record.VMID,
		Instance:          record.Instance,
		SnapshotID:        record.SnapshotID,
	}
	if ref := record.SlotAssignment; ref != nil {
		row.SlotOperationID = optionalID(ref.OperationID)
		row.SlotInputHash = sql.NullString{
			String: ref.InputHash,
			Valid:  true,
		}
	}
	return row
}

func LoadSandbox(ctx context.Context, query store.DBTX, id, tenantID string) (SandboxRecord, error) {
	row, err := dbgen.New(query).GetSandbox(ctx, dbgen.GetSandboxParams{
		ID:     id,
		Tenant: tenantID,
	})
	if err != nil {
		return SandboxRecord{}, err
	}
	createdAt, err := time.Parse(time.RFC3339Nano, row.CreatedAt)
	if err != nil {
		return SandboxRecord{}, err
	}
	record := SandboxRecord{
		ID:              row.ID,
		TenantID:        row.Tenant,
		State:           row.State,
		LastError:       row.LastError,
		OperationID:     row.OperationID.String,
		SourceOperation: row.SourceOperationID.String,
		VMID:            row.VmID,
		Instance:        row.Instance,
		SnapshotID:      row.SnapshotID,
		Birth: SandboxBirth{
			Image:           row.Image,
			Epoch:           row.CreationEpoch,
			CreatedAt:       createdAt,
			ProvisionSource: row.ProvisionSource,
			Shape: types.Shape{
				VCPUs:     int(row.Vcpus),
				MemoryMiB: row.MemoryMib,
				DiskMiB:   row.DiskMib,
			},
		},
	}
	if row.SlotOperationID.Valid {
		record.SlotAssignment = &workflow.StepInputRef{
			OperationID: row.SlotOperationID.String,
			InputHash:   row.SlotInputHash.String,
		}
	}
	return record, nil
}

// SettingsCount counts persisted settings rows for sandboxID.
func SettingsCount(ctx context.Context, query store.DBTX, sandboxID string) (int64, error) {
	return dbgen.New(query).CountSandboxSettings(ctx, sandboxID)
}

func terminateSandbox(ctx context.Context, tx *sql.Tx, record SandboxRecord, operationID, tenantID string) error {
	return store.RequireOne(dbgen.New(tx).TerminateLiveSandbox(ctx, dbgen.TerminateLiveSandboxParams{
		ID:                record.ID,
		Tenant:            tenantID,
		OperationID:       optionalID(operationID),
		SourceOperationID: optionalID(record.SourceOperation),
		Instance:          record.Instance,
	}))
}

func publishSandboxInstance(ctx context.Context, tx *sql.Tx, record SandboxRecord, instance string) error {
	return store.RequireOne(dbgen.New(tx).PublishSandboxInstance(ctx, dbgen.PublishSandboxInstanceParams{
		Instance:          instance,
		SourceOperationID: optionalID(record.SourceOperation),
		VmID:              record.VMID,
		ID:                record.ID,
		Tenant:            record.TenantID,
	}))
}

func failActivation(ctx context.Context, tx *sql.Tx, id string) error {
	activation, err := LoadActivation(ctx, tx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil || workflow.IsTerminal(activation.Status) {
		return err
	}
	return transitionActivation(ctx, tx, activation, "blocked", "failed")
}

// AssignWarmSandboxInTx binds an unclaimed warm sandbox to a warm-claim
// operation together with its settings, lifecycle fence, and initial activation step.
func AssignWarmSandboxInTx(ctx context.Context, tx *sql.Tx, params WarmSandboxAssignment) error {
	if err := insertSettings(ctx, tx, params.SandboxID, params.Settings); err != nil {
		return err
	}
	if err := insertFence(ctx, tx, params.SandboxID, params.ClaimOperationID); err != nil {
		return err
	}
	if err := InsertActivationStep(ctx, tx, params.ClaimOperationID, params.VMID, params.Activation); err != nil {
		return err
	}
	return store.RequireOne(dbgen.New(tx).AssignWarmSandbox(ctx, dbgen.AssignWarmSandboxParams{
		ID:                params.SandboxID,
		Tenant:            params.TenantID,
		VmID:              params.VMID,
		Instance:          params.Instance,
		SourceOperationID: optionalID(params.SourceOperationID),
		ClaimID:           optionalID(params.ClaimOperationID),
		SlotInputHash:     optionalID(params.SlotInputHash),
		Image:             params.Birth.Image,
		Vcpus:             int64(params.Birth.Shape.VCPUs),
		MemoryMib:         params.Birth.Shape.MemoryMiB,
		DiskMib:           params.Birth.Shape.DiskMiB,
		CreationEpoch:     params.Birth.Epoch,
		CreatedAt:         params.Birth.CreatedAt.Format(time.RFC3339Nano),
	}))
}

func insertSandbox(ctx context.Context, tx *sql.Tx, record SandboxRecord) error {
	row := sandboxRow(record)
	// The token digest is registered by the frozen delivery transaction, never
	// by the admission insert.
	return store.RequireOne(dbgen.New(tx).InsertSandbox(ctx, dbgen.InsertSandboxParams{
		ID:                row.ID,
		Tenant:            row.Tenant,
		State:             row.State,
		Image:             row.Image,
		Vcpus:             row.Vcpus,
		MemoryMib:         row.MemoryMib,
		DiskMib:           row.DiskMib,
		CreationEpoch:     row.CreationEpoch,
		CreatedAt:         row.CreatedAt,
		ProvisionSource:   row.ProvisionSource,
		LastError:         row.LastError,
		OperationID:       row.OperationID,
		VmID:              row.VmID,
		Instance:          row.Instance,
		SnapshotID:        row.SnapshotID,
		SourceOperationID: row.SourceOperationID,
		SlotOperationID:   row.SlotOperationID,
		SlotInputHash:     row.SlotInputHash,
	}))
}

// replaceSandbox compares the complete prior row in the same write transaction.
// Lifecycle compensation may supply a historical value as the replacement.
func replaceSandbox(ctx context.Context, tx *sql.Tx, before, after SandboxRecord) error {
	queries := dbgen.New(tx)
	current, err := queries.GetSandbox(ctx, dbgen.GetSandboxParams{
		ID:     before.ID,
		Tenant: before.TenantID,
	})
	if err != nil {
		return err
	}
	// The delivery digest, settings document and fence slot are registered by
	// their own guarded workflows (digest CAS, matchSettings, fence writes),
	// so they are not part of the ownership row this comparison verifies.
	prior := sandboxRow(before)
	current.TokenDigest = prior.TokenDigest
	current.Settings, prior.Settings = nil, nil
	current.SettingsGeneration, prior.SettingsGeneration = sql.NullString{}, sql.NullString{}
	current.FenceOperationID, prior.FenceOperationID = sql.NullString{}, sql.NullString{}
	if !reflect.DeepEqual(current, prior) || before.ID != after.ID || before.TenantID != after.TenantID {
		return fmt.Errorf("sandbox %s prior ownership changed", before.ID)
	}
	row := sandboxRow(after)
	return store.RequireOne(queries.ReplaceSandbox(ctx, dbgen.ReplaceSandboxParams{
		ID:                row.ID,
		Tenant:            row.Tenant,
		State:             row.State,
		Image:             row.Image,
		Vcpus:             row.Vcpus,
		MemoryMib:         row.MemoryMib,
		DiskMib:           row.DiskMib,
		CreationEpoch:     row.CreationEpoch,
		CreatedAt:         row.CreatedAt,
		ProvisionSource:   row.ProvisionSource,
		LastError:         row.LastError,
		OperationID:       row.OperationID,
		VmID:              row.VmID,
		Instance:          row.Instance,
		SnapshotID:        row.SnapshotID,
		SourceOperationID: row.SourceOperationID,
		SlotOperationID:   row.SlotOperationID,
		SlotInputHash:     row.SlotInputHash,
		PreviousState:     current.State,
		PreviousInstance:  current.Instance,
		PreviousSource:    current.SourceOperationID,
		PreviousOperation: current.OperationID,
	}))
}
