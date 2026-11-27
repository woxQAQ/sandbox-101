package supply

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/supply/internal/dbgen"
)

// ResourceUsage reads retained supply users through the caller's database snapshot.
type ResourceUsage struct{}

func (ResourceUsage) VMUsers(ctx context.Context, query store.DBTX, id string) (int64, error) {
	return dbgen.New(query).CountWarmVM(ctx, id)
}

func (ResourceUsage) TemplateSnapshotUsers(ctx context.Context, query store.DBTX, id string) (int64, error) {
	return dbgen.New(query).CountSnapshotUsers(ctx, id)
}

func (ResourceUsage) PoolSnapshotUsers(ctx context.Context, query store.DBTX, id string) (int64, error) {
	return dbgen.New(query).CountWarmSnapshot(ctx, id)
}

// Reservation retains the template revision and original resource generation.
// Current VM ownership cannot replace Source when validating a warm handoff.
type PoolReservation struct {
	Template  TemplateRecord          `json:"template"`
	SandboxID string                  `json:"sandbox_id"`
	VMID      string                  `json:"vm_id"`
	Source    ownership.GenerationRef `json:"source"`
	Instance  string                  `json:"instance,omitempty"`
	CreatedAt time.Time               `json:"created_at"`
}

// UnresolvedTemplates verifies every catalog root against its frozen publisher.
// The caller supplies the same snapshot used for all other GC root families.
func UnresolvedTemplates(ctx context.Context, query *sql.Tx) ([]string, error) {
	rows, err := dbgen.New(query).ListTemplateIDs(ctx)
	if err != nil {
		return nil, err
	}
	var unresolved []string
	for _, row := range rows {
		if _, err = LoadOwnedTemplateInTx(ctx, query, row.Tenant, row.ID); err != nil {
			unresolved = append(unresolved, row.ID)
		}
	}
	return unresolved, nil
}

// LoadTemplate decodes the frozen catalog value. Publication authorization is
// checked separately by TemplateCatalog against the original supply workflow.
func LoadTemplate(ctx context.Context, query store.DBTX, id string) (TemplateRecord, error) {
	version, err := dbgen.New(query).GetTemplate(ctx, id)
	if err != nil {
		return TemplateRecord{}, err
	}
	return loadTemplateVersion(ctx, query, version)
}

func loadTemplateVersion(ctx context.Context, query store.DBTX, version string) (TemplateRecord, error) {
	row, err := dbgen.New(query).GetTemplateVersion(ctx, version)
	if errors.Is(err, sql.ErrNoRows) {
		return TemplateRecord{}, fmt.Errorf("%w: template version %q missing", errs.ErrManualRecovery, version)
	}
	if err != nil {
		return TemplateRecord{}, err
	}
	record, present, err := store.UnmarshalDoc[TemplateRecord](row.Record)
	if err != nil {
		return TemplateRecord{}, err
	}
	if !present || record.ID != row.TemplateID || record.Version != version || record.SnapshotID != row.SnapshotID || record.State != "ready" {
		return TemplateRecord{}, fmt.Errorf("%w: template version %q identity changed", errs.ErrManualRecovery, version)
	}
	return record, nil
}

// CurrentTemplate distinguishes absence from unreadable or corrupted catalog
// data. It grants no right to replace permanent publication ownership.
func CurrentTemplate(ctx context.Context, query store.DBTX, id string) (*TemplateRecord, error) {
	record, err := LoadTemplate(ctx, query, id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if record.ID != id {
		return nil, fmt.Errorf("%w: template catalog identity changed", errs.ErrManualRecovery)
	}
	return &record, nil
}

func RequireTemplateOwner(ctx context.Context, query store.DBTX, id, tenant string) error {
	count, err := dbgen.New(query).CountOwnedIntent(ctx, dbgen.CountOwnedIntentParams{
		ID:       id,
		TenantID: tenant,
	})
	if err != nil || count != 1 {
		return fmt.Errorf("template owner proof missing: %v", err)
	}
	return nil
}

// reservePublication selects the candidate allowed to publish for the permanent tenant.
func (record TemplateRecord) reservePublication(ctx context.Context, query store.DBTX, previous *TemplateRecord, operationID string) error {
	current, err := CurrentTemplate(ctx, query, record.ID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(current, previous) {
		return fmt.Errorf("%w: template catalog changed before admission", errs.ErrConflict)
	}
	if current != nil && current.TenantID != record.TenantID {
		return fmt.Errorf("%w: template owner cannot change", errs.ErrConflict)
	}
	queries := dbgen.New(query)
	intent, err := queries.GetIntent(ctx, record.ID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if intent.TenantID != "" && intent.TenantID != record.TenantID {
		return fmt.Errorf("%w: template permanent owner cannot change", errs.ErrConflict)
	}
	return store.RequireOne(queries.ReservePublication(ctx, dbgen.ReservePublicationParams{
		ID:                   record.ID,
		TenantID:             record.TenantID,
		CandidateOperationID: operationID,
	}))
}

func publishTemplate(ctx context.Context, query store.DBTX, desired TemplateRecord, previous *TemplateRecord) error {
	queries := dbgen.New(query)
	if err := store.RequireOne(queries.InsertTemplateVersion(ctx, dbgen.InsertTemplateVersionParams{
		VersionID:  desired.Version,
		TemplateID: desired.ID,
		SnapshotID: desired.SnapshotID,
		Record:     operation.Encode(desired),
	})); err != nil {
		return err
	}
	prior := ""
	if previous != nil {
		prior = previous.Version
	}
	return store.RequireOne(queries.PublishTemplate(ctx, dbgen.PublishTemplateParams{
		ID:              desired.ID,
		NextVersion:     desired.Version,
		PreviousVersion: prior,
	}))
}
