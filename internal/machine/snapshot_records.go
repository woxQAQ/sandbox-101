package machine

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/fsutil"
	"github.com/woxQAQ/haven/internal/loom/storage"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// Manifest preserves the frozen capture representation, including field order.
type Manifest struct {
	Format          int               `json:"format"`
	Backend         string            `json:"backend"`
	Architecture    string            `json:"architecture"`
	CPU             string            `json:"cpu"`
	Config          loomtypes.Config  `json:"config"`
	MemoryMode      string            `json:"memory_mode"`
	PublicationMode string            `json:"publication_mode"`
	Files           map[string]string `json:"files"`
	Image           json.RawMessage   `json:"image"`
}

type SnapshotRecord struct {
	ID             string    `json:"id"`
	TenantID       string    `json:"tenant_id"`
	OperationID    string    `json:"operation_id"`
	SourceVM       string    `json:"source_vm"`
	SourceInstance string    `json:"source_instance"`
	Dir            string    `json:"dir"`
	Manifest       *Manifest `json:"manifest,omitempty"`
}

// SnapshotSource retains immutable provenance without importing a resource workflow.
// The application must verify the original capture and current responsibility.
type SnapshotSource struct {
	Snapshot            SnapshotRecord      `json:"snapshot"`
	CaptureOperation    string              `json:"capture_operation"`
	CaptureHash         string              `json:"capture_hash"`
	SnapshotDirIdentity fsutil.FileIdentity `json:"publication"`
}

// TenantPublication reads one tenant snapshot's publication state and its
// original capture operation. A missing row is sql.ErrNoRows.
func TenantPublication(ctx context.Context, query store.DBTX, tenantID, snapshotID string) (published bool, captureOperationID string, err error) {
	row, err := dbgen.New(query).GetTenantSnapshotWithOwner(ctx, dbgen.GetTenantSnapshotWithOwnerParams{
		ID:       snapshotID,
		TenantID: tenantID,
	})
	if err != nil {
		return false, "", err
	}
	return row.Published == 1 && row.ManifestHash.Valid, row.CaptureOperationID, nil
}

// SnapshotPublicationByID reads one snapshot's publication state, tenant and
// original capture regardless of tenant scope.
func SnapshotPublicationByID(ctx context.Context, query store.DBTX, snapshotID string) (published bool, tenantID, captureOperationID string, err error) {
	row, err := dbgen.New(query).GetSnapshot(ctx, snapshotID)
	if err != nil {
		return false, "", "", err
	}
	return row.Published == 1 && row.ManifestHash.Valid, row.TenantID, row.CaptureOperationID, nil
}

// PublishSnapshot makes one captured snapshot tenant-referenceable. The CAS
// requires the capture's durable proof; an already published snapshot is a
// successful no-op, so republishing returns the same identity.
func PublishSnapshot(ctx context.Context, query store.DBTX, tenantID, snapshotID string) error {
	count, err := dbgen.New(query).CountPublishedSnapshot(ctx, dbgen.CountPublishedSnapshotParams{
		ID:       snapshotID,
		TenantID: tenantID,
	})
	if err != nil {
		return err
	}
	if count == 1 {
		return nil
	}
	return store.RequireOne(dbgen.New(query).PublishSnapshot(ctx, dbgen.PublishSnapshotParams{
		ID:       snapshotID,
		TenantID: tenantID,
	}))
}

// UnpublishSnapshot retires the public entry. Sleep snapshots keep waking and
// proven readers keep their frozen inputs; physical deletion follows the
// existing user and inode proofs.
func UnpublishSnapshot(ctx context.Context, query store.DBTX, tenantID, snapshotID string) error {
	return store.RequireOne(dbgen.New(query).UnpublishSnapshot(ctx, dbgen.UnpublishSnapshotParams{
		ID:       snapshotID,
		TenantID: tenantID,
	}))
}

// SnapshotPublished reports whether tenants may reference the snapshot.
func SnapshotPublished(ctx context.Context, query store.DBTX, tenantID, snapshotID string) (bool, error) {
	count, err := dbgen.New(query).CountPublishedSnapshot(ctx, dbgen.CountPublishedSnapshotParams{
		ID:       snapshotID,
		TenantID: tenantID,
	})
	return count == 1, err
}

// AdmitCapturePublication joins the catalog, its permanent owner and the frozen
// capture peak in the caller's transaction. The peak stays on this row until the
// row itself is retired.
func AdmitCapturePublication(ctx context.Context, tx *sql.Tx, record SnapshotRecord, hostBytes int64) error {
	return store.RequireOne(dbgen.New(tx).InsertSnapshot(ctx, dbgen.InsertSnapshotParams{
		ID:                 record.ID,
		SourceVmID:         record.SourceVM,
		TenantID:           record.TenantID,
		CaptureOperationID: record.OperationID,
		SourceInstance:     record.SourceInstance,
		Directory:          record.Dir,
		HostBytes:          hostBytes,
	}))
}

func RecordCapturePublication(ctx context.Context, tx *sql.Tx, record SnapshotRecord) error {
	return store.RequireOne(dbgen.New(tx).RecordCapturePublication(ctx, dbgen.RecordCapturePublicationParams{
		ManifestHash:       ManifestHash(record.Manifest),
		RecordHash:         workflow.Digest(workflow.Encode(record)),
		ID:                 record.ID,
		SourceVmID:         record.SourceVM,
		CaptureOperationID: record.OperationID,
		TenantID:           record.TenantID,
		SourceInstance:     record.SourceInstance,
		Directory:          record.Dir,
	}))
}

func MarkFailedSnapshotDeleting(ctx context.Context, tx *sql.Tx, snapshotID string) error {
	return store.RequireOne(dbgen.New(tx).MarkFailedDeleting(ctx, snapshotID))
}

func DeleteSnapshotRecord(ctx context.Context, tx *sql.Tx, record SnapshotRecord) error {
	return store.RequireOne(dbgen.New(tx).DeleteSnapshot(ctx, dbgen.DeleteSnapshotParams{
		ID:                 record.ID,
		CaptureOperationID: record.OperationID,
		TenantID:           record.TenantID,
		SourceVmID:         record.SourceVM,
		SourceInstance:     record.SourceInstance,
		Directory:          record.Dir,
		ManifestHash:       ManifestHash(record.Manifest),
	}))
}

// GetCaptureSnapshot reads the snapshot row bound to snapshotID and sourceVMID,
// returning its decoded record plus whether deleting/published/manifest flags are set.
func GetCaptureSnapshot(ctx context.Context, tx *sql.Tx, snapshotID, sourceVMID string) (record SnapshotRecord, deleting, published bool, err error) {
	row, err := dbgen.New(tx).GetCapture(ctx, dbgen.GetCaptureParams{
		ID:         snapshotID,
		SourceVmID: sourceVMID,
	})
	if err != nil {
		return SnapshotRecord{}, false, false, err
	}
	record, err = snapshotRecord(ctx, tx, row)
	return record, row.Deleting != 0, row.Published == 1, err
}

func CountSnapshotPublication(ctx context.Context, db store.DBTX, snapshotID string) (int64, error) {
	return dbgen.New(db).CountSnapshotPublication(ctx, snapshotID)
}

// CountCaptureOwnerInTx proves the original capture operation froze exactly
// this snapshot identity and tenant. The snapshots row is hard-deleted at
// retirement, so the durable ownership proof is the capture step's immutable
// input rather than a retained catalog row.
func CountCaptureOwnerInTx(ctx context.Context, tx *sql.Tx, snapshotID, tenantID, captureOperationID string) (int64, error) {
	capture, err := LoadCaptureInTx(ctx, tx, captureOperationID)
	if err != nil {
		return 0, err
	}
	if capture.Input.Snapshot.ID != snapshotID || capture.Input.Request.TenantID != tenantID {
		return 0, nil
	}
	return 1, nil
}

// SnapshotRoot records a catalog path and the settled capture eligible for GC inspection.
// Published and deleting roots remain owned by their existing workflows.
type SnapshotRoot struct {
	ID        string
	Directory string
	Hash      string
	Published bool
	Deleting  bool
	Capture   *SnapshotSource
}

func CaptureManifest(step CaptureStep) Manifest {
	return Manifest{
		Format:          1,
		Backend:         step.Input.Backend,
		Architecture:    step.Input.Architecture,
		CPU:             step.Input.CPU,
		Config:          step.Input.Source.Input.Resource.Config,
		MemoryMode:      "CopyOnWrite",
		PublicationMode: "IndependentInodes",
		Files:           step.State.Files,
		Image:           workflow.Encode(step.Input.Source.Input.Image),
	}
}

func ManifestHash(m *Manifest) sql.NullString {
	if m == nil {
		return sql.NullString{}
	}
	return sql.NullString{
		String: workflow.Digest(workflow.Encode(m)),
		Valid:  true,
	}
}

// Publication verifies this tenant's historical capture before reconstructing its
// snapshot. Current catalog membership and host compatibility are checked by callers.
func (step CaptureStep) Publication(tenantID string) (SnapshotSource, error) {
	state := step.State
	if step.Status != "succeeded" || state.Phase != "complete" || state.ResumeRequired {
		return SnapshotSource{}, fmt.Errorf("%w: capture %s has not completed", errs.ErrManualRecovery, step.OperationID)
	}
	if !state.Captured || !state.Materialized || !state.ArtifactsSynced || !storage.CompleteCaptureFiles(state.Files) {
		return SnapshotSource{}, fmt.Errorf("%w: capture %s lacks synchronized artifacts", errs.ErrManualRecovery, step.OperationID)
	}
	if state.Boundary == nil || state.Boundary.SnapshotDirIdentity.Inode == 0 {
		return SnapshotSource{}, fmt.Errorf("%w: capture %s lacks its publication inode", errs.ErrManualRecovery, step.OperationID)
	}
	snapshot, source := step.Input.Snapshot, step.Input.Source
	if step.Input.Request.TenantID != tenantID || snapshot.TenantID != tenantID || snapshot.OperationID != step.OperationID {
		return SnapshotSource{}, fmt.Errorf("%w: capture %s publication owner changed", errs.ErrManualRecovery, step.OperationID)
	}
	if source.State.Witness == "" || snapshot.SourceInstance != source.State.Witness || snapshot.SourceVM != source.Candidate {
		return SnapshotSource{}, fmt.Errorf("%w: capture %s publication source changed", errs.ErrManualRecovery, step.OperationID)
	}
	manifest := CaptureManifest(step)
	snapshot.Manifest = &manifest
	return SnapshotSource{
		Snapshot:            snapshot,
		CaptureOperation:    step.OperationID,
		CaptureHash:         step.Hash,
		SnapshotDirIdentity: step.State.Boundary.SnapshotDirIdentity,
	}, nil
}

func catalogSnapshotRecord(catalog dbgen.Snapshot) SnapshotRecord {
	return SnapshotRecord{
		ID:             catalog.ID,
		TenantID:       catalog.TenantID,
		OperationID:    catalog.CaptureOperationID,
		SourceVM:       catalog.SourceVmID,
		SourceInstance: catalog.SourceInstance,
		Dir:            catalog.Directory,
	}
}

func snapshotRecord(ctx context.Context, q *sql.Tx, row dbgen.Snapshot) (SnapshotRecord, error) {
	record := catalogSnapshotRecord(row)
	if row.ManifestHash.Valid {
		step, err := LoadCaptureInTx(ctx, q, row.CaptureOperationID)
		if err != nil {
			return record, err
		}
		source, err := step.Publication(row.TenantID)
		if err != nil {
			return record, err
		}
		record.Manifest = source.Snapshot.Manifest
		if !reflect.DeepEqual(record, source.Snapshot) || ManifestHash(record.Manifest) != row.ManifestHash {
			return record, fmt.Errorf("snapshot manifest differs from its capture")
		}
	}
	return record, nil
}

func LoadOwnedSnapshot(ctx context.Context, query store.TransactionalDB, tenant, id string) (SnapshotRecord, error) {
	return store.WithReadTx(ctx, query, func(tx *sql.Tx) (SnapshotRecord, error) {
		var record SnapshotRecord
		row, err := dbgen.New(tx).GetTenantSnapshotWithOwner(ctx, dbgen.GetTenantSnapshotWithOwnerParams{
			ID:       id,
			TenantID: tenant,
		})
		if err != nil {
			return record, err
		}
		record, err = snapshotRecord(ctx, tx, row)
		if err != nil {
			return record, err
		}
		if record.ID != id || record.TenantID != tenant {
			return record, fmt.Errorf("snapshot provenance inconsistent")
		}
		return record, nil
	})
}

// SnapshotRootsInTx enumerates catalog roots in the same database view as their GC holders.
func (proofs SnapshotProofs) SnapshotRootsInTx(ctx context.Context, tx *sql.Tx) ([]SnapshotRoot, error) {
	rows, err := dbgen.New(tx).ListSnapshots(ctx)
	if err != nil {
		return nil, err
	}
	var roots []SnapshotRoot
	for _, row := range rows {
		root := SnapshotRoot{
			ID:        row.ID,
			Directory: row.Directory,
			Hash:      row.RecordHash,
			Published: row.Published == 1,
			Deleting:  row.Deleting != 0,
		}
		if root.Published || root.Deleting {
			if _, err := snapshotRecord(ctx, tx, row); err != nil {
				return nil, err
			}
		} else {
			capture, err := LoadCaptureInTx(ctx, tx, row.CaptureOperationID)
			if err != nil {
				return nil, err
			}
			// Before publication, this catalog row belongs to the original capture
			// or its failure cleanup. Only its exact untouched intent may be deferred.
			pending := row.SourceKind == "capture" && !row.ManifestHash.Valid && row.RecordHash == "" && capture.Status != "succeeded" && reflect.DeepEqual(capture.Input.Snapshot, catalogSnapshotRecord(row))
			if !pending {
				source, err := proofs.settledCapture(row, capture)
				if err != nil {
					return nil, err
				}
				root.Capture = &source
			}
		}
		roots = append(roots, root)
	}
	return roots, nil
}

// CountSnapshotSourceLeases counts the operation steps that currently pin the snapshot as a source.
func CountSnapshotSourceLeases(ctx context.Context, query store.DBTX, snapshotID string) (int64, error) {
	return dbgen.New(query).CountSnapshotSourceLeases(ctx, snapshotID)
}

// Backings enumerates explicit retained users. No name or current VM query
// substitutes for their immutable material and lease handoff proof.
func (proofs SnapshotProofs) Backings(ctx context.Context, tx *sql.Tx, source SnapshotSource) ([]ResourceStep, error) {
	holders, err := SnapshotBackingHolders(ctx, tx, source.Snapshot.ID)
	if err != nil {
		return nil, err
	}
	var result []ResourceStep
	if len(holders) == 0 {
		return result, nil
	}
	for _, holder := range holders {
		step, err := LoadResourceStepInTx(ctx, tx, holder)
		if err != nil {
			return nil, err
		}
		if err = ValidateResourceStep(proofs.directory, step); err != nil {
			return nil, err
		}
		if step.Input.Restore == nil || !reflect.DeepEqual(*step.Input.Restore, source) || step.OperationID != holder || step.Input.BackingHolder == "" || !step.State.BackingReady {
			return nil, fmt.Errorf("snapshot retained backing history changed")
		}
		if err = proofs.RestoreRelations(ctx, tx, step); err != nil {
			return nil, err
		}
		result = append(result, step)
	}
	return result, nil
}

func BackingRoots(ctx context.Context, query store.DBTX) ([]string, error) {
	return dbgen.New(query).ListBackingPaths(ctx)
}

// SourceLease pins a source publication for one frozen operation step.
type SourceLease struct {
	SnapshotID  string
	OperationID string
	StepKey     string
}

func SourceLeases(ctx context.Context, query store.DBTX) ([]SourceLease, error) {
	rows, err := dbgen.New(query).ListSourceLeases(ctx)
	if err != nil {
		return nil, err
	}
	var leases []SourceLease
	for _, row := range rows {
		leases = append(leases, SourceLease{
			SnapshotID:  row.SnapshotID,
			OperationID: row.OperationID,
			StepKey:     row.StepKey,
		})
	}
	return leases, nil
}

// Source pinning follows the caller's frozen parent/source proof. The lease row
// itself is the dependency: a reading step is the holder until the same
// transaction replaces the lease with the long-lived backing.
func PinSnapshotSource(ctx context.Context, tx *sql.Tx, lease SourceLease) error {
	return store.RequireOne(dbgen.New(tx).InsertSourceLease(ctx, dbgen.InsertSourceLeaseParams{
		SnapshotID:  lease.SnapshotID,
		OperationID: lease.OperationID,
		StepKey:     lease.StepKey,
	}))
}

// VerifySnapshotSourceLease checks the frozen step's active lease in the transaction
// admitting its reader. A different holder cannot authorize that admission.
func VerifySnapshotSourceLease(ctx context.Context, tx *sql.Tx, lease SourceLease) error {
	count, err := dbgen.New(tx).CountSourceLease(ctx, dbgen.CountSourceLeaseParams{
		SnapshotID:  lease.SnapshotID,
		OperationID: lease.OperationID,
		StepKey:     lease.StepKey,
	})
	if err != nil {
		return err
	}
	if count != 1 {
		return fmt.Errorf("%w: step %s/%s lacks its source lease for %s", errs.ErrManualRecovery, lease.OperationID, lease.StepKey, lease.SnapshotID)
	}
	return nil
}

// Release requires the caller's completed handoff or reclamation proof; absence
// of a lease is not accepted as evidence that another path discharged it.
func ReleaseSnapshotSource(ctx context.Context, tx *sql.Tx, lease SourceLease) error {
	return store.RequireOne(dbgen.New(tx).DeleteSourceLease(ctx, dbgen.DeleteSourceLeaseParams{
		SnapshotID:  lease.SnapshotID,
		OperationID: lease.OperationID,
		StepKey:     lease.StepKey,
	}))
}

// ListPublishedSnapshots enumerates one tenant's published snapshot ids.
func ListPublishedSnapshots(ctx context.Context, query store.DBTX, tenantID string) ([]string, error) {
	rows, err := dbgen.New(query).ListSnapshots(ctx)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, row := range rows {
		if row.TenantID == tenantID && row.Published == 1 {
			out = append(out, row.ID)
		}
	}
	return out, nil
}
