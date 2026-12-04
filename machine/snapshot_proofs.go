package machine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"runtime"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/loom/host"
	loomtypes "github.com/woxQAQ/haven/loom/types"
	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/store"
)

// SnapshotProofs verifies frozen publication history using the caller's database
// snapshot. Compatibility is an observation; this component performs no effects.
type SnapshotProofs struct {
	directory string
	backend   loomtypes.SnapshotCompatibility
}

func NewSnapshotProofs(directory string, backend loomtypes.SnapshotCompatibility) SnapshotProofs {
	return SnapshotProofs{
		directory: directory,
		backend:   backend,
	}
}

func (proofs SnapshotProofs) ValidateResource(step ResourceStep) error {
	return ValidateResourceStep(proofs.directory, step)
}

// LoadPublishedRestoreSource resolves a tenant's public reference and verifies its capture.
func (proofs SnapshotProofs) LoadPublishedRestoreSource(ctx context.Context, db store.TransactionalDB, tenantID, snapshotID string) (SnapshotSource, error) {
	return store.WithReadTx(ctx, db, func(tx *sql.Tx) (SnapshotSource, error) {
		return proofs.LoadPublishedRestoreSourceInTx(ctx, tx, tenantID, snapshotID)
	})
}

// LoadPublishedRestoreSourceInTx checks publication in the transaction that admits a new reader.
func (proofs SnapshotProofs) LoadPublishedRestoreSourceInTx(ctx context.Context, tx *sql.Tx, tenantID, snapshotID string) (SnapshotSource, error) {
	published, err := SnapshotPublished(ctx, tx, tenantID, snapshotID)
	if err != nil {
		return SnapshotSource{}, err
	}
	if !published {
		return SnapshotSource{}, errs.ErrNotFound
	}
	return proofs.LoadSnapshotSourceForRestoreInTx(ctx, tx, tenantID, snapshotID)
}

// LoadSnapshotSourceForRestore verifies a tenant's capture and host compatibility.
// Internal restores establish authority through their owning resource or workflow.
func (proofs SnapshotProofs) LoadSnapshotSourceForRestore(ctx context.Context, db store.TransactionalDB, tenantID, snapshotID string) (SnapshotSource, error) {
	return store.WithReadTx(ctx, db, func(tx *sql.Tx) (SnapshotSource, error) {
		return proofs.LoadSnapshotSourceForRestoreInTx(ctx, tx, tenantID, snapshotID)
	})
}

func (proofs SnapshotProofs) LoadSnapshotSourceForRestoreInTx(ctx context.Context, tx *sql.Tx, tenantID, snapshotID string) (SnapshotSource, error) {
	source, err := proofs.loadRestoreSourceMetadataInTx(ctx, tx, tenantID, snapshotID)
	if err != nil {
		return source, err
	}
	return source, proofs.CheckRestoreHostCompatibility(source)
}

func (proofs SnapshotProofs) loadRestoreSourceMetadataInTx(ctx context.Context, tx *sql.Tx, tenantID, snapshotID string) (SnapshotSource, error) {
	var source SnapshotSource
	ownedSnapshot, err := dbgen.New(tx).GetTenantSnapshotWithOwner(ctx, dbgen.GetTenantSnapshotWithOwnerParams{
		ID:       snapshotID,
		TenantID: tenantID,
	})
	if err != nil {
		return source, err
	}
	catalog := ownedSnapshot
	switch {
	case catalog.TenantID != tenantID:
		return source, fmt.Errorf("%w: snapshot tenant differs from its owner", errs.ErrManualRecovery)
	case catalog.SourceKind != "capture":
		return source, fmt.Errorf("%w: snapshot owner source is %q, restore requires a capture", errs.ErrIncompatible, catalog.SourceKind)
	case catalog.Deleting != 0:
		return source, fmt.Errorf("%w: snapshot is being deleted", errs.ErrConflict)
	}
	// Restore material access is tenant-gated here; the public reference gate
	// (claim, fork by checkpoint, warm supply) checks the published entry.
	capture, err := LoadCaptureInTx(ctx, tx, catalog.CaptureOperationID)
	if errors.Is(err, sql.ErrNoRows) {
		return source, fmt.Errorf("%w: published snapshot lacks its capture step", errs.ErrManualRecovery)
	}
	if err != nil {
		return source, err
	}
	return proofs.settledCapture(catalog, capture)
}

// ValidateSnapshotPublication binds the frozen publication to its original capture and store path.
func (proofs SnapshotProofs) ValidateSnapshotPublication(source SnapshotSource, tenant string, capture CaptureStep) error {
	expected, err := capture.Publication(tenant)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(source, expected) || source.Snapshot.Dir != filepath.Join(proofs.directory, "snapshots", source.Snapshot.ID) {
		return fmt.Errorf("%w: snapshot publication differs from its original capture", errs.ErrManualRecovery)
	}
	return nil
}

func (proofs SnapshotProofs) ValidateRestoreSource(source SnapshotSource, tenant string, capture CaptureStep) error {
	if err := proofs.ValidateSnapshotPublication(source, tenant, capture); err != nil {
		return err
	}
	return proofs.CheckRestoreHostCompatibility(source)
}

// CheckRestoreHostCompatibility compares a verified publication with the current host.
func (proofs SnapshotProofs) CheckRestoreHostCompatibility(source SnapshotSource) error {
	manifest := source.Snapshot.Manifest
	if backend := proofs.backend.Compatibility(); manifest.Backend != backend {
		return fmt.Errorf("%w: snapshot backend %q differs from host backend %q", errs.ErrIncompatible, manifest.Backend, backend)
	}
	if manifest.CPU != host.CPUIdentity() {
		return fmt.Errorf("%w: snapshot CPU identity differs from host CPU identity", errs.ErrIncompatible)
	}
	if manifest.Architecture != runtime.GOARCH {
		return fmt.Errorf("%w: snapshot architecture %q differs from host architecture %q", errs.ErrIncompatible, manifest.Architecture, runtime.GOARCH)
	}
	return nil
}

// LoadPublishedForDelete verifies the tenant's still-published snapshot before
// a checkpoint delete retires the public entry. Physical deletion of an
// already unpublished snapshot verifies LoadCapturePublication instead.
func (proofs SnapshotProofs) LoadPublishedForDelete(ctx context.Context, db store.TransactionalDB, tenant, id string) (SnapshotSource, error) {
	return store.WithReadTx(ctx, db, func(tx *sql.Tx) (SnapshotSource, error) {
		return proofs.LoadPublishedForDeleteInTx(ctx, tx, tenant, id)
	})
}

// LoadCapturePublicationInTx verifies a captured snapshot's durable proof
// without requiring the public entry; builds publish their own flag after.
func (proofs SnapshotProofs) LoadCapturePublicationInTx(ctx context.Context, query *sql.Tx, tenant, id string) (SnapshotSource, error) {
	var source SnapshotSource
	ownedSnapshot, err := dbgen.New(query).GetTenantSnapshotWithOwner(ctx, dbgen.GetTenantSnapshotWithOwnerParams{
		ID:       id,
		TenantID: tenant,
	})
	if err != nil {
		return source, err
	}
	capture, err := LoadCaptureInTx(ctx, query, ownedSnapshot.CaptureOperationID)
	if err != nil {
		return source, err
	}
	return proofs.settledCapture(ownedSnapshot, capture)
}

// settledCapture binds the capture's historical material and inode to the live catalog row.
func (proofs SnapshotProofs) settledCapture(row dbgen.Snapshot, capture CaptureStep) (SnapshotSource, error) {
	source, err := capture.Publication(row.TenantID)
	if err != nil {
		return SnapshotSource{}, err
	}
	record := catalogSnapshotRecord(row)
	record.Manifest = source.Snapshot.Manifest
	if row.Deleting != 0 || row.SourceKind != "capture" || record.Dir != filepath.Join(proofs.directory, "snapshots", row.ID) {
		return SnapshotSource{}, fmt.Errorf("%w: snapshot catalog lacks a settled capture at its original path", errs.ErrManualRecovery)
	}
	if !reflect.DeepEqual(record, source.Snapshot) || manifestHash(record.Manifest) != row.ManifestHash || workflow.Digest(workflow.Encode(record)) != row.RecordHash {
		return SnapshotSource{}, fmt.Errorf("%w: snapshot catalog differs from its settled capture", errs.ErrManualRecovery)
	}
	return source, nil
}

func (proofs SnapshotProofs) LoadPublishedForDeleteInTx(ctx context.Context, query *sql.Tx, tenant, id string) (SnapshotSource, error) {
	var source SnapshotSource
	ownedSnapshot, err := dbgen.New(query).GetTenantSnapshotWithOwner(ctx, dbgen.GetTenantSnapshotWithOwnerParams{
		ID:       id,
		TenantID: tenant,
	})
	if err != nil {
		return source, err
	}
	if ownedSnapshot.Published != 1 {
		return source, fmt.Errorf("checkpoint delete requires a published capture")
	}
	capture, err := LoadCaptureInTx(ctx, query, ownedSnapshot.CaptureOperationID)
	if err != nil {
		return source, err
	}
	return proofs.settledCapture(ownedSnapshot, capture)
}

// LoadCapturePublication verifies a settled capture in its own read transaction.
func (proofs SnapshotProofs) LoadCapturePublication(ctx context.Context, db store.TransactionalDB, tenant, id string) (SnapshotSource, error) {
	return store.WithReadTx(ctx, db, func(tx *sql.Tx) (SnapshotSource, error) {
		return proofs.LoadCapturePublicationInTx(ctx, tx, tenant, id)
	})
}
