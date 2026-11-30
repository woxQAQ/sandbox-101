package machine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"runtime"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/loom/host"
	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/store"
)

// SnapshotProofs verifies frozen publication history using the caller's database
// snapshot. Compatibility is an observation; this component performs no effects.
type SnapshotProofs struct {
	directory string
	backend   loom.SnapshotCompatibility
}

func NewSnapshotProofs(directory string, backend loom.SnapshotCompatibility) SnapshotProofs {
	return SnapshotProofs{
		directory: directory,
		backend:   backend,
	}
}

func (proofs SnapshotProofs) ValidateResource(step ResourceStep) error {
	return ValidateResourceStep(proofs.directory, step)
}

// LoadSnapshotSourceForRestore verifies the tenant's published snapshot against its
// original capture and checks compatibility with the current host.
func (proofs SnapshotProofs) LoadSnapshotSourceForRestore(ctx context.Context, db store.TransactionalDB, tenantID, snapshotID string) (SnapshotSource, error) {
	return store.WithReadTx(ctx, db, func(tx *sql.Tx) (SnapshotSource, error) {
		return proofs.LoadSnapshotSourceForRestoreInTx(ctx, tx, tenantID, snapshotID)
	})
}

func (proofs SnapshotProofs) LoadSnapshotSourceForRestoreInTx(ctx context.Context, tx *sql.Tx, tenantID, snapshotID string) (SnapshotSource, error) {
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
	captureDirs := capture.State.Boundary
	if captureDirs == nil {
		return source, fmt.Errorf("%w: capture lacks the recorded publication directory identity", errs.ErrManualRecovery)
	}
	manifest := captureManifest(capture)
	if manifestHash(&manifest) != catalog.ManifestHash {
		return source, fmt.Errorf("%w: published snapshot manifest hash differs from its capture", errs.ErrManualRecovery)
	}
	source = SnapshotSource{
		Snapshot:            catalogSnapshotRecord(catalog),
		CaptureOperation:    capture.OperationID,
		CaptureHash:         capture.Hash,
		SnapshotDirIdentity: captureDirs.SnapshotDirIdentity,
	}
	source.Snapshot.Manifest = &manifest
	return source, proofs.ValidateRestoreSource(source, tenantID, capture)
}

func (proofs SnapshotProofs) ValidateSnapshotPublication(source SnapshotSource, tenant string, capture CaptureStep) error {
	snapshot := source.Snapshot
	if capture.Hash != source.CaptureHash || capture.OperationID != source.CaptureOperation || capture.State.Boundary == nil || capture.State.Boundary.SnapshotDirIdentity != source.SnapshotDirIdentity {
		return fmt.Errorf("snapshot source differs from capture history")
	}
	if snapshot.TenantID != tenant || capture.Input.Request.TenantID != tenant || snapshot.OperationID != capture.OperationID {
		return fmt.Errorf("snapshot publication tenant or operation differs from capture")
	}
	if capture.Status != "succeeded" || capture.State.Phase != "complete" || capture.State.ResumeRequired {
		return fmt.Errorf("snapshot capture has not completed")
	}
	if !capture.State.Captured || !capture.State.Materialized || !capture.State.ArtifactsSynced {
		return fmt.Errorf("snapshot capture lacks synchronized artifacts")
	}
	if snapshot.Manifest == nil || len(capture.State.Files) != 4 {
		return fmt.Errorf("snapshot publication lacks manifest or capture files")
	}
	expected := capture.Input.Snapshot
	expected.Manifest = snapshot.Manifest
	if !reflect.DeepEqual(expected, snapshot) || !reflect.DeepEqual(capture.State.Files, snapshot.Manifest.Files) || snapshot.Dir != filepath.Join(proofs.directory, "snapshots", snapshot.ID) {
		return fmt.Errorf("restore snapshot differs from original capture")
	}
	manifest := snapshot.Manifest
	if manifest.Format != 1 || manifest.Backend != capture.Input.Backend || manifest.CPU != capture.Input.CPU || manifest.Architecture != capture.Input.Architecture || manifest.MemoryMode != "CopyOnWrite" || manifest.PublicationMode != "IndependentInodes" || !reflect.DeepEqual(manifest.Config, capture.Input.Source.Input.Resource.Config) {
		return fmt.Errorf("%w: restore backend/CPU/shape/publication mismatch", errs.ErrIncompatible)
	}
	var image host.ImageManifest
	if err := json.Unmarshal(manifest.Image, &image); err != nil {
		return err
	}
	if !reflect.DeepEqual(image, capture.Input.Source.Input.Image) {
		return fmt.Errorf("restore image differs from historical capture")
	}
	return nil
}

func (proofs SnapshotProofs) ValidateRestoreSource(source SnapshotSource, tenant string, capture CaptureStep) error {
	if err := proofs.ValidateSnapshotPublication(source, tenant, capture); err != nil {
		return err
	}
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
	if source.Snapshot, err = snapshotRecord(ctx, query, ownedSnapshot); err != nil {
		return source, err
	}
	capture, err := LoadCaptureInTx(ctx, query, ownedSnapshot.CaptureOperationID)
	if err != nil {
		return source, err
	}
	if ownedSnapshot.Deleting != 0 || ownedSnapshot.SourceKind != "capture" || capture.State.Boundary == nil || source.Snapshot.ID != id {
		return source, fmt.Errorf("snapshot publication proof requires a settled capture")
	}
	source.CaptureOperation = ownedSnapshot.CaptureOperationID
	source.CaptureHash = capture.Hash
	source.SnapshotDirIdentity = capture.State.Boundary.SnapshotDirIdentity
	return source, proofs.ValidateSnapshotPublication(source, tenant, capture)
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
	if source.Snapshot, err = snapshotRecord(ctx, query, ownedSnapshot); err != nil {
		return source, err
	}
	capture, err := LoadCaptureInTx(ctx, query, ownedSnapshot.CaptureOperationID)
	if err != nil {
		return source, err
	}
	if ownedSnapshot.Published != 1 || ownedSnapshot.Deleting != 0 || ownedSnapshot.SourceKind != "capture" || capture.State.Boundary == nil || source.Snapshot.ID != id {
		return source, fmt.Errorf("checkpoint delete requires an unmarked published capture")
	}
	source.CaptureOperation = ownedSnapshot.CaptureOperationID
	source.CaptureHash = capture.Hash
	source.SnapshotDirIdentity = capture.State.Boundary.SnapshotDirIdentity
	return source, proofs.ValidateSnapshotPublication(source, tenant, capture)
}

// LoadCapturePublication is the transaction-free variant of the settled
// capture publication proof used by collection scans.
func (proofs SnapshotProofs) LoadCapturePublication(ctx context.Context, db store.TransactionalDB, tenant, id string) (SnapshotSource, error) {
	return store.WithReadTx(ctx, db, func(tx *sql.Tx) (SnapshotSource, error) {
		return proofs.LoadCapturePublicationInTx(ctx, tx, tenant, id)
	})
}
