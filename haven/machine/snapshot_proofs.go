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

// LoadForRestore verifies the tenant's published snapshot and its compatibility with
// this host's backend, CPU and architecture.
func (proofs SnapshotProofs) LoadForRestore(ctx context.Context, query store.DBTX, tenant, id string) (SnapshotSource, error) {
	var source SnapshotSource
	row, err := dbgen.New(query).GetTenantSnapshotWithOwner(ctx, dbgen.GetTenantSnapshotWithOwnerParams{
		ID:       id,
		TenantID: tenant,
	})
	if err != nil {
		return source, err
	}
	if source.Snapshot, err = snapshotRecord(ctx, query, row.Snapshot); err != nil {
		return source, err
	}
	if row.Snapshot.Published != 1 || row.Snapshot.Deleting != 0 || row.SourceKind != "capture" || source.Snapshot.ID != id || source.Snapshot.TenantID != tenant || source.Snapshot.OperationID != row.SourceOperationID || source.Snapshot.Manifest == nil {
		return source, fmt.Errorf("%w: snapshot publication/provenance incomplete", errs.ErrManualRecovery)
	}
	capture, err := LoadCapture(ctx, query, row.SourceOperationID)
	if errors.Is(err, sql.ErrNoRows) {
		return source, fmt.Errorf("%w: snapshot publication lacks its capture step", errs.ErrManualRecovery)
	}
	if err != nil {
		return source, err
	}
	if capture.State.Boundary == nil {
		return source, fmt.Errorf("capture lacks snapshot directory identity")
	}
	source.CaptureOperation = row.SourceOperationID
	source.CaptureHash = capture.Hash
	source.SnapshotDirIdentity = capture.State.Boundary.SnapshotDirIdentity
	if err = proofs.ValidateRestoreSource(source, tenant, capture); err != nil {
		return source, err
	}
	return source, nil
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
	if manifest.Backend != proofs.backend.Compatibility() || manifest.CPU != host.CPUIdentity() || manifest.Architecture != runtime.GOARCH {
		return fmt.Errorf("%w: restore backend/CPU mismatch", errs.ErrIncompatible)
	}
	return nil
}

// LoadForDelete verifies the tenant's published snapshot before deletion.
func (proofs SnapshotProofs) LoadForDelete(ctx context.Context, query store.DBTX, tenant, id string) (SnapshotSource, error) {
	var source SnapshotSource
	row, err := dbgen.New(query).GetTenantSnapshotWithOwner(ctx, dbgen.GetTenantSnapshotWithOwnerParams{
		ID:       id,
		TenantID: tenant,
	})
	if err != nil {
		return source, err
	}
	if source.Snapshot, err = snapshotRecord(ctx, query, row.Snapshot); err != nil {
		return source, err
	}
	capture, err := LoadCapture(ctx, query, row.SourceOperationID)
	if err != nil {
		return source, err
	}
	if row.Snapshot.Published != 1 || row.Snapshot.Deleting != 0 || row.SourceKind != "capture" || capture.State.Boundary == nil || source.Snapshot.ID != id {
		return source, fmt.Errorf("snapshot delete requires unmarked published capture")
	}
	source.CaptureOperation = row.SourceOperationID
	source.CaptureHash = capture.Hash
	source.SnapshotDirIdentity = capture.State.Boundary.SnapshotDirIdentity
	return source, proofs.ValidateSnapshotPublication(source, tenant, capture)
}
