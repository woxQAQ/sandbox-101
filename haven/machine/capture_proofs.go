package machine

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/image"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/machine/internal/dbgen"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/quota"
)

// CaptureCleanupTarget identifies the exact source instance and the retained
// cleanup state expected at this transaction boundary.
type CaptureCleanupTarget struct {
	VMID     string
	Instance string
	Status   string
}

// CaptureCleanupProof checks historical publication separately from the current
// cleanup destination. Publication never by itself retires raw VMM output.
func CaptureCleanupProof(ctx context.Context, tx *sql.Tx, step CaptureStep, target CaptureCleanupTarget) error {
	vm, instance, status := target.VMID, target.Instance, target.Status
	current, err := LoadCaptureInTx(ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(current, step) || step.Status != "succeeded" || step.State.Phase != "complete" || step.State.ResumeRequired || !step.State.Materialized || !step.State.ArtifactsSynced || !loom.CompleteCaptureFiles(step.State.Files) || step.State.Boundary == nil || step.Input.Source.Candidate != vm || step.Input.Request.ExpectedInstance != instance {
		return fmt.Errorf("raw capture lacks frozen publication proof")
	}
	r := step.Input.Source.Input.Resource
	if step.State.Boundary.Path != filepath.Join(r.Dir, "capture", step.OperationID) {
		return fmt.Errorf("raw capture boundary differs from historical source")
	}
	body, err := dbgen.New(tx).CleanupBody(ctx, dbgen.CleanupBodyParams{
		ID:           "capture:" + step.OperationID,
		OperationID:  step.OperationID,
		ResourceKind: "capture",
		ResourceID:   vm,
		Status:       status,
	})
	if err != nil {
		return err
	}
	if body != step.Hash {
		return fmt.Errorf("raw capture cleanup input changed")
	}
	count, err := CountStepImageHolder(ctx, tx, step.OperationID, r.Config.Image)
	if err != nil || count != 1 {
		return fmt.Errorf("raw capture image dependency missing: %v", err)
	}
	if count, err = countVMSourceCaptureStep(ctx, tx, vm, step.OperationID); err != nil || count != 1 {
		return fmt.Errorf("raw capture source VM holder missing: %v", err)
	}
	return nil
}

// loadPendingReleaseCaptures loads and verifies the captures still pending
// cleanup for a released VM; it performs no deletion.
func loadPendingReleaseCaptures(ctx context.Context, tx *sql.Tx, vm, instance string) ([]CaptureStep, error) {
	ids, err := vmCaptureSteps(ctx, tx, vm)
	if err != nil {
		return nil, err
	}
	var captures []CaptureStep
	for _, id := range ids {
		step, err := LoadCaptureInTx(ctx, tx, id)
		if err != nil {
			return nil, err
		}
		if err = CaptureCleanupProof(ctx, tx, step, CaptureCleanupTarget{
			VMID:     vm,
			Instance: instance,
			Status:   "pending",
		}); err != nil {
			return nil, err
		}
		captures = append(captures, step)
	}
	return captures, nil
}

func checkTransferredCaptures(ctx context.Context, tx *sql.Tx, step ResourceStep) error {
	seen := map[string]bool{}
	for _, capture := range step.Input.Captures {
		if seen[capture.OperationID] {
			return fmt.Errorf("duplicate capture cleanup destination")
		}
		seen[capture.OperationID] = true
		if capture.Input.Request.TenantID != step.Input.TenantID || capture.Input.Request.SandboxID != step.Input.SandboxID {
			return fmt.Errorf("capture cleanup tenant or sandbox changed")
		}
		if err := CaptureCleanupProof(ctx, tx, capture, CaptureCleanupTarget{
			VMID:     step.Candidate,
			Instance: step.ExpectedInstance,
			Status:   "transferred",
		}); err != nil {
			return err
		}
	}
	count, err := dbgen.New(tx).CleanupResourceCount(ctx, dbgen.CleanupResourceCountParams{
		ResourceKind: "capture",
		ResourceID:   step.Candidate,
		Status:       "transferred",
	})

	if err != nil || count != int64(len(seen)) {
		return fmt.Errorf("capture cleanup handoff differs from frozen release: %v", err)
	}
	return nil
}

func captureBoundaries(step ResourceStep) []loom.CaptureBoundary {
	var boundaries []loom.CaptureBoundary
	for _, capture := range step.Input.Captures {
		if capture.State.Boundary != nil {
			boundaries = append(boundaries, *capture.State.Boundary)
		}
	}
	return boundaries
}

func (c *Captures) captureProof(ctx context.Context, tx *sql.Tx, step CaptureStep) (VMRecord, error) {
	input := step.Input
	source := input.Source
	var empty VMRecord
	if err := c.validateStep(source); err != nil {
		return empty, err
	}
	if (source.Action != "cold_start" && source.Action != "clone") || source.Status != "succeeded" || source.State.Witness == "" || source.State.Witness != input.Request.ExpectedInstance || source.State.Witness != source.Input.Resource.Instance || source.State.Observation == nil || source.State.DiskIdentity == nil || source.Input.TenantID != input.Request.TenantID || source.Input.SandboxID != input.Request.SandboxID {
		return empty, fmt.Errorf("capture frozen source witness missing")
	}
	historical, err := LoadResourceStepInTx(ctx, tx, source.OperationID)
	if err != nil {
		return empty, err
	}
	if !reflect.DeepEqual(historical, source) {
		return empty, fmt.Errorf("capture historical source changed")
	}
	publication := input.Snapshot
	if publication.OperationID != step.OperationID || publication.SourceVM != source.Candidate || publication.SourceInstance != source.State.Witness || publication.TenantID != input.Request.TenantID || publication.Dir != filepath.Join(c.store.Directory, "snapshots", publication.ID) || publication.Manifest != nil {
		return empty, fmt.Errorf("capture destination changed")
	}
	sandboxRecord, err := c.collaborator.ReadSandbox(ctx, tx, input.Request.SandboxID, input.Request.TenantID)
	if err != nil {
		return empty, err
	}
	if !reflect.DeepEqual(sandboxRecord, input.Sandbox) || sandboxRecord.VMID != source.Candidate || sandboxRecord.Instance != source.State.Witness || sandboxRecord.SourceOperation != source.OperationID || (sandboxRecord.State != "provisioning" && sandboxRecord.State != "running") {
		return empty, fmt.Errorf("capture sandbox ownership changed")
	}
	var currentMachine VMRecord
	current, err := LoadOwnershipInTx(ctx, tx, source.Candidate)
	if err != nil {
		return currentMachine, err
	}
	currentMachine = current.Record
	if !current.Owned || current.Instance != source.State.Witness || current.Owner != step.OperationID || current.State != "running" || currentMachine.Deleting || !currentMachine.Verified || !currentMachine.AgentReady || !reflect.DeepEqual(currentMachine.Resource, source.Input.Resource) {
		return currentMachine, fmt.Errorf("capture current instance ownership changed")
	}
	projection, err := operation.NewInTx(tx).LoadProjectionSource(ctx, step.OperationID)
	if err != nil {
		return currentMachine, err
	}
	result := projection.Result
	if !projection.Request.Equal(input.Request.operationRequest()) || projection.ScopeKind != "tenant" || projection.ScopeID != input.Request.TenantID || operation.IsTerminal(projection.Status) || result.SnapshotID != publication.ID || result.VMID != source.Candidate || result.SandboxID != sandboxRecord.ID {
		return currentMachine, fmt.Errorf("capture parent identity changed")
	}
	var record SnapshotRecord
	stored, err := dbgen.New(tx).GetCapture(ctx, dbgen.GetCaptureParams{
		ID:         publication.ID,
		SourceVmID: source.Candidate,
	})
	if err != nil {
		return currentMachine, err
	}
	if record, err = snapshotRecord(ctx, tx, stored); err != nil {
		return currentMachine, err
	}
	if stored.Published != 0 || stored.Deleting != 0 || !reflect.DeepEqual(record, publication) {
		return currentMachine, fmt.Errorf("capture unpublished destination changed")
	}
	if err = VerifyVersion(ctx, tx, source); err != nil {
		return currentMachine, err
	}
	manifest, err := image.LoadManifestInTx(ctx, tx, source.Input.Resource.Config.Image)
	if err != nil || !reflect.DeepEqual(manifest, source.Input.Image) {
		return currentMachine, fmt.Errorf("capture source image publication changed: %v", err)
	}
	shape := currentMachine.Resource.Config.Shape
	if count, err := countSnapshotHostCharge(ctx, tx, publication.ID, (2*shape.MemoryMiB+shape.DiskMiB+224)<<20); err != nil || count != 1 {
		return currentMachine, fmt.Errorf("capture responsibility missing: %v", err)
	}
	checks := []func() (int64, error){
		func() (int64, error) {
			return quota.CountStorageCost(ctx, tx, quota.CostIdentity{
				TenantID:        publication.TenantID,
				Kind:            "vm_disk",
				Key:             source.Candidate,
				SourceOperation: source.OperationID,
			}, shape.DiskMiB)
		},
		func() (int64, error) {
			return CountVMOwnerHolders(ctx, tx, source.Candidate)
		},
		func() (int64, error) {
			return quota.CountMatchingCost(ctx, tx, quota.Cost{
				CostIdentity: quota.CostIdentity{
					TenantID:        publication.TenantID,
					Kind:            "pending_storage",
					Key:             step.OperationID + ":capture",
					SourceOperation: step.OperationID,
				},
				StorageMiB: shape.MemoryMiB + shape.DiskMiB,
			})
		},
		func() (int64, error) {
			return CountCostHolder(ctx, tx, quota.CostIdentity{
				TenantID:        publication.TenantID,
				Kind:            "pending_storage",
				Key:             step.OperationID + ":capture",
				SourceOperation: step.OperationID,
			}, CostHolder{
				Kind: "engine_dependency",
				ID:   step.OperationID + ":capture",
			})
		},
		func() (int64, error) {
			return countVMSourceCaptureStep(ctx, tx, source.Candidate, step.OperationID)
		},
		func() (int64, error) {
			return CountStepImageHolder(ctx, tx, step.OperationID, currentMachine.Resource.Config.Image)
		},
	}
	for _, check := range checks {
		if count, err := check(); err != nil || count != 1 {
			return currentMachine, fmt.Errorf("capture responsibility missing: %v", err)
		}
	}
	owners, err := countCaptureOwnerInTx(ctx, tx, publication.ID, publication.TenantID, step.OperationID)
	if err != nil || owners != 1 {
		return currentMachine, fmt.Errorf("capture responsibility missing: %v", err)
	}
	return currentMachine, nil
}

// countCaptureOwnerInTx proves the original capture operation froze exactly
// this snapshot identity and tenant. The snapshots row is hard-deleted at
// retirement, so the durable ownership proof is the capture step's immutable
// input rather than a retained catalog row.
func countCaptureOwnerInTx(ctx context.Context, tx *sql.Tx, snapshotID, tenantID, captureOperationID string) (int64, error) {
	capture, err := LoadCaptureInTx(ctx, tx, captureOperationID)
	if err != nil {
		return 0, err
	}
	if capture.Input.Snapshot.ID != snapshotID || capture.Input.Request.TenantID != tenantID {
		return 0, nil
	}
	return 1, nil
}
