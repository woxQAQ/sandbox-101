package sandbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/internal/image"
	"github.com/woxQAQ/haven/internal/loom/storage"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/workflow"
)

func loadPendingReleaseCaptures(ctx context.Context, tx *sql.Tx, vm, instance string) ([]machine.CaptureStep, error) {
	ids, err := machine.VMCaptureSteps(ctx, tx, vm)
	if err != nil {
		return nil, err
	}
	var captures []machine.CaptureStep
	for _, id := range ids {
		step, err := machine.LoadCaptureInTx(ctx, tx, id)
		if err != nil {
			return nil, err
		}
		if err = machine.CaptureCleanupProof(ctx, tx, step, machine.CaptureCleanupTarget{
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

func checkTransferredCaptures(ctx context.Context, tx *sql.Tx, step machine.ResourceStep) error {
	seen := map[string]bool{}
	for _, capture := range step.Input.Captures {
		if seen[capture.OperationID] {
			return fmt.Errorf("duplicate capture cleanup destination")
		}
		seen[capture.OperationID] = true
		if capture.Input.Request.TenantID != step.Input.TenantID || capture.Input.Request.SandboxID != step.Input.SandboxID {
			return fmt.Errorf("capture cleanup tenant or sandbox changed")
		}
		if err := machine.CaptureCleanupProof(ctx, tx, capture, machine.CaptureCleanupTarget{
			VMID:     step.Candidate,
			Instance: step.ExpectedInstance,
			Status:   "transferred",
		}); err != nil {
			return err
		}
	}
	count, err := machine.CleanupResourceCount(ctx, tx, "capture", step.Candidate, "transferred")
	if err != nil || count != int64(len(seen)) {
		return fmt.Errorf("capture cleanup handoff differs from frozen release: %v", err)
	}
	return nil
}

func captureBoundaries(step machine.ResourceStep) []storage.CaptureBoundary {
	var boundaries []storage.CaptureBoundary
	for _, capture := range step.Input.Captures {
		if capture.State.Boundary != nil {
			boundaries = append(boundaries, *capture.State.Boundary)
		}
	}
	return boundaries
}

func (c *Captures) captureProof(ctx context.Context, tx *sql.Tx, step machine.CaptureStep) (machine.VMRecord, error) {
	input := step.Input
	source := input.Source
	var empty machine.VMRecord
	if err := c.validateStep(source); err != nil {
		return empty, err
	}
	if (source.Action != "cold_start" && source.Action != "clone") || source.Status != "succeeded" || source.State.Witness == "" || source.State.Witness != input.Request.ExpectedInstance || source.State.Witness != source.Input.Resource.Instance || source.State.Observation == nil || source.State.DiskIdentity == nil || source.Input.TenantID != input.Request.TenantID || source.Input.SandboxID != input.Request.SandboxID {
		return empty, fmt.Errorf("capture frozen source witness missing")
	}
	historical, err := machine.LoadResourceStepInTx(ctx, tx, source.OperationID)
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
	sandboxRecord, err := LoadSandbox(ctx, tx, input.Request.SandboxID, input.Request.TenantID)
	if err != nil {
		return empty, err
	}
	var frozenSandbox SandboxRecord
	if err := json.Unmarshal(input.Owner, &frozenSandbox); err != nil {
		return empty, fmt.Errorf("capture frozen owner invalid: %w", err)
	}
	if !reflect.DeepEqual(sandboxRecord, frozenSandbox) || sandboxRecord.VMID != source.Candidate || sandboxRecord.Instance != source.State.Witness || sandboxRecord.SourceOperation != source.OperationID || (sandboxRecord.State != "provisioning" && sandboxRecord.State != "running") {
		return empty, fmt.Errorf("capture sandbox ownership changed")
	}
	var currentMachine machine.VMRecord
	current, err := machine.LoadOwnershipInTx(ctx, tx, source.Candidate)
	if err != nil {
		return currentMachine, err
	}
	currentMachine = current.Record
	if !current.Owned || current.Instance != source.State.Witness || current.Owner != step.OperationID || current.State != "running" || currentMachine.Deleting || !currentMachine.Verified || !currentMachine.AgentReady || !reflect.DeepEqual(currentMachine.Resource, source.Input.Resource) {
		return currentMachine, fmt.Errorf("capture current instance ownership changed")
	}
	projection, err := workflow.NewInTx(tx).LoadProjectionSource(ctx, step.OperationID)
	if err != nil {
		return currentMachine, err
	}
	result := projection.Result
	if !projection.Request.Equal(input.Request.OperationRequest()) || projection.ScopeKind != "tenant" || projection.ScopeID != input.Request.TenantID || workflow.IsTerminal(projection.Status) || result.SnapshotID != publication.ID || result.VMID != source.Candidate || result.SandboxID != sandboxRecord.ID {
		return currentMachine, fmt.Errorf("capture parent identity changed")
	}
	record, deleting, published, err := machine.GetCaptureSnapshot(ctx, tx, publication.ID, source.Candidate)
	if err != nil {
		return currentMachine, err
	}
	if published || deleting || !reflect.DeepEqual(record, publication) {
		return currentMachine, fmt.Errorf("capture unpublished destination changed")
	}
	if err = machine.VerifyVersion(ctx, tx, source); err != nil {
		return currentMachine, err
	}
	manifest, err := image.LoadManifestInTx(ctx, tx, source.Input.Resource.Config.Image)
	if err != nil || !reflect.DeepEqual(manifest, source.Input.Image) {
		return currentMachine, fmt.Errorf("capture source image publication changed: %v", err)
	}
	shape := currentMachine.Resource.Config.Shape
	if count, err := machine.CountSnapshotHostCharge(ctx, tx, publication.ID, (2*shape.MemoryMiB+shape.DiskMiB+224)<<20); err != nil || count != 1 {
		return currentMachine, fmt.Errorf("capture responsibility missing: %v", err)
	}
	checks := []func() (int64, error){
		func() (int64, error) {
			return tenant.CountStorageCost(ctx, tx, tenant.CostIdentity{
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
			return tenant.CountMatchingCost(ctx, tx, tenant.Cost{
				CostIdentity: tenant.CostIdentity{
					TenantID:        publication.TenantID,
					Kind:            "pending_storage",
					Key:             step.OperationID + ":capture",
					SourceOperation: step.OperationID,
				},
				StorageMiB: shape.MemoryMiB + shape.DiskMiB,
			})
		},
		func() (int64, error) {
			return CountCostHolder(ctx, tx, tenant.CostIdentity{
				TenantID:        publication.TenantID,
				Kind:            "pending_storage",
				Key:             step.OperationID + ":capture",
				SourceOperation: step.OperationID,
			}, machine.CostHolder{
				Kind: "engine_dependency",
				ID:   step.OperationID + ":capture",
			})
		},
		func() (int64, error) {
			return machine.CountVMSourceCaptureStep(ctx, tx, source.Candidate, step.OperationID)
		},
		func() (int64, error) {
			return machine.CountStepImageHolder(ctx, tx, step.OperationID, currentMachine.Resource.Config.Image)
		},
	}
	for _, check := range checks {
		if count, err := check(); err != nil || count != 1 {
			return currentMachine, fmt.Errorf("capture responsibility missing: %v", err)
		}
	}
	owners, err := machine.CountCaptureOwnerInTx(ctx, tx, publication.ID, publication.TenantID, step.OperationID)
	if err != nil || owners != 1 {
		return currentMachine, fmt.Errorf("capture responsibility missing: %v", err)
	}
	return currentMachine, nil
}
