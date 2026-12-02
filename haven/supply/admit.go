package supply

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"reflect"
	"time"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/image"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/loom/host"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/types"
)

// refillPoolKey identifies a (tenant, snapshot) pair in memory and in SQLite.
// Escaping the snapshot makes the last colon the field boundary and preserves
// existing keys for generated snapshot IDs, even when tenants contain colons.
func refillPoolKey(tenant, snapshot string) string {
	return tenant + ":" + url.QueryEscape(snapshot)
}

// AdmitBuild accepts one golden-snapshot build. The scratch sandbox, capture
// and release steps are owned by the same supply workflow, and completion
// publishes the captured snapshot as a tenant-referenceable entry.
func (s *Supply) AdmitBuild(ctx context.Context, principal authorization.Principal, key string, command operation.Intent) (operation.State, error) {
	var empty operation.State
	if principal.TenantID == "" || principal.SandboxID != "" || key == "" || len(key) > 256 || command.Action != "build" {
		return empty, fmt.Errorf("%w: build requires tenant authority and a key of 1..256 bytes", errs.ErrInvalid)
	}
	unlock := s.tenantIdempotencyLocks.Lock(principal.TenantID, key)
	defer unlock()
	if accepted, found, err := s.resumeIfAccepted(ctx, principal, key, command); found || err != nil {
		return accepted, err
	}
	if s.opts.Guest == nil {
		return empty, fmt.Errorf("%w: build requires guest effects", errs.ErrInvalid)
	}
	spec := ProvisionSpec{
		TenantID: principal.TenantID,
		Image:    command.Image,
		Shape:    loom.Shape(command.Shape),
		Warmup:   command.Warmup,
	}
	if err := spec.ValidateConfig(); err != nil {
		return empty, fmt.Errorf("%w: %s", errs.ErrInvalid, err)
	}
	if err := host.CheckConfig(&loom.Config{Image: spec.Image, Shape: spec.Shape}); err != nil {
		return empty, err
	}
	if err := s.opts.Backend.ValidateHostConfig(ctx, loom.Config{Image: spec.Image, Shape: spec.Shape}); err != nil {
		return empty, err
	}
	manifest, err := image.LoadManifest(ctx, s.store.Database, spec.Image)
	if errors.Is(err, sql.ErrNoRows) {
		return empty, errs.ErrNotFound
	}
	if err != nil {
		return empty, err
	}
	if err = image.VerifyFiles(manifest, filepath.Join(s.store.Directory, "images", manifest.Digest[7:])); err != nil {
		return empty, err
	}
	submitted := operation.SanitizedCommand(command)
	parent := operation.State{
		ID:     operation.NewID("op-"),
		Key:    key,
		Status: "pending",
		Result: operation.Result{
			SandboxID: operation.NewID("sandbox_"),
		},
	}
	input := SupplyInput{
		RequesterRoot:   principal.Root,
		CreatedAt:       time.Now().UTC(),
		RequestTenantID: principal.TenantID,
		Command:         submitted,
		Spec:            spec,
		SandboxID:       parent.Result.SandboxID,
	}
	link := &SupplyAdmission{
		Parent:     parent,
		Input:      input,
		Submitted:  &submitted,
		CallerRole: operation.CallerRole(principal),
		Role:       "cold",
	}
	request := machine.FreshRequest{
		TenantID: spec.TenantID,
		Key:      parent.ID + ":cold",
		Image:    spec.Image,
		Shape:    types.Shape(spec.Shape),
	}
	operationRequest := machine.NewProvisionOperationRequest(request, nil)
	child, err := s.provisioning.AdmitBare(ctx, ProvisionRequest{
		TenantID:         spec.TenantID,
		Key:              request.Key,
		OperationRequest: operationRequest,
		Spec:             spec,
		Image:            manifest,
	}, BareTarget{
		NewSandboxID: input.SandboxID,
		Budget: &quota.SlotBudget{
			Kind:  "build_slot",
			Units: 1,
		},
		Parent: link,
	})
	if child.ID == "" {
		return empty, err
	}
	parent.Result.VMID = child.Result.VMID
	if err != nil {
		return parent, err
	}
	s.dispatch(parent.ID)
	return parent, nil
}

// AdmitRefill admits one unclaimed warm instance for a node-configured target.
// The published snapshot is the pool key; no template registry is consulted.
func (s *Supply) AdmitRefill(ctx context.Context, principal authorization.Principal, key string, command operation.Intent) (operation.State, error) {
	var empty operation.State
	if principal.TenantID == "" || principal.SandboxID != "" || key == "" || len(key) > 256 || command.Action != "refill" || command.SnapshotID == "" {
		return empty, fmt.Errorf("%w: refill requires tenant authority, snapshot and key", errs.ErrInvalid)
	}
	unlock := s.tenantIdempotencyLocks.Lock(principal.TenantID, key)
	defer unlock()
	if accepted, found, err := s.resumeIfAccepted(ctx, principal, key, command); found || err != nil {
		return accepted, err
	}
	if s.availability.IsDraining() {
		return empty, fmt.Errorf("%w: node is draining", errs.ErrExhausted)
	}
	target, configured := s.warmTarget(principal.TenantID, command.SnapshotID)
	if !configured {
		return empty, fmt.Errorf("%w: snapshot has no configured warm target", errs.ErrNotFound)
	}
	source, err := s.proofs.Snapshots().LoadPublishedRestoreSource(ctx, s.store.Database, principal.TenantID, command.SnapshotID)
	if err != nil {
		return empty, err
	}
	if err = machine.VerifyRestoreSourceFiles(source); err != nil {
		return empty, err
	}
	spec := snapshotResource(ProvisionSpec{TenantID: principal.TenantID}, source)
	config := spec.Config()
	if err = s.opts.Backend.ValidateHostConfig(ctx, config); err != nil {
		return empty, err
	}
	manifest, err := image.LoadManifest(ctx, s.store.Database, config.Image)
	if err != nil {
		return empty, err
	}
	if err = image.VerifyFiles(manifest, filepath.Join(s.store.Directory, "images", manifest.Digest[7:])); err != nil {
		return empty, err
	}
	now := time.Now().UTC()
	blocked, err := refillBackoff(ctx, s.store.Database, refillPoolKey(spec.TenantID, spec.SnapshotID), now)
	if err != nil {
		return empty, err
	}
	if blocked {
		return empty, fmt.Errorf("%w: warm refill backoff is active", errs.ErrExhausted)
	}
	parent := operation.State{
		ID:     operation.NewID("op-"),
		Key:    key,
		Status: "pending",
		Result: operation.Result{
			SandboxID:  operation.NewID("sandbox_"),
			SnapshotID: spec.SnapshotID,
		},
	}
	input := SupplyInput{
		CreatedAt:       now,
		RequestTenantID: principal.TenantID,
		Command:         operation.SanitizedCommand(command),
		Spec:            spec,
		Source:          &source,
		SandboxID:       parent.Result.SandboxID,
		WarmTarget:      target.Target,
	}
	admission := &SupplyAdmission{
		Parent:     parent,
		Input:      input,
		CallerRole: operation.CallerRole(principal),
		Role:       "clone",
	}
	request := machine.CloneRequest{
		TenantID:   spec.TenantID,
		Key:        parent.ID + ":clone",
		SnapshotID: spec.SnapshotID,
	}
	operationRequest := machine.NewProvisionOperationRequest(request, nil)
	child, err := s.provisioning.AdmitBare(ctx, ProvisionRequest{
		TenantID:         spec.TenantID,
		Key:              request.Key,
		OperationRequest: operationRequest,
		Spec:             spec,
		Image:            manifest,
	}, BareTarget{
		PublishedSnapshot: &source,
		NewSandboxID:      input.SandboxID,
		Budget: &quota.SlotBudget{
			Kind:  "sandbox_slot",
			Units: 0,
		},
		Parent: admission,
	})
	if child.ID == "" {
		if errors.Is(err, errs.ErrExhausted) {
			return s.recordRefillFailure(ctx, principal, parent, input)
		}
		return empty, err
	}
	parent.Result.VMID = child.Result.VMID
	if err != nil {
		return parent, err
	}
	s.dispatch(parent.ID)
	return parent, nil
}

// publishBuild freezes the captured snapshot's public state. The capture step
// already registered snapshot custody; publication only opens tenant access.
func (s *Supply) publishBuild(ctx context.Context, tx *sql.Tx, step SupplyStep, snapshot string) (operation.Result, error) {
	current, err := LoadSupply(ctx, tx, step.OperationID)
	if err != nil {
		return operation.Result{}, err
	}
	if current.Hash != step.Hash || string(operation.Encode(current.Input)) != string(operation.Encode(step.Input)) || current.State.Phase != step.State.Phase || operation.IsTerminal(current.Status) {
		return operation.Result{}, fmt.Errorf("build publication intent changed")
	}
	input := step.Input
	source, err := s.proofs.Snapshots().LoadCapturePublicationInTx(ctx, tx, input.Spec.TenantID, snapshot)
	if err != nil {
		return operation.Result{}, err
	}
	if !source.Snapshot.Manifest.Config.Equal(input.Spec.Config()) {
		return operation.Result{}, fmt.Errorf("build snapshot configuration changed")
	}
	captured, status, err := machine.LoadChildOperationInTx(ctx, tx, step.OperationID, "capture")
	if err != nil {
		return operation.Result{}, err
	}
	if status != "succeeded" || captured.ID != source.CaptureOperation {
		return operation.Result{}, fmt.Errorf("build snapshot lacks original capture completion")
	}
	released, status, err := machine.LoadChildOperationInTx(ctx, tx, step.OperationID, "release")
	if err != nil {
		return operation.Result{}, err
	}
	if status != "succeeded" {
		return operation.Result{}, fmt.Errorf("build scratch retirement incomplete")
	}
	resource, err := machine.LoadResourceStepInTx(ctx, tx, released.ID)
	if err != nil {
		return operation.Result{}, err
	}
	if resource.Status != "succeeded" || resource.State.Phase != "complete" || resource.Input.SandboxID != input.SandboxID {
		return operation.Result{}, fmt.Errorf("build scratch deletion proof changed")
	}
	if err = machine.PublishSnapshot(ctx, tx, input.Spec.TenantID, snapshot); err != nil {
		return operation.Result{}, err
	}
	operations := operation.NewInTx(tx)
	parent, err := operations.LoadProjectionSource(ctx, step.OperationID)
	if err != nil {
		return operation.Result{}, err
	}
	if operation.IsTerminal(parent.Status) || parent.ScopeKind != "tenant" || parent.ScopeID != input.RequestTenantID {
		return operation.Result{}, fmt.Errorf("build result authority changed")
	}
	result := parent.Result
	result.CheckpointID = snapshot
	result.SnapshotID = snapshot
	completed := SupplyState{
		FinishedAt: time.Now().UTC(),
		Phase:      "complete",
		SnapshotID: snapshot,
	}
	if err = transitionSupply(ctx, tx, step, completed, "succeeded"); err != nil {
		return operation.Result{}, err
	}
	return result, nil
}

// recordRefillFailure pins one exhausted refill intent so backoff and quota
// never depend on the current pool state.
func (s *Supply) recordRefillFailure(ctx context.Context, principal authorization.Principal, parent operation.State, input SupplyInput) (operation.State, error) {
	s.storeWriteMu.Lock()
	defer s.storeWriteMu.Unlock()
	if err := s.admissionGate.Check(); err != nil {
		return operation.State{}, err
	}
	tx, err := s.store.Database.BeginTx(ctx, nil)
	if err != nil {
		return operation.State{}, err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	// Exhaustion rolled back the allocation transaction. This separate admission
	// must still own the published source before it can record pool backoff.
	source, err := s.proofs.Snapshots().LoadPublishedRestoreSourceInTx(ctx, tx, input.Spec.TenantID, input.Spec.SnapshotID)
	if err != nil {
		return operation.State{}, err
	}
	if !reflect.DeepEqual(&source, input.Source) {
		return operation.State{}, fmt.Errorf("%w: refill source changed before recording exhaustion", errs.ErrConflict)
	}
	payload := operation.Encode(input)
	parent.Status = "failed"
	parent.Result.Error = "refill admission exhausted"
	operations := operation.NewInTx(tx)
	if err = operations.RecordAdmission(ctx, operation.Admission{
		ID:         parent.ID,
		ScopeKind:  "tenant",
		ScopeID:    input.RequestTenantID,
		Key:        parent.Key,
		CallerRole: operation.CallerRole(principal),
		Request:    operation.CommandRequest(input.Command),
		Result:     parent.Result,
	}); err != nil {
		return operation.State{}, err
	}
	if err = insertSupply(ctx, tx, parent.ID, input.Command.Action, input.candidate(), parent.Status, payload, SupplyState{
		Phase:      "failed",
		FinishedAt: time.Now().UTC(),
		Error:      parent.Result.Error,
	}); err != nil {
		return operation.State{}, err
	}
	if err = s.finalizer.Apply(ctx, tx, operation.Fail(parent.ID, parent.Result)); err != nil {
		return operation.State{}, err
	}
	if err = tx.Commit(); err != nil {
		return operation.State{}, err
	}
	return parent, nil
}
