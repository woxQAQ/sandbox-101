package image

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/image/internal/dbgen"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/loom/imageimport"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/quota"
	"github.com/woxQAQ/haven/store"
)

func (i *Images) AdmitImport(ctx context.Context, principal authorization.Principal, key string, options imageimport.ImageImportOptions) (operation.State, error) {
	var empty operation.State
	if !principal.Root || principal.TenantID == "" || principal.SandboxID != "" {
		return empty, fmt.Errorf("%w: not found", errs.ErrNotFound)
	}
	if key == "" || len(key) > 256 {
		return empty, fmt.Errorf("%w: image import requires bounded key", errs.ErrInvalid)
	}
	if i.manualRecovery {
		return empty, fmt.Errorf("%w: manual recovery mode cannot admit image effects", errs.ErrManualRecovery)
	}
	options, err := imageimport.NormalizeImageImportOptions(options)
	if err != nil {
		return empty, err
	}
	unlock := i.nodeIdempotencyLocks.Lock(key)
	defer unlock()
	frozen := operation.Request{
		Action: "image_import",
		Import: &options,
	}
	if existing, found, err := operation.New(i.database).FindByIdempotencyKey(ctx, operation.Scope{
		Kind: "node",
	}, key, frozen); found || err != nil {
		if found && err == nil && !operation.IsTerminal(existing.Status) {
			i.dispatch(existing.ID)
		}
		return existing, err
	}
	i.imageArtifactsMu.Lock()
	defer i.imageArtifactsMu.Unlock()
	if err = ctx.Err(); err != nil {
		return empty, err
	}
	input := imageImportInput{
		RequestTenantID: principal.TenantID,
		Options:         options,
		Target:          filepath.Join(i.directory, "images", options.Digest[7:]),
	}
	existing, err := LoadManifest(ctx, i.database, options.Digest)
	if err == nil {
		if existing.Layout != options.Materialization {
			return empty, fmt.Errorf("%w: published digest already uses another materialization", errs.ErrConflict)
		}
		if err = VerifyFiles(existing, input.Target); err != nil {
			return empty, err
		}
		input.Existing = &existing
	} else if !errors.Is(err, sql.ErrNoRows) {
		return empty, err
	} else {
		if _, err = os.Lstat(input.Target); !os.IsNotExist(err) {
			return empty, fmt.Errorf("%w: image destination lacks catalog publication proof", errs.ErrManualRecovery)
		}
		plan, err := imageimport.ReadImageImportPlan(ctx, i.directory, options)
		if err != nil {
			return empty, err
		}
		input.Plan = &plan
		input.Reservation = options.MaxBytes*4 + options.MaxFiles*8192 + 32<<20
	}
	i.storeWriteMu.Lock()
	defer i.storeWriteMu.Unlock()
	if err = i.admissionGate.Check(); err != nil {
		return empty, err
	}
	tx, err := i.database.BeginTx(ctx, nil)
	if err != nil {
		return empty, err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	accepted := operation.State{
		ID:     operation.NewID("op-"),
		Key:    key,
		Status: "pending",
	}
	input.Work = filepath.Join(i.directory, "imports", accepted.ID)
	state := imageImportState{
		Phase: "admitted",
	}
	catalog := dbgen.New(tx)
	if input.Existing != nil {
		current, err := LoadManifestInTx(ctx, tx,

			options.Digest)
		if err != nil {
			return empty, err
		}
		if !reflect.DeepEqual(current, *input.Existing) {
			return empty, fmt.Errorf("%w: published image changed", errs.ErrConflict)
		}
		accepted.Status = "succeeded"
		accepted.Result.ImageDigest = options.Digest
		state.Phase = "complete"
	} else {
		count, err := catalog.CountImportIntent(ctx, options.Digest)
		if err != nil {
			return empty, err
		}
		if count != 0 {
			return empty, fmt.Errorf("%w: image digest retains another import intent", errs.ErrConflict)
		}
		reserved, err := quota.HostUsage(ctx, tx)
		if err != nil {
			return empty, err
		}
		available, err := loom.FreeBytes(i.directory)
		if err != nil {
			return empty, err
		}
		if !reserved.FitsDisk(available, i.safetyBytes, input.Reservation) {
			return empty, fmt.Errorf("%w: insufficient image import free space", errs.ErrExhausted)
		}
	}
	payload := operation.Encode(input)
	operations := operation.NewInTx(tx)
	if err = operations.RecordAdmission(ctx, operation.Admission{
		ID:        accepted.ID,
		ScopeKind: "node",
		Key:       key,
		Request:   frozen,
		Result:    accepted.Result,
	}); err != nil {
		return empty, err
	}
	if err = operation.InsertPhaseStep(ctx, tx, operation.PhaseIntent{
		OperationID:         accepted.ID,
		StepKey:             "image_import",
		Action:              "image_import",
		Input:               payload,
		CandidateResourceID: options.Digest,
		ExpectedInstance:    "",
		Status:              accepted.Status,
		Phase:               state.Phase,
		Progress:            operation.Encode(state),
	}); err != nil {
		return empty, err
	}
	if input.Existing != nil {
		if err = operations.MarkSucceeded(ctx, accepted.ID); err != nil {
			return empty, err
		}
	} else {
		if input.Plan.Options.Materialization == "layered-erofs-v1" {
			for _, layer := range input.Plan.Layers {
				if err = imageCleanupFence(ctx, tx, "image_cache", input.Plan.Builder+":"+layer.DiffID); err != nil {
					return empty, err
				}
			}
		}
		// The import intent row owns the unlanded upper bound from here on; each
		// landed layer deducts its physical bytes from the same row.
		if err = store.RequireOne(catalog.InsertImportIntent(ctx, dbgen.InsertImportIntentParams{
			Digest: options.Digest,
			OperationID: sql.NullString{
				String: accepted.ID,
				Valid:  true,
			},
			Layout:    options.Materialization,
			InputHash: operation.Digest(payload),
			HostBytes: input.Reservation,
		})); err != nil {
			return empty, err
		}
	}
	if err = i.fault("image_import_admission_before_commit"); err != nil {
		return empty, err
	}
	if err = tx.Commit(); err != nil {
		return empty, err
	}
	if !operation.IsTerminal(accepted.Status) {
		i.dispatch(accepted.ID)
	}
	return accepted, nil
}
