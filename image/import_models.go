package image

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/image/internal/dbgen"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom/host"
	"github.com/woxQAQ/haven/loom/imageimport"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/store"
)

type imageImportInput struct {
	RequestTenantID string                         `json:"request_tenant_id"`
	Options         imageimport.ImageImportOptions `json:"options"`
	Plan            *imageimport.ImageImportPlan   `json:"plan,omitempty"`
	Existing        *host.ImageManifest            `json:"existing,omitempty"`
	Work            string                         `json:"work"`
	Target          string                         `json:"target"`
	Reservation     int64                          `json:"reservation"`
}
type imageImportState struct {
	Phase       string                           `json:"phase"`
	FailedPhase string                           `json:"failed_phase,omitempty"`
	Boundary    *imageimport.ImageImportBoundary `json:"boundary,omitempty"`
	Layers      []imageimport.ImageLayerProof    `json:"layers,omitempty"`
	// FundedBytes accumulates the layer bytes this import moved from its
	// unlanded reservation onto cache rows of its own; layers reusing caches
	// funded by other imports are excluded. Retired cache rows are deleted,
	// so this is the durable deduction history verifyImportCharges rechecks.
	FundedBytes int64                         `json:"funded_bytes,omitempty"`
	Proof       *imageimport.ImageImportProof `json:"proof,omitempty"`
	Error       string                        `json:"error,omitempty"`
}
type imageImportStep struct {
	OperationID string
	Hash        string
	Status      string
	Input       imageImportInput
	State       imageImportState
}

func loadImageImport(ctx context.Context, q store.TransactionalDB, id string) (imageImportStep, error) {
	return store.WithReadTx(ctx, q, func(tx *sql.Tx) (imageImportStep, error) {
		return readImageImport(ctx, tx, id)
	})
}

func readImageImport(ctx context.Context, q *sql.Tx, id string) (imageImportStep, error) {
	step := imageImportStep{
		OperationID: id,
	}
	record, err := dbgen.New(q).GetStep(ctx, dbgen.GetStepParams{
		OperationID: id,
		StepKey:     "image_import",
	})
	if err != nil {
		return step, err
	}
	payload := record.Input
	action, candidate, expected := record.Action, record.CandidateResourceID, record.ExpectedInstance
	step.Hash, step.Status = record.InputHash, record.Status
	if operation.Digest(payload) != step.Hash {
		return step, fmt.Errorf("image import input checksum changed")
	}
	if err = json.Unmarshal(payload, &step.Input); err != nil {
		return step, err
	}
	state, present, err := store.UnmarshalDoc[imageImportState](record.Progress)
	if err != nil || !present {
		return step, fmt.Errorf("cannot read import progress for %s: %v", id, err)
	}
	if state.Phase != record.Phase.String {
		return step, fmt.Errorf("image import phase disagrees with its progress")
	}
	step.State = state
	if action != "image_import" || candidate != step.Input.Options.Digest || expected != "" {
		return step, fmt.Errorf("image import step identity changed")
	}
	if step.Input.Plan != nil && !reflect.DeepEqual(step.Input.Plan.Options, step.Input.Options) {
		return step, fmt.Errorf("image import normalized source changed")
	}
	return step, nil
}

func transitionImport(ctx context.Context, tx *sql.Tx, step imageImportStep, previousPhase, status string) error {
	current, err := readImageImport(ctx, tx, step.OperationID)
	if err != nil {
		return err
	}
	n := len(current.State.Layers)
	next := step.State
	// Layers accumulate in order; published history never changes.
	if len(next.Layers) < n || (n > 0 && !reflect.DeepEqual(current.State.Layers, next.Layers[:n])) {
		return fmt.Errorf("image import layer history changed")
	}
	if next.FundedBytes < current.State.FundedBytes {
		return fmt.Errorf("image import funded history shrank")
	}
	// The preparation boundary and the output proof are write-once witnesses.
	if current.State.Boundary != nil && !reflect.DeepEqual(current.State.Boundary, next.Boundary) {
		return fmt.Errorf("image preparation changed")
	}
	if current.State.Proof != nil && !reflect.DeepEqual(current.State.Proof, next.Proof) {
		return fmt.Errorf("image output proof changed")
	}
	// The output proof is a write-once witness inside the frozen progress;
	// the manifest bytes land in the images row at the publication handover.
	return store.RequireOne(dbgen.New(tx).TransitionImport(ctx, dbgen.TransitionImportParams{
		OperationID:    step.OperationID,
		InputHash:      step.Hash,
		PreviousStatus: step.Status,
		PreviousPhase: sql.NullString{
			String: previousPhase,
			Valid:  true,
		},
		NextStatus: status,
		NextPhase: sql.NullString{
			String: next.Phase,
			Valid:  true,
		},
		Progress: operation.Encode(next),
	}))
}

func (i *Images) saveImageImport(step *imageImportStep, phase string) error {
	previousPhase := step.State.Phase
	step.State.Phase = phase
	i.storeWriteMu.Lock()
	defer i.storeWriteMu.Unlock()
	tx, err := i.database.BeginTx(i.ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	operations := operation.NewInTx(tx)
	catalog := dbgen.New(tx)
	for _, layer := range step.State.Layers {
		if layer.Cache == nil {
			continue
		}
		cache := layer.Cache
		key := CacheKey{
			Builder: cache.Cache.Builder,
			DiffID:  cache.Cache.DiffID,
		}
		record, lookup := LoadCacheRecord(i.ctx, tx, key)
		err = lookup
		if err == nil {
			if !reflect.DeepEqual(record.Witness, *cache) {
				return fmt.Errorf("%w: image cache immutable ownership changed", errs.ErrManualRecovery)
			}
			owned, err := countCacheHostCharge(i.ctx, tx, key, cache.PhysicalBytes)
			if err != nil {
				return err
			}
			if owned != 1 {
				return fmt.Errorf("%w: image cache physical charge missing", errs.ErrManualRecovery)
			}
		} else if errors.Is(err, sql.ErrNoRows) {
			if cache.PhysicalBytes <= 0 {
				return fmt.Errorf("%w: image cache lacks physical charge", errs.ErrIncompatible)
			}
			// The landed layer moves its bytes from the import's unlanded bound
			// to its own cache row in the same transaction.
			if err = store.RequireOne(catalog.DeductImportHostBytes(i.ctx, dbgen.DeductImportHostBytesParams{
				Amount: cache.PhysicalBytes,
				Digest: step.Input.Options.Digest,
				OperationID: sql.NullString{
					String: step.OperationID,
					Valid:  true,
				},
			})); err != nil {
				return err
			}
			if err = store.RequireOne(catalog.InsertCache(i.ctx, dbgen.InsertCacheParams{
				Builder:           key.Builder,
				DiffID:            key.DiffID,
				SourceOperationID: step.OperationID,
				WitnessHash:       operation.Digest(operation.Encode(cache)),
				Witness:           operation.Encode(cache),
				HostBytes:         cache.PhysicalBytes,
			})); err != nil {
				return err
			}
			step.State.FundedBytes += cache.PhysicalBytes
		} else {
			return err
		}
	}
	if err = transitionImport(i.ctx, tx, *step, previousPhase, "running"); err != nil {
		return err
	}
	if err = operations.MarkRunning(i.ctx, step.OperationID); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	step.Status = "running"
	return nil
}

// verifyImportCharges proves every landed layer still carries its own physical
// charge and that the import row still owns exactly the frozen reservation minus
// the funded bytes this import accumulated. The funded total lives in the
// step's progress: retired cache rows are deleted, and layers reusing another
// import's cache were never deducted here, so neither can re-derive it. A
// tampered remainder is refused rather than handed over, so the derived host
// budget cannot silently shrink.
func verifyImportCharges(ctx context.Context, q *sql.Tx, source imageImportStep) error {
	catalog := dbgen.New(q)
	landed := source.State.FundedBytes
	charge, err := catalog.GetImportHostCharge(ctx, source.Input.Options.Digest)
	if err != nil {
		return err
	}
	if source.Input.Reservation < landed || charge != source.Input.Reservation-landed {
		return fmt.Errorf("%w: import host charge differs from its landed layers", errs.ErrManualRecovery)
	}
	funded, err := fundedCaches(ctx, q, source.OperationID)
	if err != nil {
		return err
	}
	for _, record := range funded {
		found := false
		for _, layer := range source.State.Layers {
			if layer.Cache != nil && reflect.DeepEqual(*layer.Cache, record.Witness) {
				found = true
				break
			}
		}
		if !found || record.Witness.PhysicalBytes <= 0 {
			return fmt.Errorf("import cache funding lacks original returned witness")
		}
	}
	for _, layer := range source.State.Layers {
		if layer.Cache == nil {
			continue
		}
		record, err := loadImageCacheInTx(ctx, q, layer.Cache.Cache.Builder, layer.Cache.Cache.DiffID)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(record.Witness, *layer.Cache) {
			return fmt.Errorf("import cache historical ownership changed")
		}
		count, err := countCacheHostCharge(ctx, q, CacheKey{
			Builder: record.Witness.Cache.Builder,
			DiffID:  record.Witness.Cache.DiffID,
		}, record.Witness.PhysicalBytes)
		if err != nil {
			return err
		}
		if count != 1 {
			return fmt.Errorf("cache independent physical charge missing")
		}
	}
	return nil
}
