package machine

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/loom/storage"
	"github.com/woxQAQ/haven/internal/machine/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

// AvailableNetworkSlot selects within the caller's admission snapshot. The
// candidate is inserted in that same transaction before responsibility passes.
func AvailableNetworkSlot(ctx context.Context, tx *sql.Tx) (int, error) {
	allocatedSlots, err := dbgen.New(tx).ListSlots(ctx)
	if err != nil {
		return 0, err
	}
	slot := 1
	for _, allocated := range allocatedSlots {
		if int64(slot) == allocated {
			slot++
		}
	}
	if slot >= 32768 {
		return 0, fmt.Errorf("%w: network address pool exhausted", errs.ErrExhausted)
	}
	return slot, nil
}

// AdmitCandidate records the physical candidate, its logical runtime budget
// and its original generation intent. The caller retains the transaction, quota
// admission and commit; runtime is the same bound the admission compared.
func AdmitCandidate(ctx context.Context, tx *sql.Tx, owner string, record VMRecord, runtime store.HostBound) error {
	if err := store.RequireOne(dbgen.New(tx).CreateCandidate(ctx, dbgen.CreateCandidateParams{
		ID:   record.Resource.VMID,
		Slot: int64(record.Resource.Slot),
		OperationID: sql.NullString{
			String: owner,
			Valid:  true,
		},
		GenerationOperationID: owner,
		Directory:             record.Resource.Dir,
		ResourceHash:          workflow.Digest(workflow.Encode(record.Resource)),
		HostBytes:             runtime.Bytes,
		HostMemoryMib:         runtime.MemoryMiB,
		HostVcpus:             runtime.CPUs,
	})); err != nil {
		return err
	}
	return RetainGenerationIntent(ctx, tx, owner, record)
}

// RetainGenerationIntent records the instance before its version. Restore calls
// this after claiming the stopped VM and updating sandbox ownership; those
// intervening business writes remain in the caller's transaction.
func RetainGenerationIntent(ctx context.Context, tx *sql.Tx, owner string, record VMRecord) error {
	// One generation row fixes the instance identity, frozen resource proof
	// and later observation, disk and backing witnesses together.
	return store.RequireOne(dbgen.New(tx).InsertGeneration(ctx, dbgen.InsertGenerationParams{
		VmID:         record.Resource.VMID,
		OperationID:  owner,
		Instance:     record.Resource.Instance,
		ResourceHash: workflow.Digest(workflow.Encode(record.Resource)),
	}))
}

func CheckGenerationCounts(ctx context.Context, tx *sql.Tx, source ResourceStep, generations []ResourceStep) error {
	var expectedBacking int64
	for _, generation := range generations {
		if generation.State.BackingReady {
			expectedBacking++
		}
	}

	count, err := RetainedGenerationCount(ctx, tx, source.Candidate)
	if err != nil {
		return fmt.Errorf("read retained VM generations: %w", err)
	}
	if count != int64(len(generations)) {
		return fmt.Errorf("retained VM generations mismatch: got %d want %d", count, len(generations))
	}
	count, err = dbgen.New(tx).CountVMBackings(ctx, source.Candidate)
	if err != nil {
		return fmt.Errorf("read retained VM backings: %w", err)
	}
	if count != expectedBacking {
		return fmt.Errorf("retained VM backings mismatch: got %d want %d", count, expectedBacking)
	}
	return nil
}

func GenerationDeletionMembers(generations []ResourceStep) []storage.VMDeletionMember {
	members := make([]storage.VMDeletionMember, 0, len(generations))
	for _, generation := range generations {
		members = append(members, storage.VMDeletionMember{
			Resource:     generation.Input.Resource,
			DiskIdentity: generation.State.DiskIdentity,
			Materials:    generation.State.Materials,
			Unpublished:  generation.Status == "failed",
			OperationID:  generation.OperationID,
		})
	}
	return members
}

func RetireGeneration(ctx context.Context, tx *sql.Tx, generation ResourceStep, history SnapshotProofs) error {
	if generation.Input.Restore != nil {
		source := generation.Input.Restore.Snapshot

		if generation.State.BackingReady {
			if err := store.RequireOne(dbgen.New(tx).DeleteBacking(ctx, dbgen.DeleteBackingParams{
				MemoryPath:   filepath.Join(generation.Input.Resource.RestoreDir, "memory-ranges"),
				VmID:         generation.Candidate,
				MemoryDigest: source.Manifest.Files["ch/memory-ranges"],
			})); err != nil {
				return err
			}
		} else {
			if err := store.RequireOne(dbgen.New(tx).DeleteSourceLease(ctx, dbgen.DeleteSourceLeaseParams{
				SnapshotID:  source.ID,
				OperationID: generation.OperationID,
				StepKey:     generation.Key,
			})); err != nil {
				return err
			}
		}
		// The generation row itself carries the restore peak: retiring it below
		// ends the charge, and an unfinished step keeps it either way.
		if err := RetireDeletedSnapshot(ctx, tx, *generation.Input.Restore, history); err != nil {
			return err
		}
	}

	// Retiring the generation row releases the instance identity, disk proof
	// and any memory backing in the same guarded write.
	return store.RequireOne(dbgen.New(tx).DeleteVersion(ctx, dbgen.DeleteVersionParams{
		VmID:        generation.Candidate,
		OperationID: generation.OperationID,
		StepKey:     generation.Key,
		Instance:    generation.Input.Resource.Instance,
	}))
}
