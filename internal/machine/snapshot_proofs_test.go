package machine_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
)

func TestLoadSnapshotSourceForRestoreRejectsUnavailablePublication(t *testing.T) {
	testutil.ParallelLifecycle(t)
	ctx := context.Background()
	service, backend := testapp.ColdService(t, nil)
	accepted, request := testfixture.CaptureReady(t, service, "restore-source")
	capture := testutil.AwaitCapture(t, service, accepted.ID)
	testutil.CapturePublished(t, service, capture, true)
	proofs := machine.NewSnapshotProofs(service.State.Directory(), backend)
	db := service.State.Database()
	snapshotID := capture.Input.Snapshot.ID
	if _, err := proofs.LoadSnapshotSourceForRestore(ctx, db, "other", snapshotID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("foreign tenant lookup returned %v", err)
	}
	for _, tc := range []struct {
		name   string
		update string
		arg    string
		want   error
	}{
		// Capture publication is independent of tenant referenceability: the
		// restore proof requires the recorded manifest, not the public flag.
		{"missing capture publication", "UPDATE snapshots SET manifest_hash=NULL, record_hash='' WHERE id=?", snapshotID, errs.ErrManualRecovery},
		{"deleting", "UPDATE snapshots SET deleting=1 WHERE id=?", snapshotID, errs.ErrConflict},
		// The merged registry row has a single tenant identity: a foreign tenant
		// read is absent rather than inconsistent.
		{"tenant mismatch", "UPDATE snapshots SET tenant_id='other' WHERE id=?", snapshotID, sql.ErrNoRows},
		{"capture operation mismatch", "UPDATE snapshots SET capture_operation_id=(SELECT id FROM operations WHERE id<>capture_operation_id LIMIT 1) WHERE id=?", snapshotID, errs.ErrManualRecovery},
		{"unsupported source", "UPDATE snapshots SET source_kind='root_import' WHERE id=?", snapshotID, errs.ErrIncompatible},
		{"capture input checksum mismatch", "UPDATE operation_steps SET input_hash='damaged' WHERE operation_id=? AND step_key='capture'", capture.OperationID, errs.ErrManualRecovery},
		{"missing payload digest", "UPDATE operation_steps SET progress=json_remove(progress,'$.files.\"disk.raw\"') WHERE operation_id=? AND step_key='capture'", capture.OperationID, errs.ErrManualRecovery},
		{"missing directory identity", "UPDATE operation_steps SET progress=replace(progress,'\"boundary\"','\"dropped\"') WHERE operation_id=? AND step_key='capture'", capture.OperationID, errs.ErrManualRecovery},
		{"catalog record checksum mismatch", "UPDATE snapshots SET record_hash='damaged' WHERE id=?", snapshotID, errs.ErrManualRecovery},
		{"manifest mismatch", "UPDATE snapshots SET manifest_hash='damaged' WHERE id=?", snapshotID, errs.ErrManualRecovery},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				_ = tx.Rollback()
			}()
			if _, err := tx.ExecContext(ctx, tc.update, tc.arg); err != nil {
				t.Fatal(err)
			}
			if _, err := proofs.LoadSnapshotSourceForRestoreInTx(ctx, tx, request.TenantID, snapshotID); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatalf("caller could not roll back its transaction: %v", err)
			}
		})
	}
	source, err := proofs.LoadSnapshotSourceForRestore(ctx, db, request.TenantID, snapshotID)
	if err != nil || source.CaptureOperation != capture.OperationID {
		t.Fatalf("restore after rollback returned capture %q, err=%v", source.CaptureOperation, err)
	}
}
