package sandbox

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/sqlite"
	"github.com/woxQAQ/silo/internal/syncx"
	"github.com/woxQAQ/silo/test/fake"
	"github.com/woxQAQ/silo/types"
)

func TestCollectSkipsQuarantinedDeletingVMs(t *testing.T) {
	t.Parallel()
	stateDir := filepath.Join(t.TempDir(), "state")
	state, err := sqlite.Open(stateDir, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = state.Close()
	})
	db, ctx := state.Database(), t.Context()
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if err := store.WithWriteTx(ctx, db, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		if _, err := tx.ExecContext(ctx, `INSERT INTO tenants(id,token_hash,max_sandboxes,max_storage_mib) VALUES('tenant','hash',4,1024)`); err != nil {
			return err
		}
		for i, v := range []struct {
			id      string
			sandbox string
			reason  string
		}{
			{"vm-q-reason", "", "corrupt"},
			{"vm-q-sandbox", "sb-q", ""},
			{"vm-normal", "", ""},
		} {
			if _, err := q.InsertVM(ctx, dbgen.InsertVMParams{
				ID:               v.id,
				Slot:             int64(i + 1),
				TenantID:         "tenant",
				SandboxID:        v.sandbox,
				Purpose:          "sandbox",
				State:            "deleting",
				Instance:         "run-1",
				Directory:        filepath.Join(stateDir, "vms", v.id),
				ImageDigest:      "sha256:test",
				Vcpus:            1,
				MemoryMib:        128,
				DiskMib:          64,
				HostBytes:        1024,
				HostMemoryMib:    128,
				NetworkMode:      types.PolicyModeNone,
				NetworkPolicy:    []byte(`{}`),
				CreatedAt:        now,
				QuarantineReason: v.reason,
			}); err != nil {
				return err
			}
		}
		_, err := q.InsertSandbox(ctx, dbgen.InsertSandboxParams{
			ID:               "sb-q",
			TenantID:         "tenant",
			State:            types.StateQuarantined,
			VmID:             "vm-q-sandbox",
			ImageDigest:      "sha256:test",
			Vcpus:            1,
			MemoryMib:        128,
			DiskMib:          64,
			ProvisionSource:  "cold",
			CreationEpoch:    "epoch-1",
			TokenDigest:      "tok",
			Settings:         []byte(`{}`),
			ConfigRevision:   1,
			QuarantineReason: "corrupt",
			CreatedAt:        now,
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	svc := &Service{
		database:       db,
		dataDir:        stateDir,
		snapshots:      state.Snapshots(),
		backend:        fake.NewBackend(),
		lifecycleLocks: &syncx.KeyedLocks[string]{},
		configLocks:    &syncx.KeyedLocks[string]{},
		vmLocks:        &syncx.KeyedLocks[string]{},
	}
	dry, err := svc.Collect(ctx, true, 16)
	if err != nil || len(dry.Candidates) != 1 || dry.Candidates[0].ID != "vm-normal" {
		t.Fatalf("dry run = %+v, %v", dry, err)
	}
	res, err := svc.Collect(ctx, false, 16)
	if err != nil || len(res.Collected) != 1 || res.Collected[0].ID != "vm-normal" || len(res.Deferred) != 0 {
		t.Fatalf("collect = %+v, %v", res, err)
	}
	q := dbgen.New(db)
	if _, err := q.GetVM(ctx, "vm-normal"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected vm-normal deleted, got %v", err)
	}
	for _, kept := range []string{"vm-q-reason", "vm-q-sandbox"} {
		if _, err := q.GetVM(ctx, kept); err != nil {
			t.Fatalf("expected %s preserved, got %v", kept, err)
		}
	}
}
