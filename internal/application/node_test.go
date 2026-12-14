package application_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/store/snapshot"
	"github.com/woxQAQ/silo/internal/store/sqlite"
	"github.com/woxQAQ/silo/types"
)

func TestInspectStateRequiresHashesUntilLastReferenceRemoved(t *testing.T) {
	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "state")
	state, err := sqlite.Open(root, true)
	if err != nil {
		t.Fatal(err)
	}
	m := snapshot.Manifest{
		ID:            snapshot.NewID(),
		TenantID:      "tenant",
		Image:         "image",
		GuestFeatures: []string{snapshot.GuestFeatureWorkloadFreezer},
		Shape: types.Shape{
			VCPUs:     1,
			MemoryMiB: 1,
			DiskMiB:   1,
		},
	}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	dir := state.Snapshots().Dir(m.ID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := state.Database().ExecContext(ctx, `INSERT INTO snapshots
		(id, tenant_id, state, created_at, image_digest, vcpus, memory_mib, disk_mib, manifest_sha256)
		VALUES (?, 'tenant', 'ready', CURRENT_TIMESTAMP, 'image', 1, 1, 1, ?)`, m.ID, snapshot.HashManifest(raw)); err != nil {
		t.Fatal(err)
	}
	if _, err := state.Database().ExecContext(ctx, `INSERT INTO checkpoints
		(id, tenant_id, source_sandbox_id, snapshot_id, created_at, expires_at)
		VALUES ('ckpt-a', 'tenant', 'sb-a', ?, '2000-01-01T00:00:00Z', '2000-01-02T00:00:00Z')`, m.ID); err != nil {
		t.Fatal(err)
	}
	if err := state.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := application.InspectStateReport(ctx, root, root); err == nil || !strings.Contains(err.Error(), "digest set incomplete") {
		t.Fatalf("expected incomplete payload digests for expired but retained checkpoint, got %v", err)
	}
	state, err = sqlite.Open(root, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := state.Database().ExecContext(ctx, `DELETE FROM checkpoints WHERE id='ckpt-a'`); err != nil {
		t.Fatal(err)
	}
	if err := state.Close(); err != nil {
		t.Fatal(err)
	}
	if verified, remnants, err := application.InspectStateReport(ctx, root, root); err != nil || verified != 0 || remnants != 1 {
		t.Fatalf("expected only an unreferenced remnant, got (%d, %d, %v)", verified, remnants, err)
	}
}
