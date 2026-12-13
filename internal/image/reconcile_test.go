package image

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/internal/host/erofs"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/sqlite"
	"github.com/woxQAQ/silo/internal/syncx"
)

func TestCollectSkipsLayerCacheGCWhenReadyManifestCorrupt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stateDir := filepath.Join(t.TempDir(), "state")
	st, err := sqlite.Open(stateDir, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = st.Close()
	})

	cacheDir := filepath.Join(stateDir, "layer-cache", "builder-a", "diff-1")
	if err := os.MkdirAll(cacheDir, 0o700); err != nil {
		t.Fatal(err)
	}
	cacheFile := filepath.Join(cacheDir, "layer.erofs")
	if err := os.WriteFile(cacheFile, []byte("layer-data"), 0o600); err != nil {
		t.Fatal(err)
	}
	witnessRaw, err := json.Marshal(erofs.ImageCacheWitness{
		Path: cacheDir,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := store.WithWriteTx(ctx, st.Handle().Database, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO images(digest, layout, state, manifest, work_dir, host_bytes, created_at)
			 VALUES(?, ?, 'ready', ?, '', 1024, '2026-01-01T00:00:00Z')`,
			"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			"shared-erofs-v1",
			[]byte("{corrupt-json"),
		); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx,
			`INSERT INTO image_caches(builder, diff_id, witness, host_bytes) VALUES(?, ?, ?, ?)`,
			"builder-a", "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", witnessRaw, 1024,
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	svc := NewService(st.Handle(), Dependencies{
		Lifetime:      &syncx.Lifetime{},
		AdmissionGate: &syncx.AdmissionGate{},
	}, Options{})

	res, err := svc.Collect(ctx, false, nil)
	if err != nil {
		t.Fatalf("Collect returned error: %v", err)
	}
	if !res.Blocked {
		t.Fatalf("expected CollectResult.Blocked=true when ready manifest is corrupt, got %+v", res)
	}
	if len(res.Candidates) != 0 || len(res.Collected) != 0 {
		t.Fatalf("expected fail-closed skip with no cache candidates/collected, got %+v", res)
	}
	if len(res.Deferred) != 1 || res.Deferred[0].Kind != "image_cache" || res.Deferred[0].ID != "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" || res.Deferred[0].Reason == "" {
		t.Fatalf("expected deferred image_cache reason for corrupt manifest, got %+v", res.Deferred)
	}
	if _, err := os.Stat(cacheFile); err != nil {
		t.Fatalf("expected layer cache file to remain intact, stat err = %v", err)
	}
}
