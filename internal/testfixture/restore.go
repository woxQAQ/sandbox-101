package testfixture

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/workflow"
)

// The runtime fixture supplies a complete static RAM topology and sparse file.
// The guest image test observes writable-private mappings across VM restore.
type RestorableRuntime struct {
	*ColdRuntime
}

func RestorableBackend(runtime *ColdRuntime) loomtypes.Backend {
	return &RestorableRuntime{runtime}
}

func (backend *RestorableRuntime) Capture(ctx context.Context, r loomtypes.Resource, directory string) error {
	if err := backend.ColdRuntime.Capture(ctx, r, directory); err != nil {
		return err
	}
	size := r.Config.Shape.MemoryMiB << 20
	manager := map[string]any{
		"boot_ram":    size,
		"current_ram": size,
		"guest_ram_mappings": []any{
			map[string]any{
				"gpa":         0,
				"size":        size,
				"zone_id":     "mem0",
				"virtio_mem":  false,
				"file_offset": 0,
			},
		},
		"memory_ranges": map[string]any{
			"data": []any{
				map[string]any{
					"gpa":    0,
					"length": size,
				},
			},
		},
	}
	state := map[string]any{
		"snapshots": map[string]any{
			"memory-manager": map[string]any{
				"snapshot_data": map[string]any{
					"state": string(workflow.Encode(manager)),
				},
			},
		},
	}
	if err := os.WriteFile(filepath.Join(directory, "state.json"), workflow.Encode(state), 0o600); err != nil {
		return err
	}
	file, err := os.OpenFile(filepath.Join(directory, "memory-ranges"), os.O_RDWR, 0)
	if err != nil {
		return err
	}
	truncateErr := file.Truncate(size)
	return errors.Join(truncateErr, file.Close())
}

func AdmitCloneFixture(t *testing.T, service *application.App, snapshot, key string) workflow.State {
	t.Helper()
	acceptedOperation, err := service.Provisioning.AdmitClone(context.Background(), machine.CloneRequest{
		TenantID:   "tenant",
		Key:        key,
		SnapshotID: snapshot,
	})
	if err != nil && !errors.Is(err, errs.ErrInterrupted) {
		t.Fatal(err)
	}
	return acceptedOperation
}
