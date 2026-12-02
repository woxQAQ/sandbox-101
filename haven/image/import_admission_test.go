package image_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/image"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/loom/host"
	"github.com/woxQAQ/haven/loom/imageimport"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/store"
)

func TestActualMergedOCIMaterializationConflict(t *testing.T) {
	t.Parallel()
	e, layout, m := importMergedFixture(t, testfixture.BootLayerEntries())
	_, err := e.ImportOCI(context.Background(), imageimport.ImageImportOptions{
		Layout: layout,
		Digest: m.Digest,
	})
	if !errors.Is(err, errs.ErrConflict) {
		t.Fatalf("digest layout change must conflict: %v", err)
	}
	if again, err := e.ImportOCI(
		context.Background(),
		imageimport.ImageImportOptions{
			Layout:          layout,
			Digest:          m.Digest,
			Materialization: host.MergedOCIEROFSLayout,
		},
	); err != nil || again.Builder != m.Builder {
		t.Fatalf("same layout reimport: %v", err)
	}
	layer := testfixture.PutOCILayer(t, layout, testfixture.BootLayerEntries(), false)
	image := testfixture.PutOCIManifest(t, layout, "layered-first", []testfixture.OCILayerFixture{
		layer,
	})
	opts := imageimport.ImageImportOptions{
		Layout:   layout,
		Digest:   image,
		MaxBytes: 4 << 20,
		MaxFiles: 1000,
	}
	if _, err := e.ImportOCI(context.Background(), opts); err != nil {
		t.Fatal(err)
	}
	opts.Materialization = host.MergedOCIEROFSLayout
	_, err = e.ImportOCI(context.Background(), opts)
	if !errors.Is(err, errs.ErrConflict) {
		t.Fatalf("layered-first materialization change must conflict: %v", err)
	}
}

func TestCachedImportAdmissionRollsBackAndReplays(t *testing.T) {
	fixture, layout, _, manifest := testapp.ImportFixture(t)
	ctx := t.Context()
	root := authorization.Principal{Root: true, TenantID: "root"}
	options := imageimport.ImageImportOptions{Layout: layout, Digest: manifest.Digest}
	interruptCommit := func(point string) error {
		if point == "image_import_admission_before_commit" {
			return errs.ErrInterrupted
		}
		return nil
	}
	fixture.Faults.Set(interruptCommit)
	images := fixture.Service.Images
	if rejected, err := images.AdmitImport(ctx, root, "cache-hit", options); !errors.Is(err, errs.ErrInterrupted) || rejected.ID != "" {
		t.Fatalf("interrupted cache hit returned %+v, %v", rejected, err)
	}
	var retained int
	if err := fixture.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM operations WHERE scope_kind='node' AND idem_key='cache-hit'").Scan(&retained); err != nil || retained != 0 {
		t.Fatalf("interrupted admission retained %d operations, err %v", retained, err)
	}
	fixture.Faults.Set(nil)
	accepted, err := images.AdmitImport(ctx, root, "cache-hit", options)
	if err != nil || accepted.Status != "succeeded" || accepted.Result.ImageDigest != manifest.Digest {
		t.Fatalf("cache hit returned %+v, %v", accepted, err)
	}
	fixture.Faults.Set(interruptCommit)
	replay, err := images.AdmitImport(ctx, root, "cache-hit", options)
	if err != nil || replay.ID != accepted.ID || replay.Status != "succeeded" || replay.Result.ImageDigest != manifest.Digest {
		t.Fatalf("cache hit replay returned %+v, %v", replay, err)
	}
	if worker := fixture.Service.Workers.State(accepted.ID); worker.Active || worker.Completed {
		t.Fatalf("cache hit dispatched an import worker: %+v", worker)
	}
}

func TestHavenImageReplayDoesNotRunConflictingRequest(t *testing.T) {
	for _, action := range []string{
		"import",
		"cleanup",
	} {
		t.Run(action, func(t *testing.T) {
			service := newImageFixture(t)
			id, options := testfixture.SeedPendingImageImport(t, service.State)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			root := authorization.Principal{
				Root:     true,
				TenantID: "root",
			}
			before, err := testfixture.ObserveStep(ctx, service.State.Database(), id, "image_import")
			if err != nil {
				t.Fatal(err)
			}
			if action == "import" {
				changed := options
				changed.MaxBytes++
				_, err = service.Images.AdmitImport(ctx, root, "original", changed)
			} else {
				_, err = service.Images.AdmitCleanup(ctx, root, "original", image.ImageCleanupRequest{
					ImportOperationID: id,
				})
			}
			if !errors.Is(err, errs.ErrConflict) {
				t.Fatal("changed request did not conflict", err)
			}
			if worker := service.Workers.State(id); worker.Active || worker.Completed {
				t.Fatal("conflicting request dispatched retained work", worker)
			}
			if _, err = os.Stat(filepath.Join(service.State.Directory(), "imports", id)); !os.IsNotExist(err) {
				t.Fatal("conflicting request prepared import work", err)
			}
			replay, err := service.Images.AdmitImport(ctx, root, "original", options)
			if err != nil || replay.ID != id {
				t.Fatal(replay, err)
			}
			failed, err := service.OperationMonitor.WaitManagement(ctx, root, id)
			if err == nil || failed.Status != "failed" {
				t.Fatal("matching replay did not resume the frozen import", failed, err)
			}
			after, err := testfixture.ObserveStep(ctx, service.State.Database(), id, "image_import")
			if err != nil || before.Hash != after.Hash || !bytes.Equal(before.Input, after.Input) {
				t.Fatal("replay changed the frozen plan", err)
			}
		})
	}
}

func TestImageReplayRejectsMissingRequestDetails(t *testing.T) {
	service := newImageFixture(t)
	id, options := testfixture.SeedPendingImageImport(t, service.State)
	ctx := t.Context()
	if _, err := service.State.Database().ExecContext(ctx, "UPDATE operations SET request=NULL WHERE id=?", id); err != nil {
		t.Fatal(err)
	}
	_, err := service.Images.AdmitImport(ctx, authorization.Principal{
		Root:     true,
		TenantID: "root",
	}, "original", options)
	if !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatal("incomplete admission did not retain its key", err)
	}
	if worker := service.Workers.State(id); worker.Active || worker.Completed {
		t.Fatal("dispatched incomplete admission", worker)
	}
}

type imageFixture struct {
	State            *store.State
	Images           *image.Images
	OperationMonitor *operation.Monitor
	Workers          *execution.Workers
}

func newImageFixture(t *testing.T) *imageFixture {
	t.Helper()
	state := testfixture.OpenState(t)
	lifetime := execution.NewLifetime(t.Context())
	workers := execution.NewWorkers(lifetime)
	gate := execution.NewAdmissionGate(new(sync.Mutex), lifetime, state.ManualRecovery())
	fixture := &imageFixture{
		State: state,
		Images: image.NewImages(state, image.ImageDependencies{
			StoreWriteMu:         new(sync.Mutex),
			ImageArtifactsMu:     new(sync.Mutex),
			NodeIdempotencyLocks: new(execution.KeyedLocks[string]),
			AdmissionGate:        gate,
			Workers:              workers,
		}, image.ImageOptions{}),
		OperationMonitor: operation.NewMonitor(state.Database(), workers),
		Workers:          workers,
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := lifetime.Close(ctx, func() {}, state.Close); err != nil {
			t.Error(err)
		}
	})
	return fixture
}
