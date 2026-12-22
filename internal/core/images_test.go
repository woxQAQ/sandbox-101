package core

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/storage"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

type importHost struct {
	storage.Manager

	calls     atomic.Int32
	commits   atomic.Int32
	closes    atomic.Int32
	started   chan struct{}
	resume    chan struct{}
	digest    string
	arch      string
	size      uint64
	commitErr error
	blocked   bool
	removed   []string
}

type stagedImageStub struct {
	host     *importHost
	artifact storage.ImageArtifact
	closed   atomic.Bool
}

func (s *stagedImageStub) Artifact() storage.ImageArtifact {
	return s.artifact
}

func (s *stagedImageStub) Commit(context.Context) error {
	s.host.commits.Add(1)
	return s.host.commitErr
}

func (s *stagedImageStub) Close() error {
	if s.closed.CompareAndSwap(false, true) {
		s.host.closes.Add(1)
	}
	return nil
}

func (h *importHost) StageImage(ctx context.Context, req storage.ImportImageRequest) (storage.StagedImage, error) {
	if h.calls.Add(1) == 1 && h.started != nil {
		close(h.started)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-h.resume:
		}
	}
	digest := req.ExpectedDigest
	if digest == "" {
		digest = h.digest
	}
	return &stagedImageStub{
		host: h,
		artifact: storage.ImageArtifact{
			Digest:    digest,
			Arch:      h.arch,
			SizeBytes: h.size,
			Meta: storage.ImageStorageMeta{
				Layers: []storage.LayerMeta{
					{
						DiffID: "shared",
					},
					{
						DiffID: digest,
					},
				},
			},
		},
	}, nil
}

func (h *importHost) RemoveImage(_ context.Context, _ string, unused []string) error {
	if h.blocked {
		return errors.New("volume busy")
	}
	h.removed = append(h.removed, unused...)
	return nil
}

func TestConcurrentImportAndSharedLayerReclamation(t *testing.T) {
	host := &importHost{
		started: make(chan struct{}),
		resume:  make(chan struct{}),
		arch:    "amd64",
		size:    2048,
	}
	s := sourceService(t, host, &captureVM{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req := types.ImportImageRequest{
		Reference: t.TempDir(),
		Digest:    "sha256:" + strings.Repeat("a", 64),
	}
	var callers sync.WaitGroup
	for range 12 {
		callers.Go(func() {
			im, err := s.ImportImage(ctx, req)
			if err != nil || im.Digest != req.Digest {
				t.Errorf("import failed: %v", err)
			}
		})
	}
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-host.started:
	}
	if s.ledger.Snapshot().InFlight.DiskBytes != s.cfg.ImageImportReserveBytes {
		t.Fatal("missing or duplicate import reservation")
	}
	close(host.resume)
	callers.Wait()
	if host.calls.Load() != 1 || s.ledger.Snapshot().StaticDiskBytes != host.size {
		t.Fatal("duplicated unpack or charged estimate after commit")
	}
	second := types.ImportImageRequest{
		Reference: t.TempDir(),
		Digest:    "sha256:" + strings.Repeat("b", 64),
	}
	_, err := s.ImportImage(ctx, second)
	sourceOK(t, err)
	host.blocked = true
	if err := s.DeleteImage(ctx, types.DeleteImageRequest{
		Digest: req.Digest,
	}); err == nil {
		t.Fatal("physical fault went unnoticed")
	}
	if s.ledger.Snapshot().StaticDiskBytes != 2*host.size {
		t.Fatal("released unremoved image")
	}
	_, err = s.ImportImage(ctx, req)
	sourceCode(t, err, types.ErrCodeConflict)
	host.blocked = false
	sourceOK(t, s.ReclaimDeletingSources(ctx))
	if !slices.Equal(host.removed, []string{req.Digest}) {
		t.Fatalf("premature layer collection: %v", host.removed)
	}
	sourceOK(t, s.DeleteImage(ctx, types.DeleteImageRequest{
		Digest: second.Digest,
	}))
	if !slices.Contains(host.removed, "shared") || s.ledger.Snapshot().StaticDiskBytes != 0 {
		t.Fatal("last reference retained a layer or quota")
	}
}

func TestImportReconcilesRejectedArtifacts(t *testing.T) {
	host := &importHost{
		arch: "arm64",
		size: 2048,
	}
	s := sourceService(t, host, &captureVM{})
	ctx := t.Context()
	req := types.ImportImageRequest{
		Reference: t.TempDir(),
		Digest:    "sha256:" + strings.Repeat("a", 64),
	}
	// Pre-commit rejections (arch mismatch, capacity exhaustion) must never
	// publish to the catalog and must close their private staging handle.
	_, err := s.ImportImage(ctx, req)
	sourceCode(t, err, types.ErrCodeIncompatible)
	if host.commits.Load() != 0 || host.closes.Load() != 1 || s.ledger.Snapshot().RawFree != s.cfg.TotalCapacity {
		t.Fatal("incompatible image committed or retained capacity")
	}
	host.arch = "amd64"
	host.size = s.cfg.TotalCapacity.DiskBytes + 1
	_, err = s.ImportImage(ctx, req)
	sourceCode(t, err, types.ErrCodeExhausted)
	if host.commits.Load() != 0 || host.closes.Load() != 2 || s.ledger.Snapshot().RawFree != s.cfg.TotalCapacity {
		t.Fatal("oversized image committed or retained capacity")
	}
	// Commit failure occurs after inventory persistence: keep the charge until
	// physical removal succeeds, while still closing private staging files.
	host.size = 2048
	host.blocked = true
	host.commitErr = errors.New("publish interrupted")
	_, err = s.ImportImage(ctx, req)
	if err == nil || host.commits.Load() != 1 || host.closes.Load() != 3 || s.ledger.Snapshot().StaticDiskBytes != host.size {
		t.Fatalf("commit failure lost persisted inventory or leaked stage: err=%v commits=%d closes=%d disk=%d", err, host.commits.Load(), host.closes.Load(), s.ledger.Snapshot().StaticDiskBytes)
	}
	host.commitErr = nil
	host.blocked = false
	sourceOK(t, s.ReclaimDeletingSources(ctx))
	if s.ledger.Snapshot().RawFree != s.cfg.TotalCapacity {
		t.Fatal("reclaimed image retained capacity")
	}
	sourceOK(t, s.db.WriteTx(ctx, func(tx store.Tx) error {
		return tx.UpsertNodeState(store.NodeState{
			Draining:  true,
			UpdatedAt: time.Now(),
		})
	}))
	_, err = s.ImportImage(ctx, req)
	sourceCode(t, err, types.ErrCodeUnavailable)
	if host.calls.Load() != 3 {
		t.Fatal("draining allowed materialization")
	}
}

func TestCaptureExhaustionAndStaleReservation(t *testing.T) {
	s, vm, _ := captureFixture(t)
	ctx := t.Context()
	spec := createSpec(t)
	sourceOK(t, s.db.WriteTx(ctx, func(tx store.Tx) error {
		now := time.Now()
		_, _, err := tx.ReserveIdempotency(store.IdempotencyRecord{
			Namespace:   "a",
			Key:         spec.Key,
			Op:          spec.Op,
			RequestHash: spec.RequestHash,
			TargetID:    "abandoned",
			CreatedAt:   now,
			UpdatedAt:   now,
		})
		return err
	}))
	res, err := s.ledger.Reserve(s.ledger.Snapshot().RawFree)
	sourceOK(t, err)
	req := types.CaptureSnapshotRequest{
		SandboxID: "parent",
	}
	_, err = s.CaptureSnapshot(ctx, "a", spec.Key, req)
	sourceCode(t, err, types.ErrCodeExhausted)
	if vm.frozen || vm.paused {
		t.Fatal("parent touched before reservation")
	}
	s.ledger.Release(res)
	snap, err := s.CaptureSnapshot(ctx, "a", spec.Key, req)
	sourceOK(t, err)
	defer func() {
		sourceOK(t, s.DeleteSnapshot(ctx, "a", "", types.DeleteSnapshotRequest{
			SnapshotID: snap.ID,
		}))
	}()
	sourceOK(t, s.db.ReadTx(ctx, func(r store.Reader) error {
		rec, err := r.GetIdempotency("a", spec.Key)
		if err != nil {
			return err
		}
		var persisted types.Snapshot
		if err := json.Unmarshal(rec.ResponseJSON, &persisted); err != nil {
			return err
		}
		if rec.Phase != store.IdempotencyCompleted || rec.TargetID != snap.ID || persisted != snap {
			return errors.New("target and response diverged")
		}
		return nil
	}))
}
