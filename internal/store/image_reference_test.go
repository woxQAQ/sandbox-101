package store

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/types"
)

func TestConcurrentImportAndRestartCleanup(t *testing.T) {
	s := newTestStore(t)
	ctx := t.Context()
	digest := "sha256:" + strings.Repeat("1", 64)
	var created atomic.Int32
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			err := s.WriteTx(ctx, func(tx Tx) error {
				rec, inserted, err := tx.EnsureImportingImage(digest, epoch)
				if err != nil {
					return err
				}
				if inserted {
					created.Add(1)
				}
				if rec.Image.State != types.ImageStateImporting || rec.Image.Digest != digest {
					t.Errorf("inconsistent import reservation: %+v", rec)
				}
				return nil
			})
			if err != nil {
				t.Error(err)
			}
		})
	}
	group.Wait()
	if created.Load() != 1 {
		t.Fatal("concurrent import did not yield exactly one owner")
	}
	must(t, s.WriteTx(ctx, func(tx Tx) error {
		const key = "docker.io/library/base:latest"
		expectCode(t, tx.UpsertImageReference(key, digest, epoch), types.ErrCodeConflict)
		expectCode(t, tx.UpsertImageReference(key, "missing", epoch), types.ErrCodeNotFound)
		for _, want := range []int64{1, 0} {
			n, err := tx.MarkImportingImagesDeleting(epoch.Add(time.Minute))
			must(t, err)
			if n != want {
				t.Fatalf("reclaimed %d interrupted imports, expected %d", n, want)
			}
		}
		_, _, err := tx.EnsureImportingImage(digest, epoch)
		expectCode(t, err, types.ErrCodeConflict)
		return tx.DeleteImageRecord(digest)
	}))
}

func TestImageReferencePublicationAndRefresh(t *testing.T) {
	s := newTestStore(t)
	ctx := t.Context()
	digest := "sha256:" + strings.Repeat("a", 64)
	const tag = "docker.io/library/base:latest"
	const alias = "docker.io/library/base:stable"
	must(t, s.WriteTx(ctx, func(tx Tx) error {
		_, _, err := tx.EnsureImportingImage(digest, epoch)
		if err != nil {
			return err
		}
		return tx.UpsertImageReference(tag, "root", epoch)
	}))
	update := ImageReadyUpdate{
		Digest:    digest,
		Reference: "base",
		SizeBytes: 123,
		UpdatedAt: epoch,
	}
	err := s.WriteTx(ctx, func(tx Tx) error {
		return tx.MarkImageReady(update)
	})
	expectCode(t, err, types.ErrCodeInvalidInput)
	update.Reference = tag
	must(t, s.WriteTx(ctx, func(tx Tx) error {
		previous, err := tx.ResolveReadyImageByReference(tag)
		must(t, err)
		if previous.Image.Digest != "root" {
			t.Fatal("failed publication displaced previous target")
		}
		must(t, tx.MarkImageReady(update))
		return tx.UpsertImageReference(alias, digest, epoch)
	}))
	must(t, s.WriteTx(ctx, func(tx Tx) error {
		rec, inserted, err := tx.EnsureImportingImage(digest, epoch.Add(time.Hour))
		must(t, err)
		if inserted || rec.Image.State != types.ImageStateReady || rec.Image.SizeBytes != update.SizeBytes {
			t.Fatal("repeated import replaced immutable image metadata")
		}
		im, err := tx.ResolveReadyImageByReference(tag)
		must(t, err)
		if im.Image.Digest != digest {
			t.Fatal("tag did not follow refresh")
		}
		box := box("unresolved")
		box.Sandbox.Source.ID = tag
		box.BaseImageDigest = digest
		expectCode(t, tx.CreateSandbox(box), types.ErrCodeConflict)
		_, err = tx.MarkImageDeleting(digest, epoch)
		return err
	}))
	var count int
	must(t, s.readers.QueryRowContext(ctx, "SELECT count(*) FROM image_references WHERE digest = ?", digest).Scan(&count))
	if count != 0 {
		t.Fatal("deleting image retained aliases")
	}
	must(t, s.WriteTx(ctx, func(tx Tx) error {
		_, err := tx.ResolveReadyImageByReference(alias)
		expectCode(t, err, types.ErrCodeNotFound)
		must(t, tx.UpsertImageReference(tag, "root", epoch))
		return tx.DeleteImageRecord(digest)
	}))
	must(t, s.ReadTx(ctx, func(r Reader) error {
		im, err := r.ResolveReadyImageByReference(tag)
		if err == nil && im.Image.Digest != "root" {
			t.Fatal("reclamation changed the replacement binding")
		}
		return err
	}))
}
