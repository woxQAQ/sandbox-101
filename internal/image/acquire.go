package image

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"strings"

	"github.com/distribution/reference"
	"github.com/opencontainers/go-digest"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host/erofs"
	"github.com/woxQAQ/silo/internal/image/internal/dbgen"
	"github.com/woxQAQ/silo/internal/syncutil"
	"github.com/woxQAQ/silo/types"
)

func bindReference(ctx context.Context, tx *sql.Tx, name, digest string) error {
	if name == "" {
		return nil
	}
	return dbgen.New(tx).BindImageReference(ctx, dbgen.BindImageReferenceParams{
		Name:   name,
		Digest: digest,
	})
}

// Resolve returns the local platform manifest digest. Bare digests have no
// repository to fetch from and retain the original local-only semantics.
func (s *Service) Resolve(ctx context.Context, tenant, input string) (string, error) {
	if !s.lifetime.Begin() {
		return "", errs.Fail(syncutil.ErrClosing, "image.resolve")
	}
	defer s.lifetime.End()
	if strings.HasPrefix(input, "sha256:") {
		if _, err := erofs.SHAName(input); err != nil {
			return "", errs.Mark(err, ErrInvalid, "image.digest")
		}
		return input, nil
	}
	ref, err := parseReference(input)
	if err != nil {
		return "", err
	}
	if digest, err := s.localDigest(ctx, ref); !errors.Is(err, sql.ErrNoRows) {
		return digest, err
	}
	info, err := s.pullShared(ctx, tenant, ref.String(), func(work context.Context) (types.ImageInfo, error) {
		// A previous transfer may have finished before admission.
		if digest, err := s.localDigest(work, ref); !errors.Is(err, sql.ErrNoRows) {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				err = errs.Temporary(err, "image.pull.admission")
			}
			return types.ImageInfo{
				Digest: digest,
			}, err
		}
		return s.stageImage(work, ref, types.ImageImport{}, "")
	})
	return info.Digest, err
}

func parseReference(input string) (reference.Named, error) {
	ref, err := reference.ParseDockerRef(input)
	if err != nil || strings.HasPrefix(input, "sha256:") {
		return nil, errs.InvalidInput("image.reference", "invalid image reference")
	}
	return ref, nil
}

func (s *Service) localDigest(ctx context.Context, ref reference.Named) (string, error) {
	q := dbgen.New(s.database)
	if pinned, ok := ref.(reference.Digested); ok {
		row, err := q.GetImage(ctx, pinned.Digest().String())
		if err == nil && row.State == "ready" {
			return row.Digest, nil
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return "", err
		}
	}
	return q.ResolveImageReference(ctx, ref.String())
}

func (s *Service) importArchive(ctx context.Context, req types.ImageImport) (types.ImageInfo, error) {
	archive := req.Archive
	req.Archive = ""
	ref, err := parseReference(req.Reference)
	if err != nil {
		return types.ImageInfo{}, err
	}
	if _, ok := ref.(reference.Tagged); !ok {
		return types.ImageInfo{}, errs.InvalidInput("image.archive", "archive requires a tagged name")
	}
	lifetime := s.lifetime.Context()
	if lifetime.Err() != nil {
		return types.ImageInfo{}, errs.Fail(syncutil.ErrClosing, "image.archive")
	}
	ctx, cancel := context.WithTimeout(ctx, acquireTimeout)
	defer cancel()
	stop := context.AfterFunc(lifetime, cancel)
	defer stop()
	if err := s.archives.Acquire(ctx, 1); err != nil {
		return types.ImageInfo{}, errs.Temporary(err, "image.staging.wait")
	}
	defer s.archives.Release(1)
	return s.stageImage(ctx, ref, req, archive)
}

func (s *Service) stageImage(ctx context.Context, ref reference.Named, req types.ImageImport, archive string) (types.ImageInfo, error) {
	var empty types.ImageInfo
	replaceRef := archive != ""
	stage := &imageStage{
		quota: stageQuota{
			service: s,
			remote:  !replaceRef,
		},
	}
	limit, err := stage.quota.available(ctx)
	if err != nil {
		return empty, err
	}
	stage.entries = make(map[digest.Digest]blobEntry)
	root, err := s.createStage()
	if err != nil {
		return empty, err
	}
	stage.root = root
	defer stage.quota.release()
	defer s.removeStage(ctx, root)
	if err := os.MkdirAll(stage.blobs(), 0o700); err != nil {
		return empty, err
	}
	if replaceRef {
		req.Digest, err = stage.archive(ctx, archive, ref, limit)
	} else {
		req.Digest, err = stage.pull(ctx, ref, s.openRegistry)
	}
	if errors.Is(err, ErrCapacityExhausted) || errors.Is(err, sql.ErrNoRows) {
		return empty, err
	}
	if err != nil {
		if errs.IsTemporary(err) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return empty, errs.Temporary(err, "image.pull")
		}
		return empty, errs.Mark(err, ErrIncompatible, "image.acquire")
	}
	req.Layout, req.Reference = root, ref.String()
	return s.materialize(ctx, req, replaceRef)
}
