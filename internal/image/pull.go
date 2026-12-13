package image

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"os"

	"github.com/distribution/reference"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host/erofs"
)

func (s *imageStage) pull(ctx context.Context, ref reference.Named, open func(string) (RemoteRepository, error)) (string, error) {
	if open == nil {
		return "", errs.Fail(ErrIncompatible, "image.pull.registry_unavailable")
	}
	repo, err := open(ref.Name())
	if err != nil {
		return "", err
	}
	desc, body, err := repo.FetchReference(ctx, ref.String())
	if err != nil {
		return "", mapRemoteFetchError(err)
	}
	for depth := 0; ; depth++ {
		if err := s.receive(ctx, desc, body, metadataLimit); err != nil {
			return "", err
		}
		if !isIndex(desc.MediaType) {
			break
		}
		if depth >= 3 {
			return "", errors.New("image index nesting limit exceeded")
		}
		desc, err = s.selectImage(desc, ref)
		if err != nil {
			return "", err
		}
		body, err = repo.FetchManifest(ctx, desc)
		if err != nil {
			return "", mapRemoteFetchError(err)
		}
	}
	var manifest v1.Manifest
	if err := s.metadata(desc, &manifest); err != nil {
		return "", err
	}
	available, err := s.quota.available(ctx)
	if err != nil {
		return "", err
	}
	if err := erofs.ValidateImageManifest(manifest, available-manifest.Config.Size); err != nil {
		if errors.Is(err, erofs.ErrLayerBudget) {
			return "", errs.Mark(err, ErrCapacityExhausted, "image.pull.layer_budget")
		}
		return "", err
	}
	fetch := func(blob v1.Descriptor) error {
		body, err := repo.FetchBlob(ctx, blob)
		if err != nil {
			return mapRemoteFetchError(err)
		}
		return s.receive(ctx, blob, body, maxStagingBytes)
	}
	if err := fetch(manifest.Config); err != nil {
		return "", err
	}
	var config v1.Image
	if err := s.metadata(manifest.Config, &config); err != nil {
		return "", err
	}
	if err := erofs.ValidateImageConfig(manifest, config); err != nil {
		return "", err
	}
	for _, layer := range manifest.Layers {
		if err := fetch(layer); err != nil {
			return "", err
		}
	}
	return desc.Digest.String(), nil
}

func mapRemoteFetchError(err error) error {
	if errors.Is(err, os.ErrNotExist) {
		return sql.ErrNoRows
	}
	return err
}

func (s *imageStage) receive(ctx context.Context, desc v1.Descriptor, body io.ReadCloser, limit int64) error {
	defer func() {
		_ = body.Close()
	}()
	if desc.Size > limit {
		return errors.New("registry descriptor exceeds limit")
	}
	got, err := s.put(ctx, body, desc.Size)
	if err != nil {
		return err
	}
	if got.Digest != desc.Digest {
		return errors.New("registry blob digest mismatch")
	}
	return nil
}
