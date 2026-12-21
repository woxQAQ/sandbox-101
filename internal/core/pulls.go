package core

import (
	"context"
	"errors"
	"sync"

	"github.com/woxQAQ/silo/internal/storage"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// PullQuota reserves both limits together. A queued namespace must not hold
// a node slot that an unrelated namespace or administrator could use.
type PullQuota struct {
	mu              sync.Mutex
	maxTotal        int
	maxPerNamespace int
	active          int
	byNamespace     map[string]int
	changed         chan struct{}
}

func NewPullQuota(maxTotal, maxPerNamespace int) *PullQuota {
	return &PullQuota{
		maxTotal:        maxTotal,
		maxPerNamespace: maxPerNamespace,
		byNamespace:     make(map[string]int),
		changed:         make(chan struct{}),
	}
}

// Acquire charges admin imports (empty namespace) only against the node.
func (q *PullQuota) Acquire(ctx context.Context, namespace string) (func(), error) {
	for {
		q.mu.Lock()
		if err := ctx.Err(); err != nil {
			q.mu.Unlock()
			return nil, types.NewError(types.ErrCodeUnavailable, "pull.quota", "", err)
		}
		if q.active < q.maxTotal && (namespace == "" || q.byNamespace[namespace] < q.maxPerNamespace) {
			q.active++
			q.byNamespace[namespace]++
			q.mu.Unlock()
			return sync.OnceFunc(func() {
				q.mu.Lock()
				defer q.mu.Unlock()
				q.active--
				q.byNamespace[namespace]--
				if q.byNamespace[namespace] == 0 {
					delete(q.byNamespace, namespace)
				}
				close(q.changed)
				q.changed = make(chan struct{})
			}), nil
		}
		changed := q.changed
		q.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, types.NewError(types.ErrCodeUnavailable, "pull.quota", "", ctx.Err())
		case <-changed:
		}
	}
}

func (s *Service) resolveCreateImage(ctx context.Context, namespace string, source types.SandboxSource) (string, error) {
	ref, err := types.ParseImageRef(source.ID)
	if err != nil {
		return "", types.NewError(types.ErrCodeInvalidInput, "create.image", "", err)
	}
	var record store.ImageRecord
	err = s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		record, err = r.ResolveReadyImageByReference(ref.Canonical())
		return err
	})
	if !isMissing(err) {
		return record.Image.Digest, err
	}
	if !s.cfg.Pull.AllowCreatePull {
		return "", types.NewError(types.ErrCodeInvalidInput, "create.pull_disabled", "", nil)
	}
	image, err := s.pullImage(ctx, namespace, ref, "")
	return image.Digest, err
}

func (s *Service) pullImage(ctx context.Context, ns string, ref types.ImageRef, pin string) (types.Image, error) {
	key := ref.Canonical()
	// Differently pinned requests cannot share the result of verification.
	image, err := s.imports.Do(ctx, "ref:"+key+"\x00"+pin, func(ctx context.Context) (types.Image, error) {
		ctx, cancel := context.WithTimeout(ctx, s.cfg.PullTimeout)
		defer cancel()
		release, err := s.pullQuota.Acquire(ctx, ns)
		if err != nil {
			return types.Image{}, err
		}
		defer release()
		if err := s.db.ReadTx(ctx, checkDraining); err != nil {
			return types.Image{}, err
		}
		importer, ok := s.cfg.Storage.(storage.StagedImageImporter)
		if !ok {
			return types.Image{}, types.NewError(types.ErrCodeUnavailable, "pull.storage", "", nil)
		}
		src := storage.ImportImageRequest{
			Kind:           storage.ImageSourceRegistry,
			Ref:            ref,
			ExpectedDigest: pin,
		}
		resolution, err := importer.ResolveRemoteDigest(ctx, src)
		if err != nil {
			return types.Image{}, err
		}
		if !types.IsSHA256Digest(resolution.Digest) || (pin != "" && resolution.Digest != pin) {
			return types.Image{}, types.NewError(types.ErrCodeInvalidInput, "pull.digest", "", nil)
		}
		if resolution.Arch != s.cfg.HostArch {
			return types.Image{}, types.NewError(types.ErrCodeIncompatible, "pull.arch", "", nil)
		}
		src.ExpectedDigest = resolution.Digest
		src.Resolved = &resolution
		return s.importDigest(ctx, src, key)
	})
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return types.Image{}, types.NewError(types.ErrCodeUnavailable, "pull.wait", "", err)
	}
	return image, err
}
