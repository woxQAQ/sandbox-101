package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/woxQAQ/silo/types"
)

const manifestAccept = MediaTypeOCIIndex + ", " + MediaTypeDockerManifestList + ", " + MediaTypeOCIManifest + ", " + MediaTypeDockerManifestV2

func registryStatus(status int) error {
	var code types.ErrorCode
	switch {
	case status == http.StatusOK:
		return nil
	case status == http.StatusNotFound:
		code = types.ErrCodeNotFound
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		code = types.ErrCodeForbidden
	case status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500:
		code = types.ErrCodeUnavailable
	default:
		code = types.ErrCodeInvalidInput
	}
	return types.NewError(code, "registry.response", "", nil)
}

// Count bytes independently of the blocking read. A trickle of single bytes
// must not extend the window, and a completely silent peer must also time out.
type pullProgress struct {
	bytes atomic.Int64
}

func (p *pullProgress) Write(b []byte) (int, error) {
	p.bytes.Add(int64(len(b)))
	return len(b), nil
}

func (p *pullProgress) watch(ctx context.Context, cancel context.CancelFunc, c RegistryConfig) {
	tick := time.NewTicker(c.StallWindow)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if p.bytes.Swap(0) < c.StallMinBytes {
				cancel()
				return
			}
		}
	}
}

func (p *registryPull) transfer(ctx context.Context, path string, d descriptor, dst io.Writer) (descriptor, error) {
	limit := d.Size
	if limit == 0 {
		limit = min(p.policy.MaxMetadataBytes, metadataLimit, p.remaining)
	}
	if limit <= 0 || limit > p.remaining {
		return descriptor{}, invalidRegistry("size")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.base+path, nil)
	if err != nil {
		return descriptor{}, invalidRegistry("request")
	}
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Accept", manifestAccept+", application/octet-stream")
	var progress pullProgress
	go progress.watch(ctx, cancel, p.policy)
	resp, err := p.client.Do(req)
	if err != nil {
		if e, ok := types.AsDomainError(err); ok {
			return descriptor{}, e
		}
		return descriptor{}, types.NewError(types.ErrCodeUnavailable, "registry.request", "", nil)
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if err := registryStatus(resp.StatusCode); err != nil {
		return descriptor{}, err
	}
	if resp.ContentLength > limit || (resp.ContentLength >= 0 && d.Size > 0 && resp.ContentLength != d.Size) {
		return descriptor{}, invalidRegistry("size")
	}
	hash := sha256.New()
	n, err := io.Copy(io.MultiWriter(dst, hash, &progress), io.LimitReader(resp.Body, limit+1))
	if err != nil || ctx.Err() != nil {
		if _, ok := errors.AsType[*os.PathError](err); ok {
			return descriptor{}, err
		}
		return descriptor{}, types.NewError(types.ErrCodeUnavailable, "registry.transfer", "", nil)
	}
	if n == 0 || n > limit || (d.Size > 0 && n != d.Size) {
		return descriptor{}, invalidRegistry("size")
	}
	digest := fmt.Sprintf("sha256:%x", hash.Sum(nil))
	header := resp.Header.Get("Docker-Content-Digest")
	if (d.Digest != "" && d.Digest != digest) || (header != "" && header != digest) {
		return descriptor{}, invalidRegistry("digest")
	}
	d.Digest, d.Size = digest, n
	p.remaining -= n
	return d, nil
}

func (p *registryPull) layer(ctx context.Context, d descriptor) error {
	name, err := blobPath(d)
	if err != nil {
		return invalidRegistry("layer")
	}
	if d.Size > p.remaining {
		return invalidRegistry("budget")
	}
	file, err := os.OpenFile(filepath.Join(p.dir, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = p.transfer(ctx, "blobs/"+d.Digest, d, file)
	return errors.Join(err, file.Close())
}
