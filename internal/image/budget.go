package image

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsutil"
)

// issued and finished are cumulative across pulls and archive imports. Their
// difference counts writes admitted but not yet reflected in a disk sample.
type stagingBudget struct {
	mu       sync.Mutex
	issued   int64
	finished atomic.Int64
	remote   int64
}

type stageQuota struct {
	service *Service
	remote  bool
	charged int64
	ceiling int64
	until   time.Time
}

// Capture completed writes before sampling the filesystem. Subtracting issued
// afterwards also accounts for grants made while the database query ran.
func (q *stageQuota) sample(ctx context.Context) (int64, error) {
	s := q.service
	if s.hostDiskUsage == nil {
		return 0, errors.New("image service requires HostDiskUsage")
	}
	finished := s.staging.finished.Load()
	held, err := s.hostDiskUsage(ctx, s.database)
	if err != nil {
		return 0, err
	}
	free, err := fsutil.FreeBytes(s.directory)
	if err != nil {
		return 0, err
	}
	if !fsutil.FitsDisk(held, free, s.safetyBytes, 1) {
		return 0, errs.Fail(ErrCapacityExhausted, "image.staging")
	}
	return finished + min(maxStagingBytes, free-held-s.safetyBytes), nil
}

func (q *stageQuota) available(ctx context.Context) (int64, error) {
	ceiling, err := q.sample(ctx)
	if err != nil {
		return 0, err
	}
	b := &q.service.staging
	b.mu.Lock()
	defer b.mu.Unlock()
	limit := ceiling - b.issued
	if q.remote {
		limit = min(limit, maxStagingBytes-b.remote)
	}
	if limit <= 0 {
		return 0, errs.Fail(ErrCapacityExhausted, "image.staging")
	}
	return limit, nil
}

func (q *stageQuota) reserve(ctx context.Context, n int64) error {
	b := &q.service.staging
	b.mu.Lock()
	if q.ceiling-b.issued < n || time.Now().After(q.until) {
		b.mu.Unlock()
		ceiling, err := q.sample(ctx)
		if err != nil {
			return err
		}
		b.mu.Lock()
		// Bound the age of a sample by both aggregate writes and wall time.
		q.ceiling = min(ceiling, b.issued+16<<20)
		q.until = time.Now().Add(time.Second)
	}
	defer b.mu.Unlock()
	if n > q.ceiling-b.issued || n > maxStagingBytes-q.charged || (q.remote && n > maxStagingBytes-b.remote) {
		return errs.Fail(ErrCapacityExhausted, "image.staging.write")
	}
	b.issued += n
	q.charged += n
	if q.remote {
		b.remote += n
	}
	return nil
}

func (q *stageQuota) release() {
	if q.remote {
		b := &q.service.staging
		b.mu.Lock()
		b.remote -= q.charged
		b.mu.Unlock()
	}
}

type stageWriter struct {
	ctx   context.Context
	quota *stageQuota
	out   io.Writer
}

func (w stageWriter) Write(p []byte) (int, error) {
	n := int64(len(p))
	if err := w.quota.reserve(w.ctx, n); err != nil {
		return 0, err
	}
	defer w.quota.service.staging.finished.Add(n)
	return w.out.Write(p)
}
