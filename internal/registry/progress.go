package registry

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
)

// DefaultBodyWindow is the default progress window for enforcing minimum
// transfer throughput on every remote registry response body.
const DefaultBodyWindow = 30 * time.Second

// ErrStalled reports that an active registry response body transferred less
// than 32 KiB during a progress window.
var ErrStalled = errors.New("registry response below minimum transfer rate")

// Measure each response, including authentication and redirects. A sliding
// idle timeout alone would let single-byte reads keep a transfer alive.
type progressTransport struct {
	base   http.RoundTripper
	window time.Duration
}

func (t progressTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithCancelCause(req.Context())
	resp, err := t.base.RoundTrip(req.WithContext(ctx))
	if err != nil {
		cancel(nil)
		return nil, err
	}
	if t.window <= 0 {
		t.window = DefaultBodyWindow
	}
	body := &progressBody{
		ReadCloser: resp.Body,
		ctx:        ctx,
		cancel:     cancel,
		closed:     make(chan struct{}),
	}
	resp.Body = body
	go body.watch(t.window)
	return resp, nil
}

type progressBody struct {
	io.ReadCloser

	ctx    context.Context
	cancel context.CancelCauseFunc
	closed chan struct{}
	stop   sync.Once
	bytes  atomic.Int64
}

func (b *progressBody) watch(window time.Duration) {
	ticker := time.NewTicker(window)
	defer ticker.Stop()
	for {
		select {
		case <-b.closed:
			return
		case <-b.ctx.Done():
			return
		case <-ticker.C:
			if b.bytes.Swap(0) < 32<<10 {
				b.stop.Do(func() {
					b.cancel(errs.Temporary(ErrStalled, "registry.progress"))
				})
				return
			}
		}
	}
}

func (b *progressBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err == io.EOF {
		b.stop.Do(func() {
			close(b.closed)
		})
		return n, err
	}
	b.bytes.Add(int64(n))
	if cause := context.Cause(b.ctx); cause != nil {
		return n, cause
	}
	return n, err
}

func (b *progressBody) Close() error {
	// Canceling the request here can tear down a reusable TLS connection.
	// The pull context releases its child contexts when the transfer ends.
	err := b.ReadCloser.Close()
	b.stop.Do(func() {
		close(b.closed)
	})
	return err
}
