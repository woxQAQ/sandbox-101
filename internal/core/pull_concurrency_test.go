package core

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// Wait until every caller has joined before canceling the original owner.
// Network responses stay blocked, so scheduling cannot change the outcome.
func waitForPulls(t *testing.T, s *Service, refs, digests int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		var inputs, platforms int
		s.imports.mu.Lock()
		for key, f := range s.imports.active {
			if strings.HasPrefix(key, "digest:") {
				platforms += f.waiters
			} else {
				inputs += f.waiters
			}
		}
		s.imports.mu.Unlock()
		if inputs == refs && platforms == digests {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("joined inputs=%d, digests=%d: %v", inputs, platforms, ctx.Err())
		case <-tick.C:
		}
	}
}

func TestPullCoalescesAliasesAcrossCallerCancellation(t *testing.T) {
	s, h, local := newLifecycle(t)
	r := newPullRegistry(t, h)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	leader, detach := context.WithCancel(ctx)
	defer detach()
	call := func(ctx context.Context, ref string) error {
		im, err := s.ImportImage(ctx, types.ImportImageRequest{
			Reference: ref,
		})
		if err == nil && im.Digest != pullDigest(r.manifests[0]) {
			return errors.New("unexpected image")
		}
		return err
	}
	owner := make(chan error, 1)
	go func() {
		owner <- call(leader, r.ref)
	}()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-r.entered:
	}
	const callers = 48
	results := make(chan error, callers)
	for i := range callers {
		go func() {
			results <- call(ctx, fmt.Sprintf("%s:alias%d", r.ref, i%3))
		}()
	}
	waitForPulls(t, s, callers+1, 4)
	detach()
	sourceCode(t, <-owner, types.ErrCodeUnavailable)
	waitForPulls(t, s, callers, 3)
	// Reclamation must remain available throughout network and worker waits.
	sourceOK(t, s.DeleteImage(ctx, types.DeleteImageRequest{
		Digest: local.Source.ID,
	}))
	if s.ledger.Snapshot().InFlight.DiskBytes != s.cfg.ImageImportReserveBytes {
		t.Fatal("duplicated or abandoned disk hold")
	}
	r.release()
	for range callers {
		sourceOK(t, <-results)
	}
	if r.downloads.Load() != 1 || r.probes.Load() != 4 {
		t.Fatalf("probes=%d downloads=%d", r.probes.Load(), r.downloads.Load())
	}
	sourceOK(t, s.db.ReadTx(ctx, func(tx store.Reader) error {
		for i := range 3 {
			alias := fmt.Sprintf("%s:alias%d", r.ref, i)
			im, err := tx.ResolveReadyImageByReference(alias)
			if err != nil {
				return err
			}
			if im.Image.Digest != pullDigest(r.manifests[0]) {
				return errors.New("wrong alias binding")
			}
		}
		return nil
	}))
}

func TestPullLastCancellationAbortsAndAllowsRetry(t *testing.T) {
	s, h, _ := newLifecycle(t)
	r := newPullRegistry(t, h)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	shared, stop := context.WithCancel(ctx)
	defer stop()
	before := s.ledger.Snapshot()
	const callers = 32
	results := make(chan error, callers)
	for range callers {
		go func() {
			_, err := s.ImportImage(shared, types.ImportImageRequest{
				Reference: r.ref,
			})
			results <- err
		}()
	}
	select {
	case <-r.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	waitForPulls(t, s, callers, 1)
	stop()
	for range callers {
		select {
		case err := <-results:
			sourceCode(t, err, types.ErrCodeUnavailable)
		case <-ctx.Done():
			t.Fatal("last waiter left the transfer running")
		}
	}
	if s.ledger.Snapshot() != before {
		t.Fatal("abandoned pull retained disk capacity")
	}
	_, err := s.GetImage(ctx, pullDigest(r.manifests[0]))
	sourceCode(t, err, types.ErrCodeNotFound)
	r.release()
	_, err = s.ImportImage(ctx, types.ImportImageRequest{
		Reference: r.ref,
	})
	sourceOK(t, err)
}

func TestPullQuotaDoesNotBlockOtherNamespaces(t *testing.T) {
	s, h, req := newLifecycle(t)
	r := newPullRegistry(t, h)
	s.cfg.Pull.AllowCreatePull = true
	s.pullQuota = NewPullQuota(2, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	a, stop := context.WithCancel(ctx)
	defer stop()
	results := make(chan error, 2)
	go func() {
		_, err := s.resolveCreateImage(a, "a", types.SandboxSource{
			Kind: types.SandboxSourceImage,
			ID:   r.ref,
		})
		results <- err
	}()
	select {
	case <-r.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	req.Source.ID = r.ref + ":another"
	timeout, end := context.WithTimeout(ctx, 100*time.Millisecond)
	defer end()
	_, err := s.CreateSandbox(timeout, "a", "queued", req)
	sourceCode(t, err, types.ErrCodeUnavailable)
	if r.probes.Load() != 1 {
		t.Fatal("namespace limit exceeded")
	}
	go func() {
		_, err := s.resolveCreateImage(a, "b", req.Source)
		results <- err
	}()
	waitForPulls(t, s, 2, 2)
	timeout, end = context.WithTimeout(ctx, 100*time.Millisecond)
	defer end()
	_, err = s.ImportImage(timeout, types.ImportImageRequest{
		Reference: r.ref + ":admin",
	})
	sourceCode(t, err, types.ErrCodeUnavailable)
	if r.probes.Load() != 2 {
		t.Fatal("administrator bypassed node limit")
	}
	stop()
	for range 2 {
		sourceCode(t, <-results, types.ErrCodeUnavailable)
	}
	r.release()
	_, err = s.CreateSandbox(ctx, "a", "queued", req)
	sourceOK(t, err)
}
