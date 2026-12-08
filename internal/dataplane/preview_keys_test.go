package dataplane_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/woxQAQ/silo/internal/dataplane"
	"github.com/woxQAQ/silo/internal/store/credential"
)

func TestPreviewKeysEnsureRotateAndFailClosed(t *testing.T) {
	creds := credential.New(t.TempDir())

	empty, err := dataplane.ReadPreviewKeys(creds)
	if err != nil {
		t.Fatalf("ReadPreviewKeys on empty store failed: %v", err)
	}
	if len(empty.Current) != 0 || len(empty.Previous) != 0 {
		t.Fatalf("expected empty PreviewKeySet, got %+v", empty)
	}

	first, err := dataplane.EnsurePreviewKeys(creds)
	if err != nil {
		t.Fatalf("EnsurePreviewKeys failed: %v", err)
	}
	if len(first.Current) != 32 || len(first.Previous) != 0 || first.RotatedAt.IsZero() {
		t.Fatalf("unexpected initial PreviewKeySet: len(current)=%d len(previous)=%d rotatedAt=%v", len(first.Current), len(first.Previous), first.RotatedAt)
	}
	again, err := dataplane.EnsurePreviewKeys(creds)
	if err != nil || !bytes.Equal(again.Current, first.Current) || len(again.Previous) != 0 {
		t.Fatalf("second EnsurePreviewKeys changed keys: %+v vs %+v (err=%v)", again, first, err)
	}

	// First rotation: k1 moves to Previous, fresh k2 becomes Current.
	rot1, err := dataplane.RotatePreviewKeys(creds)
	if err != nil {
		t.Fatalf("first RotatePreviewKeys failed: %v", err)
	}
	if len(rot1.Current) != 32 || bytes.Equal(rot1.Current, first.Current) || !bytes.Equal(rot1.Previous, first.Current) {
		t.Fatalf("unexpected first rotation result")
	}

	// Second rotation: k2 moves to Previous, k1 is evicted from both slots.
	rot2, err := dataplane.RotatePreviewKeys(creds)
	if err != nil {
		t.Fatalf("second RotatePreviewKeys failed: %v", err)
	}
	if len(rot2.Current) != 32 || bytes.Equal(rot2.Current, rot1.Current) || !bytes.Equal(rot2.Previous, rot1.Current) || bytes.Equal(rot2.Previous, first.Current) {
		t.Fatalf("unexpected second rotation result")
	}

	// Malformed JSON, short hex keys, and identical current==previous fail closed.
	keysPath := filepath.Join(creds.Directory(), "preview", "keys.json")
	sameHex := strings.Repeat("aa", 32)
	for _, bad := range []string{
		`not-json`,
		`{"current":"abcd"}`,
		`{"current":"` + sameHex + `","previous":"` + sameHex + `"}`,
	} {
		if err := os.WriteFile(keysPath, []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := dataplane.ReadPreviewKeys(creds); !errors.Is(err, credential.ErrRecovery) {
			t.Fatalf("ReadPreviewKeys accepted malformed body %q: %v", bad, err)
		}
	}
}

func TestEnsurePreviewKeysConcurrentConsistency(t *testing.T) {
	t.Parallel()
	creds := credential.New(t.TempDir())
	const workers = 8
	results := make([]dataplane.PreviewKeySet, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			results[i], errs[i] = dataplane.EnsurePreviewKeys(creds)
		})
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("worker %d EnsurePreviewKeys failed: %v", i, err)
		}
		if !bytes.Equal(results[i].Current, results[0].Current) {
			t.Fatalf("worker %d observed divergent preview key", i)
		}
	}
}
