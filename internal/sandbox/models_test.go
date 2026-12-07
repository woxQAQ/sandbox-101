package sandbox

import (
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
)

func TestValidateSnapshotTTL(t *testing.T) {
	t.Parallel()
	for _, valid := range []int64{0, 1, 3600, maxSnapshotTTLSeconds} {
		if err := validateSnapshotTTL(valid); err != nil {
			t.Fatalf("validateSnapshotTTL(%d) unexpected error: %v", valid, err)
		}
	}
	for _, invalid := range []int64{-1, -100, maxSnapshotTTLSeconds + 1} {
		if err := validateSnapshotTTL(invalid); err == nil {
			t.Fatalf("validateSnapshotTTL(%d) unexpectedly succeeded", invalid)
		}
	}
}

func TestIsSnapshotExpiredHandlesWholeAndFractionalRFC3339Nano(t *testing.T) {
	t.Parallel()
	wholeSecond := time.Date(2026, 12, 8, 3, 0, 0, 0, time.UTC)
	snap := dbgen.Snapshot{
		ExpiresAt: wholeSecond.Format(time.RFC3339Nano),
	}
	// Whole-second timestamp ends in 'Z', which lexicographically sorts after '.'.
	// Expiration must compare parsed instants rather than raw strings.
	before := wholeSecond.Add(-1 * time.Nanosecond)
	after := wholeSecond.Add(500 * time.Millisecond)
	if isSnapshotExpired(snap, before) {
		t.Fatalf("expected snapshot at %s not to be expired at %s", snap.ExpiresAt, before)
	}
	if !isSnapshotExpired(snap, wholeSecond) {
		t.Fatalf("expected snapshot at %s to be expired at exact boundary", snap.ExpiresAt)
	}
	if !isSnapshotExpired(snap, after) {
		t.Fatalf("expected snapshot at %s to be expired at %s", snap.ExpiresAt, after)
	}
	if isSnapshotExpired(dbgen.Snapshot{
		ExpiresAt: "",
	}, after) {
		t.Fatal("snapshot without expires_at must never expire")
	}
}

func TestMergedPublishedExpiresAt(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 8, 3, 0, 0, 0, time.UTC)

	// Unpublished snapshot uses requested TTL directly.
	got := mergedPublishedExpiresAt(dbgen.Snapshot{
		Published: 0,
	}, now, 60)
	want := now.Add(60 * time.Second).Format(time.RFC3339Nano)
	if got != want {
		t.Fatalf("unpublished publish = %q, want %q", got, want)
	}

	// Active published snapshot is never shortened by a smaller TTL.
	existing := dbgen.Snapshot{
		Published: 1,
		ExpiresAt: now.Add(120 * time.Second).Format(time.RFC3339Nano),
	}
	if got := mergedPublishedExpiresAt(existing, now, 30); got != existing.ExpiresAt {
		t.Fatalf("shorter ttl overwrote existing expires_at: got %q want %q", got, existing.ExpiresAt)
	}

	// Larger TTL extends active published snapshot.
	wantLong := now.Add(300 * time.Second).Format(time.RFC3339Nano)
	if got := mergedPublishedExpiresAt(existing, now, 300); got != wantLong {
		t.Fatalf("longer ttl = %q, want %q", got, wantLong)
	}

	// TTL 0 upgrades active published snapshot to never-expire.
	if got := mergedPublishedExpiresAt(existing, now, 0); got != "" {
		t.Fatalf("ttl 0 upgrade = %q, want empty", got)
	}

	// Permanent published snapshot stays permanent even if republished with a finite TTL.
	if got := mergedPublishedExpiresAt(dbgen.Snapshot{
		Published: 1,
		ExpiresAt: "",
	}, now, 60); got != "" {
		t.Fatalf("permanent snapshot shortened to %q", got)
	}

	// Expired published snapshot resets cleanly to the newly requested TTL.
	expired := dbgen.Snapshot{
		Published: 1,
		ExpiresAt: now.Add(-10 * time.Second).Format(time.RFC3339Nano),
	}
	if got := mergedPublishedExpiresAt(expired, now, 45); got != now.Add(45*time.Second).Format(time.RFC3339Nano) {
		t.Fatalf("republishing expired snapshot = %q", got)
	}
}
