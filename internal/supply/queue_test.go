package supply

import (
	"slices"
	"testing"
)

func TestWarmQueueIsolatesPoolTuples(t *testing.T) {
	q := NewWarmQueue()
	firstPool := WarmTarget{
		TenantID:   "a:b",
		SnapshotID: "c",
		Target:     2,
	}
	q.publish("first", firstPool)
	q.publish("second", WarmTarget{
		TenantID:   "a",
		SnapshotID: "b:c",
		Target:     1,
	})
	q.publish("third", WarmTarget{
		TenantID:   "a",
		SnapshotID: "b%3Ac",
		Target:     1,
	})
	q.publish("fourth", firstPool)
	q.publish("excess", firstPool)
	if got := q.candidates(firstPool.TenantID, firstPool.SnapshotID); !slices.Equal(got, []string{
		"first",
		"fourth",
	}) {
		t.Fatalf("full pool exposed %q before retirement, want the first two publications", got)
	}
	q.remove("first")

	for _, tc := range []struct {
		tenant   string
		snapshot string
		refill   string
	}{
		{"a:b", "c", "fourth"},
		{"a", "b:c", "second"},
		{"a", "b%3Ac", "third"},
	} {
		if got := q.candidates(tc.tenant, tc.snapshot); !slices.Equal(got, []string{
			tc.refill,
		}) {
			t.Errorf("candidates(%q, %q) = %q, want [%q]", tc.tenant, tc.snapshot, got, tc.refill)
		}
	}
}
