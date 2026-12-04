package supply_test

import (
	"slices"
	"testing"

	"github.com/woxQAQ/haven/internal/supply"
)

func TestWarmQueueIsolatesPoolTuples(t *testing.T) {
	q := supply.NewWarmQueue()
	firstPool := supply.WarmTarget{
		TenantID:   "a:b",
		SnapshotID: "c",
		Target:     2,
	}
	q.Publish("first", firstPool)
	q.Publish("second", supply.WarmTarget{
		TenantID:   "a",
		SnapshotID: "b:c",
		Target:     1,
	})
	q.Publish("third", supply.WarmTarget{
		TenantID:   "a",
		SnapshotID: "b%3Ac",
		Target:     1,
	})
	q.Publish("fourth", firstPool)
	q.Publish("excess", firstPool)
	if got := q.Candidates(firstPool.TenantID, firstPool.SnapshotID); !slices.Equal(got, []string{
		"first",
		"fourth",
	}) {
		t.Fatalf("full pool exposed %q before retirement, want the first two publications", got)
	}
	q.Remove("first")

	for _, tc := range []struct {
		tenant   string
		snapshot string
		refill   string
	}{
		{"a:b", "c", "fourth"},
		{"a", "b:c", "second"},
		{"a", "b%3Ac", "third"},
	} {
		if got := q.Candidates(tc.tenant, tc.snapshot); !slices.Equal(got, []string{
			tc.refill,
		}) {
			t.Errorf("Candidates(%q, %q) = %q, want [%q]", tc.tenant, tc.snapshot, got, tc.refill)
		}
	}
}
