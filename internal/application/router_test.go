package application

import (
	"slices"
	"testing"

	"github.com/woxQAQ/haven/internal/recovery"
)

func TestReconcileRouterMatchesRecoveryStepKeys(t *testing.T) {
	router := buildReconcileRouter(&App{}, t.Context())
	got := make([]string, 0, len(router.ByStepKey)+1)
	if router.DirectRetirement != nil {
		got = append(got, "direct_retirement")
	}
	for key := range router.ByStepKey {
		got = append(got, key)
	}
	slices.Sort(got)
	want := recovery.StepKeys()
	if !slices.Equal(got, want) {
		t.Fatalf("reconcile router keys %v differ from recovery proof loaders %v", got, want)
	}
}
