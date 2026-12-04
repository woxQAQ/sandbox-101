package testapp

import (
	"context"
	"testing"

	"github.com/woxQAQ/haven/internal/application"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/supply"
)

func ReopenCloneService(t *testing.T, old *application.App, backend loomtypes.Backend) *application.App {
	t.Helper()
	return ReopenCloneServiceWithFault(t, old, backend, nil)
}

func ReopenCloneServiceWithFault(t *testing.T, old *application.App, backend loomtypes.Backend, fault func(string) error) *application.App {
	t.Helper()
	if err := old.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	opts := old.Options
	opts.Initialize = false
	opts.Fault = fault
	opts.Backend = backend
	service, err := application.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = service.Close(context.Background())
	})
	return service
}

// ReopenWithWarmTargets reopens the same store with a new deployment warm
// target list, which is the only way to retire or add pool targets.
func ReopenWithWarmTargets(t *testing.T, old *application.App, targets []supply.WarmTarget) *application.App {
	t.Helper()
	if err := old.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	opts := old.Options
	opts.Initialize = false
	opts.WarmTargets = targets
	service, err := application.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = service.Close(context.Background())
	})
	return service
}
