package testapp

import (
	"testing"

	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/egress"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/testfixture"
)

func SandboxFixture(t *testing.T) (*application.App, *testfixture.ColdRuntime, *testfixture.WorkloadFixture, *testfixture.EgressFixture) {
	t.Helper()
	return SandboxFixtureWithFault(t, nil)
}

func SandboxFixtureWithFault(t *testing.T, fault func(string) error) (*application.App, *testfixture.ColdRuntime, *testfixture.WorkloadFixture, *testfixture.EgressFixture) {
	t.Helper()
	return SandboxFixtureWithBackend(t, fault, nil)
}

// SandboxCapacityFixture starts the sandbox fixture with explicit node capacity
// and the configured backend, so admission tests can exhaust the host budget.
func SandboxCapacityFixture(t *testing.T, options application.Options, factory func(*testfixture.ColdRuntime) loomtypes.Backend) (*application.App, *testfixture.ColdRuntime, loomtypes.Backend) {
	t.Helper()
	guest := &testfixture.WorkloadFixture{}
	proxy := &testfixture.EgressFixture{
		Binds: map[string]map[string]egress.Secret{},
	}
	options.Guest = guest
	options.Egress = proxy
	options.AdminToken = "fixture-root-token"
	service, runtime := ColdServiceWithOptions(t, options, factory)
	t.Cleanup(guest.Close)
	return service, runtime, service.Options.Backend
}

func SandboxFixtureWithBackend(t *testing.T, fault func(string) error, factory func(*testfixture.ColdRuntime) loomtypes.Backend) (*application.App, *testfixture.ColdRuntime, *testfixture.WorkloadFixture, *testfixture.EgressFixture) {
	t.Helper()
	guest := &testfixture.WorkloadFixture{}
	proxy := &testfixture.EgressFixture{
		Binds: map[string]map[string]egress.Secret{},
	}
	service, runtime := ColdServiceWithOptions(t, application.Options{
		Fault:      fault,
		Guest:      guest,
		Egress:     proxy,
		AdminToken: "fixture-root-token",
	}, factory)
	t.Cleanup(guest.Close)
	return service, runtime, guest, proxy
}
