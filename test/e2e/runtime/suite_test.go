//go:build privileged

package runtime_test

import (
	"context"
	"testing"
	"time"

	rtharness "github.com/woxQAQ/silo/test/harness/runtime"
)

// TestSiloRuntimeSuite bootstraps one isolated Silo deployment inside fresh
// user/net/mount/PID namespaces (via scripts/run-runtime.sh) and executes each
// runtime E2E scenario in its own freshly provisioned tenant.
func TestSiloRuntimeSuite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 17*time.Minute)
	defer cancel()

	dep := rtharness.StartPrivate(t, ctx)

	t.Run("adoption", func(t *testing.T) {
		runLiveDaemonAdoption(t, ctx, dep)
	})
	t.Run("lifecycle", func(t *testing.T) {
		runMicroVMLifecycle(t, ctx, dep)
	})
	t.Run("provisioning", func(t *testing.T) {
		runProvisioningTiers(t, ctx, dep)
	})
	t.Run("network-direct", func(t *testing.T) {
		runGuestDirectTCP(t, ctx, dep)
	})
	t.Run("network-proxy", func(t *testing.T) {
		runGuestProxyAndSecrets(t, ctx, dep)
	})
	t.Run("freezer-wake", func(t *testing.T) {
		runFreezerDaemonWake(t, ctx, dep)
	})
}

// TestExternalMicroVMLifecycle runs the black-box microVM lifecycle suite
// against a caller-provisioned Silo deployment configured via SANDBOX_E2E_*.
func TestExternalMicroVMLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	dep := rtharness.ConnectExternal(t)
	runMicroVMLifecycle(t, ctx, dep)
}
