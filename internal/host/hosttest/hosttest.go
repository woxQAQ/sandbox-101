// Package hosttest provides reusable contract conformance suites for
// implementations of internal/host ports.
package hosttest

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/internal/host"
)

// RunBackendContract verifies the core host.Backend lifecycle contract:
//   - Compatibility returns a non-empty format identifier.
//   - Inspect on an unprepared instance reports Alive=false without error.
//   - Prepare -> Launch -> Boot -> Agent produces an Alive, Booted, unpaused observation with Network=false.
//   - SetNetworkEnabled toggles the observed link state.
//   - Pause -> Capture -> Unpause transitions Paused accurately.
//   - Stop -> Inspect reports Alive=false -> Remove succeeds cleanly.
func RunBackendContract(t *testing.T, setup func(t *testing.T) (host.Backend, host.Resource)) {
	t.Helper()

	t.Run("lifecycle", func(t *testing.T) {
		ctx := context.Background()
		backend, res := setup(t)

		if backend.Compatibility() == "" {
			t.Fatalf("Compatibility() returned empty string")
		}

		obs, err := backend.Inspect(ctx, res)
		if err != nil {
			t.Fatalf("Inspect before prepare: %v", err)
		}
		if obs.Alive {
			t.Fatalf("expected Alive=false before prepare, got %+v", obs)
		}

		if err := backend.Prepare(ctx, res); err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		if err := backend.Launch(ctx, res, false); err != nil {
			t.Fatalf("Launch: %v", err)
		}
		if err := backend.Boot(ctx, res, false); err != nil {
			t.Fatalf("Boot: %v", err)
		}
		if err := backend.Agent(ctx, res, false); err != nil {
			t.Fatalf("Agent: %v", err)
		}

		obs, err = backend.Inspect(ctx, res)
		if err != nil {
			t.Fatalf("Inspect running: %v", err)
		}
		if !obs.Alive || !obs.Booted || obs.Paused || obs.Network {
			t.Fatalf("unexpected running observation: %+v", obs)
		}

		if err := backend.SetNetworkEnabled(ctx, res, true); err != nil {
			t.Fatalf("SetNetworkEnabled(true): %v", err)
		}
		obs, err = backend.Inspect(ctx, res)
		if err != nil {
			t.Fatalf("Inspect network on: %v", err)
		}
		if !obs.Network {
			t.Fatalf("expected Network=true after enabling")
		}

		if err := backend.SetNetworkEnabled(ctx, res, false); err != nil {
			t.Fatalf("SetNetworkEnabled(false): %v", err)
		}
		obs, err = backend.Inspect(ctx, res)
		if err != nil {
			t.Fatalf("Inspect network off: %v", err)
		}
		if obs.Network {
			t.Fatalf("expected Network=false after disabling")
		}

		if err := backend.Pause(ctx, res); err != nil {
			t.Fatalf("Pause: %v", err)
		}
		obs, err = backend.Inspect(ctx, res)
		if err != nil {
			t.Fatalf("Inspect paused: %v", err)
		}
		if !obs.Alive || !obs.Paused {
			t.Fatalf("expected Alive=true Paused=true after Pause, got %+v", obs)
		}

		captureDir := filepath.Join(res.Dir, "capture", "contract")
		if err := os.MkdirAll(captureDir, 0o700); err != nil {
			t.Fatalf("MkdirAll captureDir: %v", err)
		}
		if err := backend.Capture(ctx, res, captureDir); err != nil {
			t.Fatalf("Capture: %v", err)
		}

		if err := backend.Unpause(ctx, res); err != nil {
			t.Fatalf("Unpause: %v", err)
		}
		obs, err = backend.Inspect(ctx, res)
		if err != nil {
			t.Fatalf("Inspect unpaused: %v", err)
		}
		if !obs.Alive || obs.Paused {
			t.Fatalf("expected Alive=true Paused=false after Unpause, got %+v", obs)
		}

		if err := backend.Stop(ctx, res); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		obs, err = backend.Inspect(ctx, res)
		if err != nil {
			t.Fatalf("Inspect stopped: %v", err)
		}
		if obs.Alive {
			t.Fatalf("expected Alive=false after Stop, got %+v", obs)
		}

		if err := backend.Remove(ctx, res); err != nil {
			t.Fatalf("Remove: %v", err)
		}
	})

	t.Run("network_policy", func(t *testing.T) {
		ctx := context.Background()
		backend, res := setup(t)
		polBackend, ok := backend.(host.NetworkPolicyBackend)
		if !ok {
			t.Skip("backend does not implement host.NetworkPolicyBackend")
		}
		policy := &host.NetworkPolicy{
			Version:        1,
			AllowedCIDRs:   []string{"93.184.216.0/24"},
			MaxConnections: 64,
		}
		if err := polBackend.InstallNetworkPolicy(ctx, res, policy); err != nil {
			t.Fatalf("InstallNetworkPolicy: %v", err)
		}
		if err := polBackend.VerifyNetworkPolicy(ctx, res, policy); err != nil {
			t.Fatalf("VerifyNetworkPolicy: %v", err)
		}
		if err := polBackend.InstallNetworkPolicy(ctx, res, nil); err != nil {
			t.Fatalf("InstallNetworkPolicy(nil): %v", err)
		}
		if err := polBackend.VerifyNetworkPolicy(ctx, res, policy); err == nil {
			t.Fatalf("VerifyNetworkPolicy(policy) succeeded after nil revocation")
		}
	})
}
