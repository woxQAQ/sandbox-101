// Package egresstest provides reusable contract conformance tests for
// implementations of internal/egress.Portal.
package egresstest

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/types"
)

// RunPortalContract verifies the core egress.Portal lifecycle invariants:
//   - Binding on an unknown sandbox returns ok=false.
//   - Bind in "none" mode records metadata (SandboxID, TenantID, Mode, VSockPath, Revision).
//   - Revoke clears Binding immediately and is idempotent.
//   - Close tears down active bindings cleanly.
func RunPortalContract(t *testing.T, newPortal func(t *testing.T) egress.Portal) {
	t.Helper()

	t.Run("bind_lookup_revoke_lifecycle", func(t *testing.T) {
		ctx := context.Background()
		portal := newPortal(t)
		t.Cleanup(func() {
			_ = portal.Close()
		})

		if _, ok := portal.Binding("sb-contract"); ok {
			t.Fatal("expected Binding=false before Bind")
		}

		vsock := filepath.Join(t.TempDir(), "vsock")
		target := egress.BindingTarget{
			SandboxID: "sb-contract",
			TenantID:  "ten-contract",
			VSockPath: vsock,
			Revision:  3,
		}
		if err := portal.Bind(ctx, target, types.Policy{
			Mode: types.PolicyModeNone,
		}, nil); err != nil {
			t.Fatalf("Bind(none): %v", err)
		}

		got, ok := portal.Binding("sb-contract")
		if !ok {
			t.Fatal("expected active binding after Bind")
		}
		if got.SandboxID != target.SandboxID || got.TenantID != target.TenantID || got.Mode != types.PolicyModeNone || got.VSockPath != vsock || got.Revision != 3 {
			t.Fatalf("unexpected binding metadata: %+v", got)
		}

		if err := portal.Revoke("sb-contract"); err != nil {
			t.Fatalf("Revoke: %v", err)
		}
		if _, ok := portal.Binding("sb-contract"); ok {
			t.Fatal("expected Binding=false after Revoke")
		}
		if err := portal.Revoke("sb-contract"); err != nil {
			t.Fatalf("second Revoke must be idempotent: %v", err)
		}
	})

	t.Run("close_clears_active_bindings", func(t *testing.T) {
		ctx := context.Background()
		portal := newPortal(t)
		target := egress.BindingTarget{
			SandboxID: "sb-close",
			TenantID:  "ten-close",
			VSockPath: filepath.Join(t.TempDir(), "vsock"),
			Revision:  1,
		}
		if err := portal.Bind(ctx, target, types.Policy{
			Mode: types.PolicyModeNone,
		}, nil); err != nil {
			t.Fatalf("Bind: %v", err)
		}
		if err := portal.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if _, ok := portal.Binding("sb-close"); ok {
			t.Fatal("expected Binding=false after Close")
		}
	})
}
