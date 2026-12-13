package component_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/dataplane"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/sqlite"
	"github.com/woxQAQ/silo/internal/syncx"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestSiloDataReadinessRenewsWithoutRenewingAttachedStreams(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	delivery, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(harness.DefaultShape),
		TTLSeconds: 1,
		AutoRenew:  true,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := delivery.Sandbox.ID
	initial, err := cp.App.Catalog.Get(ctx, cp.Tenant, id)
	if err != nil {
		t.Fatal(err)
	}

	ready, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, id)
	if err != nil || !ready.Deadline.After(initial.Deadline) || ready.ConfigRevision != initial.ConfigRevision+1 {
		t.Fatalf("fresh readiness did not renew lease once: before=%+v after=%+v err=%v", initial, ready, err)
	}

	upstream, err := cp.App.Dataplane.Connect(ctx, cp.Tenant, id)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = upstream.Close()
	}()

	connected, err := cp.App.Catalog.Get(ctx, cp.Tenant, id)
	if err != nil || !connected.Deadline.After(ready.Deadline) || connected.ConfigRevision != ready.ConfigRevision+1 {
		t.Fatalf("fresh connect did not renew lease once: prev=%+v cur=%+v err=%v", ready, connected, err)
	}

	one, two := net.Pipe()
	defer func() {
		_ = one.Close()
	}()
	defer func() {
		_ = two.Close()
	}()

	downstream, err := cp.App.Dataplane.Attach(ctx, cp.Tenant, dataplane.HandoffRequest{
		SandboxID: id,
		Upstream:  upstream,
		Accept: func() (net.Conn, error) {
			return one, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = downstream.Close()
	}()

	attached, err := cp.App.Catalog.Get(ctx, cp.Tenant, id)
	if err != nil || !attached.Deadline.Equal(connected.Deadline) || attached.ConfigRevision != connected.ConfigRevision {
		t.Fatalf("downstream handoff unexpectedly renewed lease: before=%+v after=%+v err=%v", connected, attached, err)
	}

	renewed, err := cp.App.Sandbox.Renew(ctx, cp.Tenant, "", id, types.RenewSandboxRequest{
		TTLSeconds: 60,
	})
	if err != nil || !renewed.Deadline.After(connected.Deadline) {
		t.Fatalf("explicit renew failed: %+v, %v", renewed, err)
	}

	waitPastFirstCheck := max(time.Until(connected.Deadline)+150*time.Millisecond, 150*time.Millisecond)
	type doneSignal interface{ Done() <-chan struct{} }
	select {
	case <-upstream.(doneSignal).Done():
		t.Fatal("valid upstream was revoked during lease enforcement after renew")
	case <-downstream.(doneSignal).Done():
		t.Fatal("valid downstream was revoked during lease enforcement after renew")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-time.After(waitPastFirstCheck):
	}

	observed, err := cp.App.Catalog.Get(ctx, cp.Tenant, id)
	if err != nil || !observed.Deadline.Equal(renewed.Deadline) || observed.ConfigRevision != renewed.ConfigRevision {
		t.Fatalf("attached stream mutated lease during enforcement: want=%+v got=%+v err=%v", renewed, observed, err)
	}

	if _, err = cp.App.Dataplane.Connect(ctx, auth.Principal{
		TenantID: "other",
	}, id); !errors.Is(err, auth.ErrNotVisible) {
		t.Fatalf("foreign tenant Connect returned %v, want auth.ErrNotVisible", err)
	}
}

func TestSiloDownstreamHandoffRejectsSupersededConfiguration(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	delivery, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		Image: harness.DefaultImage,
		Shape: harness.ShapePtr(harness.DefaultShape),
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := delivery.Sandbox.ID

	upstream, err := cp.App.Dataplane.Connect(ctx, cp.Tenant, id)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = upstream.Close()
	}()

	if _, err = cp.App.Sandbox.Configure(ctx, cp.Tenant, "", id, types.ConfigureSandboxRequest{
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
		Env: map[string]string{
			"VERSION": "next",
		},
	}); err != nil {
		t.Fatal(err)
	}

	accepted := false
	downstream, err := cp.App.Dataplane.Attach(ctx, cp.Tenant, dataplane.HandoffRequest{
		SandboxID: id,
		Upstream:  upstream,
		Accept: func() (net.Conn, error) {
			accepted = true
			one, two := net.Pipe()
			_ = two.Close()
			return one, nil
		},
	})
	if !errors.Is(err, dataplane.ErrConflict) || accepted || downstream != nil {
		t.Fatalf("late handoff accepted superseded upstream: accepted=%v err=%v", accepted, err)
	}
}

func TestSiloDataAdmissionRepeatsFinalGuard(t *testing.T) {
	t.Parallel()
	for _, change := range []string{"configuration", "release", "shutdown"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()
			cp := harness.OpenControlPlane(t, nil)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			delivery, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
				Image: harness.DefaultImage,
				Shape: harness.ShapePtr(harness.DefaultShape),
				Policy: types.Policy{
					Mode: types.PolicyModeNone,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			id := delivery.Sandbox.ID

			entered, release := make(chan struct{}), make(chan struct{})
			cp.Guest.Before = func(name string, _ host.Resource) error {
				if name == "connect" {
					close(entered)
					<-release
				}
				return nil
			}
			type result struct {
				conn net.Conn
				err  error
			}
			done := make(chan result, 1)
			go func() {
				conn, err := cp.App.Dataplane.Connect(ctx, cp.Tenant, id)
				done <- result{conn, err}
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}

			switch change {
			case "configuration":
				if _, err := cp.App.Sandbox.Configure(ctx, cp.Tenant, "", id, types.ConfigureSandboxRequest{
					Env: map[string]string{
						"REVISION": "new",
					},
					Policy: types.Policy{
						Mode: types.PolicyModeNone,
					},
				}); err != nil {
					t.Fatal(err)
				}
			case "release":
				if _, err := cp.App.Sandbox.Release(ctx, cp.Tenant, "", id, time.Time{}); err != nil {
					t.Fatal(err)
				}
			case "shutdown":
				shutdownCtx, stop := context.WithTimeout(ctx, 5*time.Millisecond)
				defer stop()
				_ = cp.App.Close(shutdownCtx)
				if unexpected, err := sqlite.Open(cp.StateDir, false); !errors.Is(err, store.ErrConflict) {
					if unexpected != nil {
						_ = unexpected.Close()
					}
					t.Fatalf("shutdown did not retain writer lock during pending data call: %v", err)
				}
			}

			close(release)
			select {
			case res := <-done:
				if res.conn != nil {
					_ = res.conn.Close()
					t.Fatal("late connection escaped final admission guard")
				}
				if !errors.Is(res.err, dataplane.ErrConflict) && !errors.Is(res.err, syncx.ErrClosing) {
					t.Fatalf("%s returned %v, want dataplane.ErrConflict or syncx.ErrClosing", change, res.err)
				}
			case <-ctx.Done():
				t.Fatal(fmt.Errorf("data admission did not finish: %w", ctx.Err()))
			}
		})
	}
}

func TestDataplaneAutoResumeAndRestartRebind(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	delivery, err := cp.App.Sandbox.Claim(ctx, cp.Tenant, "", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(harness.DefaultShape),
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeProxy,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := delivery.Sandbox.ID

	paused, err := cp.App.Sandbox.Pause(ctx, cp.Tenant, "", id, time.Time{})
	if err != nil || paused.State != types.StatePaused {
		t.Fatalf("pause = %+v, %v", paused, err)
	}
	resumed, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, id)
	if err != nil || resumed.State != types.StateRunning {
		t.Fatalf("auto-resume admit = %+v, %v", resumed, err)
	}

	beforeDeadline := resumed.Deadline
	cp.Reopen(t, nil)

	after, err := cp.App.Catalog.Get(ctx, cp.Tenant, id)
	if err != nil || after.State != types.StateRunning {
		t.Fatalf("after restart get = %+v, %v", after, err)
	}
	if !after.Deadline.Equal(beforeDeadline) {
		t.Fatalf("restart rebind unexpectedly changed deadline: before=%v after=%v", beforeDeadline, after.Deadline)
	}
	if _, err := cp.App.Dataplane.AdmitData(ctx, cp.Tenant, id); err != nil {
		t.Fatalf("admit after restart failed: %v", err)
	}
}
