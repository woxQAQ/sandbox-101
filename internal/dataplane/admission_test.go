package dataplane_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/dataplane"
	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestHavenDataReadinessRenewsWithoutRenewingAttachedStreams(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	principal := auth.Principal{
		TenantID: "tenant",
	}
	accepted, err := service.CommandAdmission.Execute(ctx, principal, "auto-renew-stream", workflow.Intent{
		Action:     "claim",
		Image:      testfixture.ColdImage,
		Shape:      testfixture.ColdShape,
		TTLSeconds: 1,
		AutoRenew:  true,
		Policy: types.Policy{
			Mode: "none",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := accepted.Result.SandboxID
	initial, err := service.Catalog.Get(ctx, principal, id)
	if err != nil {
		t.Fatal(err)
	}
	ready, err := service.Dataplane.AdmitData(ctx, principal, id)
	if err != nil || !ready.Deadline.After(initial.Deadline) {
		t.Fatal("fresh readiness did not renew the lease", initial.Deadline, ready.Deadline, err)
	}
	upstream, err := service.Dataplane.Connect(ctx, principal, id)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = upstream.Close()
	}()
	connected, err := service.Catalog.Get(ctx, principal, id)
	if err != nil || !connected.Deadline.After(ready.Deadline) {
		t.Fatal("fresh connection readiness did not renew the lease", connected.Deadline, err)
	}
	one, two := net.Pipe()
	defer func() {
		_ = one.Close()
	}()
	defer func() {
		_ = two.Close()
	}()
	downstream, err := service.Dataplane.Attach(ctx, principal, dataplane.HandoffRequest{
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
	attached, err := service.Catalog.Get(ctx, principal, id)
	if err != nil || !attached.Deadline.Equal(connected.Deadline) {
		t.Fatal("downstream handoff renewed the original upstream lease", attached.Deadline, err)
	}
	// Extend the lease in SQLite without disturbing the enforcement timer that
	// was armed from connected.Deadline (~1s). Waiting past connected.Deadline
	// guarantees enforceLease actually wakes, runs finalAdmission, keeps both
	// valid endpoints open, and does not renew the lease itself.
	if _, err = service.CommandAdmission.Execute(ctx, principal, "renew-for-enforcement", workflow.Intent{
		Action:     "renew",
		SandboxID:  id,
		TTLSeconds: 60,
	}); err != nil {
		t.Fatal(err)
	}
	renewed, err := service.Catalog.Get(ctx, principal, id)
	if err != nil || !renewed.Deadline.After(connected.Deadline) {
		t.Fatal("explicit renew did not advance lease deadline", renewed.Deadline, connected.Deadline, err)
	}
	waitPastFirstCheck := max(time.Until(connected.Deadline)+150*time.Millisecond, 150*time.Millisecond)
	type doneSignal interface{ Done() <-chan struct{} }
	select {
	case <-upstream.(doneSignal).Done():
		t.Fatal("valid upstream was revoked during lease enforcement")
	case <-downstream.(doneSignal).Done():
		t.Fatal("valid downstream was revoked during lease enforcement")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-time.After(waitPastFirstCheck):
	}
	observed, err := service.Catalog.Get(ctx, principal, id)
	if err != nil || !observed.Deadline.Equal(renewed.Deadline) {
		t.Fatal("an attached stream renewed its lease during enforcement", observed.Deadline, renewed.Deadline, err)
	}
	if _, err = service.Dataplane.Connect(ctx, auth.Principal{
		TenantID: "other",
	}, id); !errors.Is(err, errs.ErrNotVisible) {
		t.Fatalf("foreign tenant Connect returned %v, want ErrNotVisible", err)
	}
}

func TestHavenDownstreamHandoffRetainsOriginalConfiguration(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixture(t)
	principal := auth.Principal{
		TenantID: "tenant",
	}
	acceptedRecord := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "handoff", nil, types.Policy{
		Mode: "none",
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	upstream, err := service.Dataplane.Connect(ctx, principal, acceptedRecord.Result.SandboxID)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = upstream.Close()
	}()
	if _, err = service.CommandAdmission.Execute(ctx, principal, "handoff-new-configuration", workflow.Intent{
		Action:    "configure",
		SandboxID: acceptedRecord.Result.SandboxID,
		Policy: types.Policy{
			Mode: "none",
		},
		Env: map[string]string{
			"VERSION": "next",
		},
	}); err != nil {
		t.Fatal(err)
	}
	accepted := false
	downstream, err := service.Dataplane.Attach(ctx, principal, dataplane.HandoffRequest{
		SandboxID: acceptedRecord.Result.SandboxID,
		Upstream:  upstream,
		Accept: func() (net.Conn, error) {
			accepted = true
			one, two := net.Pipe()
			_ = two.Close()
			return one, nil
		},
	})
	if !errors.Is(err, errs.ErrConflict) || accepted || downstream != nil {
		t.Fatal("late HTTP handoff accepted a superseded upstream", accepted, err)
	}
}

func TestHavenDataAdmissionRepeatsFinalGuard(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, tc := range []struct {
		change  string
		wantErr error
	}{
		{"configuration", errs.ErrConflict},
		{"configuration_provenance", errs.ErrManualRecovery},
		{"unverified_instance", errs.ErrConflict},
		{"deadline", errs.ErrConflict},
		{"shutdown", errs.ErrConflict},
	} {
		change := tc.change
		t.Run(change, func(t *testing.T) {
			service, _, guest, _ := testapp.SandboxFixture(t)
			principal := auth.Principal{
				TenantID: "tenant",
			}
			claim := (testfixture.SandboxClaims{
				App: service,
			}).Claim(t, "claim", nil, types.Policy{
				Mode: "none",
			})
			testutil.WaitFixtureWorker(t, service, claim.ID)
			entered, release := make(chan struct{}), make(chan struct{})
			guest.Before = func(name string, _ loomtypes.Resource) error {
				if name == "connect" {
					close(entered)
					<-release
				}
				return nil
			}
			type result struct {
				connection net.Conn
				err        error
			}
			done := make(chan result, 1)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			go func() {
				connection, err := service.Dataplane.Connect(ctx, principal, claim.Result.SandboxID)
				done <- result{connection, err}
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			sandboxView, err := service.Catalog.Get(ctx, principal, claim.Result.SandboxID)
			if err != nil {
				t.Fatal(err)
			}
			switch change {
			case "configuration":
				if _, err = service.CommandAdmission.Execute(ctx, principal, "configure", workflow.Intent{
					Action:    "configure",
					SandboxID: sandboxView.ID,
					Env: map[string]string{
						"REVISION": "new",
					},
					Policy: types.Policy{
						Mode: "none",
					},
				}); err != nil {
					t.Fatal(err)
				}
			case "configuration_provenance":
				if _, err = service.State.Database().Exec("UPDATE sandboxes SET settings=replace(CAST(settings AS TEXT),'\"env\"','\"unpublished_env\"') WHERE id=?", sandboxView.ID); err != nil {
					t.Fatal(err)
				}
			case "unverified_instance":
				if _, err = service.State.Database().Exec("UPDATE vms SET verified=0 WHERE id=?", sandboxView.VMID); err != nil {
					t.Fatal(err)
				}
			case "deadline":
				settings, loadErr := sandbox.LoadSettings(ctx, service.State.Database(), sandboxView.ID)
				if loadErr != nil {
					t.Fatal(loadErr)
				}
				settings.Deadline = time.Now().UTC().Add(-time.Second)
				if _, err = service.State.Database().Exec("UPDATE sandboxes SET settings=? WHERE id=?", workflow.Encode(settings), sandboxView.ID); err != nil {
					t.Fatal(err)
				}
			case "shutdown":
				shutdownCtx, stop := context.WithTimeout(ctx, 5*time.Millisecond)
				defer stop()
				_ = service.Close(shutdownCtx)
				if unexpected, err := testapp.OpenStore(service.State.Directory(), false); !errors.Is(err, store.ErrConflict) {
					if unexpected != nil {
						_ = unexpected.Close()
					}
					t.Fatal("shutdown did not retain writer during pending data call", err)
				}
			}
			close(release)
			select {
			case result := <-done:
				if result.connection != nil {
					_ = result.connection.Close()
					t.Fatal("late connection escaped final admission guard")
				}
				if !errors.Is(result.err, tc.wantErr) {
					t.Fatalf("%s returned %v, want %v", change, result.err, tc.wantErr)
				}
			case <-ctx.Done():
				t.Fatal(fmt.Errorf("data admission did not finish: %w", ctx.Err()))
			}
		})
	}
}
