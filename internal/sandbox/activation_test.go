package sandbox_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	sandboxpkg "github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestHavenResumeActivationHandoffRejectsSQL(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, rejection := range []string{
		"ABORT,'private activation handoff refusal'",
		"IGNORE",
	} {
		t.Run(rejection, func(t *testing.T) {
			service, _, _, _ := testapp.SandboxFixtureWithBackend(t, nil, testfixture.RestorableBackend)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			principal := auth.Principal{
				TenantID: "tenant",
			}
			claim := (testfixture.SandboxClaims{
				App: service,
			}).Claim(t, "claim", nil, types.Policy{
				Mode: "none",
			})
			paused, err := service.CommandAdmission.Execute(ctx, principal, "pause", workflow.Intent{
				Action:    "pause",
				SandboxID: claim.Result.SandboxID,
			})
			if err != nil {
				t.Fatal(err)
			}
			before, err := service.Catalog.Get(ctx, principal, claim.Result.SandboxID)
			if err != nil || before.State != "paused" || before.SnapshotID == "" {
				t.Fatal("fixture lacks paused snapshot", before, err)
			}
			// The paused sandbox row is the sleep holder of its snapshot; the
			// snapshot charge outlives the sleep binding because its publication
			// still owns the bytes.
			const responsibility = `SELECT
			 (SELECT COUNT(*) FROM sandboxes WHERE id=? AND state='paused' AND snapshot_id=?),
			 (SELECT COUNT(*) FROM quota_resources WHERE tenant_id='tenant' AND kind='snapshot' AND resource_key=?)`
			checkResponsibility := func(sleeping, charged int) {
				t.Helper()
				var bindings, charges int
				if err := service.State.Database().QueryRowContext(ctx, responsibility, before.ID, before.SnapshotID, before.SnapshotID).Scan(&bindings, &charges); err != nil || bindings != sleeping || charges != charged {
					t.Fatal("sleep snapshot custody and charges diverged", bindings, charges, sleeping, charged, err)
				}
			}
			checkResponsibility(1, 1)
			if _, err = service.State.Database().Exec("CREATE TRIGGER reject_activation_completion BEFORE UPDATE OF status ON operation_steps WHEN OLD.action='activate' AND NEW.status='succeeded' BEGIN SELECT RAISE(" + rejection + "); END"); err != nil {
				t.Fatal(err)
			}
			command := workflow.Intent{
				Action:    "resume",
				SandboxID: before.ID,
			}
			failed, err := service.CommandAdmission.Execute(ctx, principal, "resume", command)
			if err == nil || failed.Status != "failed" {
				t.Fatal("activation succeeded without its final handoff", failed, err)
			}
			testutil.WaitFixtureWorker(t, service, failed.ID)
			checkResponsibility(1, 1)
			retained, err := service.Catalog.Get(ctx, principal, before.ID)
			if err != nil || retained.State != "paused" || retained.SnapshotID != before.SnapshotID {
				t.Fatal("failed activation lost recoverable paused source", retained, err)
			}
			if _, err = service.Dataplane.AdmitData(ctx, principal, before.ID); err == nil {
				t.Fatal("failed activation admitted data")
			}
			if _, err = service.State.Database().Exec("DROP TRIGGER reject_activation_completion"); err != nil {
				t.Fatal(err)
			}
			repaired, err := service.CommandAdmission.Execute(ctx, principal, "repair", command)
			if err != nil || repaired.Status != "succeeded" {
				t.Fatal("explicit resume could not reuse retained sleep source", repaired, err)
			}
			checkResponsibility(0, 1)
			if _, err = service.Dataplane.AdmitData(ctx, principal, before.ID); err != nil {
				t.Fatal("successful activation did not publish data readiness", err)
			}
			for _, original := range []workflow.State{
				paused,
				failed,
			} {
				unchanged, err := service.OperationMonitor.GetForTenant(ctx, "tenant", original.ID)
				if err != nil || !reflect.DeepEqual(unchanged, original) {
					t.Fatal("repair rewrote an original terminal", original, unchanged, err)
				}
			}
		})
	}
}

func TestHavenSecretRestart(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, guest, manager := testapp.SandboxFixture(t)
	const secret = "fixture-host-value-never-a-real-credential"
	env := map[string]string{
		"VISIBLE": "guest-ok",
	}
	entries := map[string]store.SecretEntry{
		"TOKEN": {
			Value: secret,
			Hosts: []string{
				"api.example.com",
			},
			Header:      "Authorization",
			Placeholder: "placeholder",
		},
	}
	acceptedOperation := (testfixture.SandboxClaims{
		App: service,
	}).VersionedClaim(t, "secret-claim", env, entries, types.Policy{
		Mode: "proxy",
	})
	if len(guest.Activations) != 1 || guest.Activations[0].Env["TOKEN"] != "placeholder" || guest.Activations[0].Env["VISIBLE"] != "guest-ok" {
		t.Fatalf("guest activation did not receive derived placeholder and visible env: %+v", guest.Activations)
	}
	for _, activation := range guest.Activations {
		for _, value := range activation.Env {
			if strings.Contains(value, secret) {
				t.Fatal("secret reached guest activation")
			}
		}
	}
	rows, err := service.State.Database().Query("SELECT CAST(request AS TEXT) FROM operations UNION ALL SELECT input FROM operation_steps UNION ALL SELECT CAST(settings AS TEXT) FROM sandboxes WHERE settings IS NOT NULL")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var body []byte
		if err = rows.Scan(&body); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(body), secret) {
			t.Fatal("host secret entered durable metadata")
		}
	}
	if err = rows.Close(); err != nil {
		t.Fatal(err)
	}
	if err = service.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	opts := service.Options
	opts.Initialize = false
	opts.Backend = runtime
	opts.Guest = guest
	opts.Egress = manager
	restarted, err := application.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = restarted.Close(context.Background())
	})
	// The frozen credential version resolves the values from the node-private
	// source, so a restart does not require re-delivering secret truth.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err = restarted.Dataplane.AdmitData(context.Background(), auth.Principal{
		TenantID: "tenant",
	}, acceptedOperation.Result.SandboxID); err != nil {
		t.Fatal("restart lost resolvable host credentials", err)
	}
	if bound := manager.Binds[acceptedOperation.Result.SandboxID]["TOKEN"]; bound.Value != secret {
		t.Fatalf("restart did not rebind original host secret: %+v", bound)
	}
	originalVersion := claimCredentialsVersion(t, restarted, acceptedOperation.Result.SandboxID)
	resupplyIntent := workflow.Intent{
		Action:             "configure",
		SandboxID:          acceptedOperation.Result.SandboxID,
		Env:                env,
		CredentialsVersion: originalVersion,
		Policy: types.Policy{
			Mode: "proxy",
		},
	}
	configured, err := restarted.Sandboxes.AdmitConfigure(context.Background(), auth.Principal{
		TenantID: "tenant",
	}, "resupply", resupplyIntent)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = restarted.OperationMonitor.Wait(ctx, auth.Principal{
		TenantID: "tenant",
	}, configured.ID); err != nil {
		t.Fatal(err)
	}
	// A retry under the same key and version replays the original configure.
	replayed, err := restarted.Sandboxes.AdmitConfigure(context.Background(), auth.Principal{
		TenantID: "tenant",
	}, "resupply", resupplyIntent)
	if err != nil || replayed.ID != configured.ID {
		t.Fatalf("same-key configure retry returned %+v, %v; want replay of %q", replayed, err, configured.ID)
	}
	if _, err = restarted.Dataplane.AdmitData(ctx, auth.Principal{
		TenantID: "tenant",
	}, acceptedOperation.Result.SandboxID); err != nil {
		t.Fatal(err)
	}
	// Switching to another credential version is a different request: reusing
	// the original key must conflict, and a fresh key binds the new secret.
	const replacementSecret = "different-useless-value"
	replacementVersion, err := restarted.State.Credentials().WriteSecretVersion("tenant", map[string]store.SecretEntry{
		"TOKEN": {
			Value: replacementSecret,
			Hosts: []string{
				"api.example.com",
			},
			Header:      "Authorization",
			Placeholder: "placeholder",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	replacementIntent := workflow.Intent{
		Action:             "configure",
		SandboxID:          acceptedOperation.Result.SandboxID,
		Env:                env,
		CredentialsVersion: replacementVersion,
		Policy: types.Policy{
			Mode: "proxy",
		},
	}
	if _, err = restarted.Sandboxes.AdmitConfigure(context.Background(), auth.Principal{
		TenantID: "tenant",
	}, "resupply", replacementIntent); !errors.Is(err, errs.ErrConflict) {
		t.Fatalf("different credential version under existing key returned %v, want ErrConflict", err)
	}
	configuredAgain, err := restarted.Sandboxes.AdmitConfigure(context.Background(), auth.Principal{
		TenantID: "tenant",
	}, "resupply-2", replacementIntent)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = restarted.OperationMonitor.Wait(ctx, auth.Principal{
		TenantID: "tenant",
	}, configuredAgain.ID); err != nil {
		t.Fatal(err)
	}
	if bound := manager.Binds[acceptedOperation.Result.SandboxID]["TOKEN"]; bound.Value != replacementSecret {
		t.Fatalf("configure with replacement version did not bind new secret: %+v", bound)
	}
	if configured.Result.SandboxID != acceptedOperation.Result.SandboxID || configuredAgain.Result.SandboxID != acceptedOperation.Result.SandboxID {
		t.Fatal("configuration changed sandbox identity")
	}
}

// claimCredentialsVersion reads the credential version frozen into the
// sandbox's active configuration for retry construction.
func claimCredentialsVersion(t *testing.T, service *application.App, sandboxID string) string {
	t.Helper()
	settings, err := sandboxpkg.LoadSettings(context.Background(), service.State.Database(), sandboxID)
	if err != nil {
		t.Fatal(err)
	}
	return settings.CredentialsVersion
}
