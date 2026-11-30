package sandbox_test

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/egress"
	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/operation"
	sandboxpkg "github.com/woxQAQ/haven/sandbox"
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
			principal := authorization.Principal{
				TenantID: "tenant",
			}
			claim := (testfixture.SandboxClaims{
				App: service,
			}).Claim(t, "claim", nil, egress.Policy{
				Mode: "none",
			})
			paused, err := service.CommandAdmission.Execute(ctx, principal, "pause", operation.Intent{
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
			 (SELECT COUNT(*) FROM quota_resources WHERE deleted_at IS NULL AND tenant_id='tenant' AND kind='snapshot' AND resource_key=?)`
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
			command := operation.Intent{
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
			for _, original := range []operation.State{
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
	secretFlag := false
	const secret = "fixture-host-value-never-a-real-credential"
	env := map[string]types.EnvVar{
		"TOKEN": {
			Guest: &secretFlag,
			Inject: &egress.Injection{
				Hosts: []string{
					"api.example.com",
				},
				Header:      "Authorization",
				Placeholder: "placeholder",
			},
		},
	}
	acceptedOperation := (testfixture.SandboxClaims{
		App: service,
	}).VersionedClaim(t, "secret-claim", env, map[string]string{
		"TOKEN": secret,
	}, egress.Policy{
		Mode: "proxy",
	})
	var dbgGen, dbgDel string
	var dbgSec int
	_ = service.State.Database().QueryRow("SELECT settings_generation, json_array_length(json_extract(CAST(settings AS TEXT),'$.secrets')) FROM sandboxes WHERE id=?", acceptedOperation.Result.SandboxID).Scan(&dbgGen, &dbgSec)
	t.Logf("claim settings row gen=%s del=%q secrets=%v", dbgGen, dbgDel, dbgSec)
	claimSettings, _ := sandboxpkg.LoadSettings(context.Background(), service.State.Database(), acceptedOperation.Result.SandboxID)
	t.Logf("claim settings env=%v secrets=%v version=%q", claimSettings.Env, len(claimSettings.Secrets), claimSettings.CredentialsVersion)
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
	if _, err = restarted.Dataplane.AdmitData(context.Background(), authorization.Principal{
		TenantID: "tenant",
	}, acceptedOperation.Result.SandboxID); err != nil {
		t.Fatal("restart lost resolvable host credentials", err)
	}
	// A retry under the same key and version resumes the original configure.
	configured, err := restarted.Sandboxes.AdmitConfigure(context.Background(), authorization.Principal{
		TenantID: "tenant",
	}, "resupply", operation.Intent{
		Action:             "configure",
		SandboxID:          acceptedOperation.Result.SandboxID,
		Env:                env,
		CredentialsVersion: claimCredentialsVersion(t, restarted, acceptedOperation.Result.SandboxID),
		Policy: egress.Policy{
			Mode: "proxy",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = restarted.OperationMonitor.Wait(ctx, authorization.Principal{
		TenantID: "tenant",
	}, configured.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = restarted.Dataplane.AdmitData(ctx, authorization.Principal{
		TenantID: "tenant",
	}, acceptedOperation.Result.SandboxID); err != nil {
		t.Fatal(err)
	}
	// Switching to another credential version is a different request: the
	// new configuration takes a fresh idempotency identity.
	replacementVersion, err := restarted.State.Credentials().WriteSecretVersion("tenant", map[string]string{
		"TOKEN": "different-useless-value",
	})
	if err != nil {
		t.Fatal(err)
	}
	changed := env
	changed["TOKEN"] = env["TOKEN"]
	configuredAgain, err := restarted.Sandboxes.AdmitConfigure(context.Background(), authorization.Principal{
		TenantID: "tenant",
	}, "resupply-2", operation.Intent{
		Action:             "configure",
		SandboxID:          acceptedOperation.Result.SandboxID,
		Env:                changed,
		CredentialsVersion: replacementVersion,
		Policy: egress.Policy{
			Mode: "proxy",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = restarted.OperationMonitor.Wait(ctx, authorization.Principal{
		TenantID: "tenant",
	}, configuredAgain.ID); err != nil {
		t.Fatal(err)
	}
	if configuredAgain.ID == configured.ID {
		t.Fatal("a different credential version reused the original configure identity")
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
	t.Logf("debug settings env=%v secrets=%v version=%q", settings.Env, len(settings.Secrets), settings.CredentialsVersion)
	return settings.CredentialsVersion
}
