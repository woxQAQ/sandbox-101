package workflows_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/woxQAQ/haven/api"
	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestPublicClaimRetryIdentity(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, source := range []string{
		"cold",
		"golden",
		"warm",
	} {
		t.Run(source, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			var app *application.App
			command := types.Command{
				Action:     "claim",
				TTLSeconds: 60,
			}
			var warmVM string
			switch source {
			case "cold":
				app, _, _, _ = testapp.SandboxFixture(t)
				command.Image, command.Shape = testfixture.ColdImage, testfixture.ColdShape
			case "golden", "warm":
				target := 0
				if source == "warm" {
					target = 1
				}
				app, _, _ = testapp.GoldenSupplyFixture(t, target)
				command.SnapshotID = testapp.WarmSnapshot(t, app)
				if source == "warm" {
					refill, err := app.CommandAdmission.Execute(ctx, authorization.Principal{
						TenantID: "tenant",
					}, "refill", workflow.Intent{
						Action:     "refill",
						SnapshotID: command.SnapshotID,
					})
					if err != nil || refill.Result.VMID == "" {
						t.Fatalf("refill did not deliver a VM: %v", err)
					}
					testutil.WaitFixtureWorker(t, app, refill.ID)
					warmVM = refill.Result.VMID
				}
			}
			hostOnly := false
			command.Env = map[string]types.EnvVar{
				"API_KEY": {
					Guest: &hostOnly,
					Inject: &types.Injection{
						Hosts: []string{
							"example.test",
						},
						Header: "X-API-Key",
					},
				},
				"VISIBLE": {
					Inject: &types.Injection{
						Hosts: []string{},
					},
				},
			}
			version := func(value string) string {
				t.Helper()
				id, err := app.State.Credentials().WriteSecretVersion("tenant", map[string]string{
					"API_KEY": value,
				})
				if err != nil {
					t.Fatal(err)
				}
				return id
			}
			command.CredentialsVersion = version("fixture-original")
			changedVersion := command
			changedVersion.CredentialsVersion = version("fixture-replacement")
			changedTTL := command
			changedTTL.TTLSeconds++

			changes := map[string]types.Command{
				"lease":       changedTTL,
				"credentials": changedVersion,
			}
			inlineCredential := command
			descriptor := command.Env["API_KEY"]
			descriptor.Value = "fixture-inline-value"
			inlineCredential.Env = maps.Clone(command.Env)
			inlineCredential.Env["API_KEY"] = descriptor
			changes["inline_credential"] = inlineCredential
			missingSource := command
			missingSource.Image, missingSource.SnapshotID = "", ""
			changes["missing_source"] = missingSource
			changedSource := command
			if source == "cold" {
				changedSource.Shape.VCPUs++
				changes["shape"] = changedSource
			} else {
				// A cold start is also a valid request for this tenant and image.
				changedSource.Image, changedSource.Shape = testfixture.ColdImage, testfixture.ColdShape
				changedSource.SnapshotID = ""
				changes["source"] = changedSource
				otherSnapshot := command
				otherSnapshot.SnapshotID = "snap-00000000000000000000000000000000"
				changes["snapshot_id"] = otherSnapshot
			}
			changedHosts := command
			changedHosts.Env = maps.Clone(command.Env)
			changedHosts.Env["VISIBLE"] = types.EnvVar{
				Inject: &types.Injection{
					Hosts: []string{
						"example.test",
					},
				},
			}
			changes["injection_hosts"] = changedHosts
			result := exercisePublicRetry(t, ctx, app, "/v1/sandboxes", command, changes, inlineCredential)
			if result.Sandbox == nil || result.Sandbox.ProvisionSource != source {
				t.Fatalf("claim did not deliver a %s sandbox", source)
			}
			if source == "warm" && result.Sandbox.VMID != warmVM {
				t.Fatalf("warm claim delivered VM %q, refill delivered %q", result.Sandbox.VMID, warmVM)
			}
		})
	}
}

func TestPublicRenewRetryIdentity(t *testing.T) {
	testutil.ParallelLifecycle(t)
	app, _, _, _ := testapp.SandboxFixture(t)
	claim := (testfixture.SandboxClaims{
		App: app,
	}).Claim(t, "source", nil, types.Policy{
		Mode: "none",
	})
	hostOnly := false
	descriptor := types.EnvVar{
		Guest: &hostOnly,
		Inject: &types.Injection{
			Header: "X-API-Key",
			Hosts: []string{
				"example.test",
			},
		},
	}
	version, err := app.State.Credentials().WriteSecretVersion("tenant", map[string]string{
		"API_KEY": "fixture-stored",
	})
	if err != nil {
		t.Fatal(err)
	}
	renew := types.Command{
		Action:             "renew",
		TTLSeconds:         120,
		CredentialsVersion: version,
		Env: map[string]types.EnvVar{
			"API_KEY": descriptor,
			"LABEL": {
				Value: "visible",
			},
		},
	}
	inline := renew
	inline.Env = maps.Clone(renew.Env)
	descriptor.Value = "fixture-inline"
	inline.Env["API_KEY"] = descriptor
	changed := renew
	changed.TTLSeconds++
	result := exercisePublicRetry(t, t.Context(), app, "/v1/sandboxes/"+claim.Result.SandboxID+"/renew", renew, map[string]types.Command{
		"inline_credential": inline,
		"duration":          changed,
	}, inline)
	if result.Sandbox == nil || result.Sandbox.TTLSeconds != renew.TTLSeconds {
		t.Fatal("renew did not deliver the requested lease")
	}
}

func TestPublicBuildRetryIdentity(t *testing.T) {
	testutil.ParallelLifecycle(t)
	ctx := t.Context()
	app, _, _, _ := testapp.SandboxFixtureWithBackend(t, nil, testfixture.RestorableBackend)
	version, err := app.State.Credentials().WriteSecretVersion("tenant", map[string]string{
		"API_KEY": "fixture-stored",
	})
	if err != nil {
		t.Fatal(err)
	}
	hostOnly := false
	descriptor := types.EnvVar{
		Guest: &hostOnly,
		Inject: &types.Injection{
			Hosts: []string{
				"example.test",
			},
			Header: "X-API-Key",
		},
	}
	build := types.Command{
		Action: "build",
		Image:  testfixture.ColdImage,
		Shape:  testfixture.ColdShape,
		Env: map[string]types.EnvVar{
			"API_KEY": descriptor,
		},
		CredentialsVersion: version,
	}
	inline := build
	descriptor.Value = "fixture-inline"
	inline.Env = map[string]types.EnvVar{
		"API_KEY": descriptor,
	}
	result := exercisePublicRetry(t, ctx, app, "/v1/builds", build, map[string]types.Command{
		"inline_credential": inline,
	}, inline)
	if result.Checkpoint == nil || result.Checkpoint.ID == "" {
		t.Fatal("build returned no published snapshot")
	}
}

func TestPublicForkRetryIdentity(t *testing.T) {
	testutil.ParallelLifecycle(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	app, _, _, _ := testapp.SandboxFixtureWithBackend(t, nil, testfixture.RestorableBackend)
	policy := types.Policy{
		Mode: "none",
	}
	source := (testfixture.SandboxClaims{
		App: app,
	}).Claim(t, "source", nil, policy)
	path := "/v1/sandboxes/" + source.Result.SandboxID + "/fork"
	command := types.Command{
		Action: "fork",
	}
	explicitCount := command
	explicitCount.Count = 1
	// Explicitly submitting the inherited policy changes the public request.
	explicitPolicy := command
	explicitPolicy.Policy = policy
	result := exercisePublicRetry(t, ctx, app, path, command, map[string]types.Command{
		"explicit_count":  explicitCount,
		"explicit_policy": explicitPolicy,
	})
	if len(result.Sandboxes) != 1 || result.Sandboxes[0].ID == "" || result.Sandboxes[0].Policy.Mode != policy.Mode {
		t.Fatal("fork did not deliver one branch with the inherited policy")
	}
}

// exercisePublicRetry compares the complete synchronous delivery (including tokens)
// while both callers address the same tenant and idempotency key.
func exercisePublicRetry(t *testing.T, ctx context.Context, app *application.App, path string, command types.Command, changes map[string]types.Command, invalidFirst ...types.Command) types.Result {
	t.Helper()
	const tenantToken = "fixture-retry-tenant"
	_, err := app.Tenants.PutTenant(ctx, authorization.Principal{
		Root: true,
	}, types.Tenant{
		ID:            "tenant",
		Token:         tenantToken,
		MaxSandboxes:  10,
		MaxStorageMiB: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	var original types.Result
	for _, phase := range []string{
		"before_restart",
		"after_restart",
	} {
		if phase == "after_restart" {
			app = testapp.ReopenCloneService(t, app, app.Options.Backend)
		}
		handler := api.New(api.Services{
			Authentication:   app.Authentication,
			CommandAdmission: app.CommandAdmission,
			OperationMonitor: app.OperationMonitor,
			OperationViews:   app.OperationViews,
		})
		post := func(t *testing.T, token string, body types.Command, wantStatus int, response any) {
			t.Helper()
			payload, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, path, bytes.NewReader(payload))
			req.Header.Set("Authorization", "Bearer "+token)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", "retry-key")
			req.Header.Set("X-Tenant-ID", "tenant")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != wantStatus {
				t.Fatalf("POST %s returned HTTP %d, want %d", path, rec.Code, wantStatus)
			}
			if err := json.Unmarshal(rec.Body.Bytes(), response); err != nil {
				t.Fatal(err)
			}
		}
		if phase == "before_restart" {
			for _, invalid := range invalidFirst {
				var failure types.ApiError
				post(t, tenantToken, invalid, http.StatusBadRequest, &failure)
				if failure.Code != types.CodeInvalid {
					t.Fatalf("rejected admission returned error code %q", failure.Code)
				}
				if _, err := workflow.New(app.State.Database()).OperationIDByTenantKey(ctx, "tenant", "retry-key"); !errors.Is(err, sql.ErrNoRows) {
					t.Fatalf("operation lookup after rejected admission returned %v, want no row", err)
				}
			}
			post(t, tenantToken, command, http.StatusOK, &original)
			if original.OperationID == "" {
				t.Fatal("admission returned an empty operation ID")
			}
			// Advance the live lease so reconstructing a claim result from the current
			// sandbox would return a different deadline and TTL on replay.
			if command.Action == "claim" {
				if original.Sandbox == nil {
					t.Fatal("claim returned no sandbox")
				}
				_, err := app.CommandAdmission.Execute(ctx, authorization.Principal{
					TenantID: "tenant",
				}, "renew", workflow.Intent{
					Action:     "renew",
					SandboxID:  original.Sandbox.ID,
					TTLSeconds: command.TTLSeconds + 30,
				})
				if err != nil {
					t.Fatalf("renewing delivered sandbox: %v", err)
				}
			}
		}
		t.Run(phase, func(t *testing.T) {
			assertConflict := func(t *testing.T, token string, body types.Command) {
				t.Helper()
				var failure types.ApiError
				post(t, token, body, http.StatusConflict, &failure)
				if failure.Code != types.CodeConflict {
					t.Fatalf("public error code = %q, want %q", failure.Code, types.CodeConflict)
				}
			}
			for name, changed := range changes {
				t.Run(name, func(t *testing.T) {
					assertConflict(t, tenantToken, changed)
				})
			}
			t.Run("caller", func(t *testing.T) {
				assertConflict(t, app.Options.AdminToken, command)
			})
			t.Run("replay", func(t *testing.T) {
				var replay types.Result
				post(t, tenantToken, command, http.StatusOK, &replay)
				if !reflect.DeepEqual(original, replay) {
					t.Fatalf("operation %s replayed with a different delivery (operation %s)", original.OperationID, replay.OperationID)
				}
			})
		})
	}
	return original
}
