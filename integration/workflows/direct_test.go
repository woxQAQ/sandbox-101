package workflows_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestDirectClaimRetriesUnconfirmedDelivery(t *testing.T) {
	testutil.ParallelLifecycle(t)
	faults := &testfixture.SnapshotFaults{}
	service, runtime, _ := directFixtureWithFault(t, faults.Check)
	faults.Set(func(point string) error {
		if point == "activation_network_on" {
			return errs.ErrUnknown
		}
		return nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	principal := auth.Principal{
		TenantID: "tenant",
	}
	command := workflow.Intent{
		Action: "claim",
		Image:  testfixture.ColdImage,
		Shape:  testfixture.ColdShape,
		Policy: types.Policy{
			Mode: "direct",
			AllowedCIDRs: []string{
				"8.8.8.8/32",
			},
		},
	}
	pending, err := service.CommandAdmission.Execute(ctx, principal, "claim", command)
	if !errors.Is(err, errs.ErrUnknown) || pending.ID == "" || workflow.IsTerminal(pending.Status) {
		t.Fatalf("unconfirmed claim returned status %q, err %v", pending.Status, err)
	}
	step, err := machine.LoadResourceStep(ctx, service.State.Database(), pending.ID)
	if err != nil {
		t.Fatal(err)
	}
	obs, err := runtime.Inspect(ctx, step.Input.Resource)
	if err != nil || obs.Network {
		t.Fatal("unconfirmed delivery left the NIC enabled", err)
	}
	if _, err = service.Dataplane.AdmitData(ctx, principal, pending.Result.SandboxID); err == nil {
		t.Fatal("unconfirmed delivery admitted data")
	}
	faults.Set(nil)
	done, err := service.CommandAdmission.Execute(ctx, principal, "claim", command)
	if err != nil || done.ID != pending.ID || done.Status != "succeeded" {
		t.Fatalf("retried claim returned status %q, err %v", done.Status, err)
	}
	ready, err := service.Dataplane.AdmitData(ctx, principal, done.Result.SandboxID)
	if err != nil || ready.Instance != step.State.Witness || ready.VMID != step.Candidate {
		t.Fatal("retried direct claim did not deliver its original instance", err)
	}
}

func TestHavenDirectActivationAndExactRetirement(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, manager := directFixture(t)
	principal := auth.Principal{
		TenantID: "tenant",
	}
	direct := types.Policy{
		Mode: "direct",
		AllowedCIDRs: []string{
			"8.8.8.8/32",
		},
	}
	claim := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "claim", nil, direct)
	testutil.WaitFixtureWorker(t, service, claim.ID)
	runtime.PolicyMu.Lock()
	events := append([]string(nil), runtime.Events...)
	runtime.PolicyMu.Unlock()
	indexes := map[string]int{}
	for index, event := range events {
		if _, found := indexes[event]; !found {
			indexes[event] = index
		}
	}
	offIdx, hasOff := indexes["off"]
	policyIdx, hasPolicy := indexes["policy"]
	adminIdx, hasAdmin := indexes["admin"]
	onIdx, hasOn := indexes["on"]
	if !hasOff || !hasPolicy || !hasAdmin || !hasOn || offIdx >= policyIdx || policyIdx >= adminIdx || adminIdx >= onIdx {
		t.Fatal("direct activation order changed or missing events", events)
	}
	manager.CleanupMu.Lock()
	oldCleanup := manager.Cleanups[claim.Result.SandboxID]
	manager.CleanupMu.Unlock()
	if oldCleanup == nil {
		t.Fatal("direct binding lacks frozen cleanup")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := service.CommandAdmission.Execute(ctx, principal, "none", workflow.Intent{
		Action:    "configure",
		SandboxID: claim.Result.SandboxID,
		Policy: types.Policy{
			Mode: "none",
		},
	}); err != nil {
		t.Fatal(err)
	}
	old, err := machine.LoadDirectRetirement(ctx, service.State.Database(), claim.ID)
	if err != nil || old.Status != "succeeded" {
		t.Fatal(old, err)
	}
	if _, err = service.CommandAdmission.Execute(ctx, principal, "direct", workflow.Intent{
		Action:    "configure",
		SandboxID: claim.Result.SandboxID,
		Policy:    direct,
	}); err != nil {
		t.Fatal(err)
	}
	runtime.PolicyMu.Lock()
	before := len(runtime.Events)
	runtime.PolicyMu.Unlock()
	if err = oldCleanup(); err != nil {
		t.Fatal(err)
	}
	runtime.PolicyMu.Lock()
	after := len(runtime.Events)
	runtime.PolicyMu.Unlock()
	if before != after {
		t.Fatal("old binding cleanup mutated successor policy", before, after)
	}
	sandbox, err := service.Dataplane.AdmitData(ctx, principal, claim.Result.SandboxID)
	if err != nil {
		t.Fatal(err)
	}
	source, err := service.Catalog.ReadyInstanceForData(ctx, sandbox)
	if err != nil {
		t.Fatal(err)
	}
	actual, err := runtime.Inspect(ctx, source.Input.Resource)
	if err != nil || !actual.Network {
		t.Fatal("old cleanup disabled successor", actual, err)
	}
}

func TestHavenDirectRetirementUnknownRetainsFence(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, _ := directFixture(t)
	principal := auth.Principal{
		TenantID: "tenant",
	}
	claim := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "claim", nil, types.Policy{
		Mode: "direct",
		AllowedCIDRs: []string{
			"8.8.8.8/32",
		},
	})
	testutil.WaitFixtureWorker(t, service, claim.ID)
	runtime.PolicyMu.Lock()
	runtime.RejectClear = true
	runtime.PolicyMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	failed, err := service.CommandAdmission.Execute(ctx, principal, "none", workflow.Intent{
		Action:    "configure",
		SandboxID: claim.Result.SandboxID,
		Policy: types.Policy{
			Mode: "none",
		},
	})
	if err == nil || failed.Status != "failed" {
		t.Fatal(failed, err)
	}
	retirement, err := machine.LoadDirectRetirement(ctx, service.State.Database(), claim.ID)
	if err != nil || retirement.State.Phase != "pending" || retirement.Status != "running" {
		t.Fatal(retirement, err)
	}
	if _, err = service.VMReclamation.AdmitRelease(ctx, machine.ReleaseRequest{
		TenantID:  "tenant",
		Key:       "bypass",
		SandboxID: claim.Result.SandboxID,
	}); err == nil {
		t.Fatal("resource admission passed unresolved direct retirement")
	}
	runtime.PolicyMu.Lock()
	runtime.RejectClear = false
	runtime.PolicyMu.Unlock()
	if err = service.Reconcile.ResumePending(); err != nil {
		t.Fatal(err)
	}
	testutil.WaitFixtureWorker(t, service, claim.ID)
	retirement, err = machine.LoadDirectRetirement(ctx, service.State.Database(), claim.ID)
	if err != nil || retirement.Status != "succeeded" {
		t.Fatal("direct retirement did not resume", retirement, err)
	}
	if _, err = service.Dataplane.AdmitData(ctx, principal, claim.Result.SandboxID); err == nil {
		t.Fatal("retirement removed failed configuration fence")
	}
	if _, err = service.CommandAdmission.Execute(ctx, principal, "repair", workflow.Intent{
		Action:    "configure",
		SandboxID: claim.Result.SandboxID,
		Policy: types.Policy{
			Mode: "none",
		},
	}); err != nil {
		t.Fatal(err)
	}
	original, err := service.OperationMonitor.GetForTenant(ctx, "tenant", claim.ID)
	if err != nil || !reflect.DeepEqual(original, claim) {
		t.Fatal("independent retirement changed claim result", original, claim, err)
	}
}

func TestHavenDirectDataAdmissionRevalidatesSavedPolicy(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, _ := directFixture(t)
	principal := auth.Principal{
		TenantID: "tenant",
	}
	policy := types.Policy{
		Mode: "direct",
		AllowedCIDRs: []string{
			"8.8.8.8/32",
		},
	}
	claim := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "claim", nil, policy)
	testutil.WaitFixtureWorker(t, service, claim.ID)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	before, err := service.Catalog.Get(ctx, principal, claim.Result.SandboxID)
	if err != nil {
		t.Fatal(err)
	}
	runtime.PolicyMu.Lock()
	runtime.Policy[before.VMID] = nil
	runtime.PolicyMu.Unlock()
	if _, err = service.Dataplane.AdmitData(ctx, principal, before.ID); err == nil {
		t.Fatal("data admission accepted missing host policy")
	}
	key := "network-revalidate:" + service.Epoch + ":" + before.ID + ":" + claim.ID
	var acceptedRecord string
	if err = service.State.Database().QueryRow("SELECT id FROM operations WHERE scope_kind='tenant' AND scope_id='tenant' AND idem_key=?", key).Scan(&acceptedRecord); err != nil {
		t.Fatal("network rejection lacks durable revalidation", err)
	}
	if _, err = service.OperationMonitor.Wait(ctx, principal, acceptedRecord); err != nil {
		t.Fatal(err)
	}
	after, err := service.Dataplane.AdmitData(ctx, principal, before.ID)
	if err != nil || after.Instance != before.Instance || !after.Deadline.Equal(before.Deadline) {
		t.Fatal("saved policy repair changed identity or lease", before, after, err)
	}
	settings, err := sandbox.LoadSettings(ctx, service.State.Database(), before.ID)
	if err != nil {
		t.Fatal(err)
	}
	newerPolicy := types.Policy{
		Mode: "direct",
		AllowedCIDRs: []string{
			"8.8.4.4/32",
		},
	}
	if _, err = service.CommandAdmission.Execute(ctx, principal, "newer", workflow.Intent{
		Action:    "configure",
		SandboxID: before.ID,
		Policy:    newerPolicy,
	}); err != nil {
		t.Fatal(err)
	}
	runtime.PolicyMu.Lock()
	count := len(runtime.Events)
	runtime.PolicyMu.Unlock()
	if _, err = service.Sandboxes.AdmitConfigure(ctx, principal, "stale-observer", workflow.Intent{
		Action:             "configure",
		SandboxID:          before.ID,
		ObservedGeneration: settings.Generation,
		Policy:             policy,
	}); err == nil {
		t.Fatal("stale observer superseded current policy")
	}
	runtime.PolicyMu.Lock()
	current := len(runtime.Events)
	runtime.PolicyMu.Unlock()
	if current != count {
		t.Fatal("stale observer changed host networking")
	}
	final, err := service.Dataplane.AdmitData(ctx, principal, before.ID)
	if err != nil || !reflect.DeepEqual(final.Policy, newerPolicy) {
		t.Fatal(final, err)
	}
}

func TestHavenDirectRetirementReopensOriginalIntent(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, manager := directFixtureWithFault(t, func(point string) error {
		if point == "direct_retirement_effect" {
			return errs.ErrInterrupted
		}
		return nil
	})
	principal := auth.Principal{
		TenantID: "tenant",
	}
	claim := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "claim", nil, types.Policy{
		Mode: "direct",
		AllowedCIDRs: []string{
			"8.8.8.8/32",
		},
	})
	testutil.WaitFixtureWorker(t, service, claim.ID)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := service.CommandAdmission.Execute(ctx, principal, "none", workflow.Intent{
		Action:    "configure",
		SandboxID: claim.Result.SandboxID,
		Policy: types.Policy{
			Mode: "none",
		},
	}); err == nil {
		t.Fatal("interrupted policy retirement became success")
	}
	before, err := machine.LoadDirectRetirement(ctx, service.State.Database(), claim.ID)
	if err != nil || before.State.Phase != "pending" {
		t.Fatal(before, err)
	}
	// A process restart loses proxy callbacks; the durable retirement owns recovery.
	manager.CleanupMu.Lock()
	manager.Cleanups = map[string]func() error{}
	manager.CleanupMu.Unlock()
	service = testapp.ReopenCloneService(t, service, runtime)
	manager.Service = service
	testutil.WaitFixtureWorker(t, service, claim.ID)
	step, err := machine.LoadDirectRetirement(ctx, service.State.Database(), claim.ID)
	if err != nil || step.Status != "succeeded" {
		t.Fatal("original policy retirement did not recover", step, err)
	}
	if step.Hash != before.Hash || !reflect.DeepEqual(step.Input, before.Input) {
		t.Fatal("recovery replaced original policy authority")
	}
	if _, err = service.CommandAdmission.Execute(ctx, principal, "repair", workflow.Intent{
		Action:    "configure",
		SandboxID: claim.Result.SandboxID,
		Policy: types.Policy{
			Mode: "none",
		},
	}); err != nil {
		t.Fatal(err)
	}
	original, err := service.OperationMonitor.GetForTenant(ctx, "tenant", claim.ID)
	if err != nil || !reflect.DeepEqual(original, claim) {
		t.Fatal("policy cleanup changed original claim", original, claim, err)
	}
}

func TestHavenDirectAdmissionRejectsHostnameAndHostCredentials(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, kind := range []string{
		"hostname",
		"host_credential",
	} {
		t.Run(kind, func(t *testing.T) {
			service, runtime, _ := directFixture(t)
			policy := types.Policy{
				Mode: "direct",
				AllowedCIDRs: []string{
					"8.8.8.8/32",
				},
			}
			var version string
			if kind == "hostname" {
				policy.AllowedHosts = []string{
					"unused.invalid",
				}
			} else {
				var err error
				version, err = service.State.Credentials().WriteSecretVersion("tenant", map[string]store.SecretEntry{
					"PRIVATE": {
						Value: "unused-fixture-value",
						Hosts: []string{
							"unused.invalid",
						},
						Header:      "Authorization",
						Placeholder: "unused-placeholder",
					},
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			if _, err := service.Sandboxes.AdmitClaim(context.Background(), auth.Principal{
				TenantID: "tenant",
			}, "claim", workflow.Intent{
				Action:             "claim",
				Image:              testfixture.ColdImage,
				Shape:              testfixture.ColdShape,
				CredentialsVersion: version,
				Policy:             policy,
			}); !errors.Is(err, errs.ErrInvalid) {
				t.Fatalf("unsafe direct input returned %v, want ErrInvalid", err)
			}
			var ops int
			if err := service.State.Database().QueryRow("SELECT COUNT(*) FROM operations WHERE idem_key='claim'").Scan(&ops); err != nil || ops != 0 {
				t.Fatal("rejected direct input retained operation", ops, err)
			}
			if runtime.Count("launch") != 0 {
				t.Fatal("rejected direct input launched resource")
			}
		})
	}
}

func TestHavenDirectOldBindingCannotRevokeResumedInstance(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, runtime, manager := directFixture(t)
	principal := auth.Principal{
		TenantID: "tenant",
	}
	claim := (testfixture.SandboxClaims{
		App: service,
	}).Claim(t, "claim", nil, types.Policy{
		Mode: "direct",
		AllowedCIDRs: []string{
			"8.8.8.8/32",
		},
	})
	testutil.WaitFixtureWorker(t, service, claim.ID)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	before, err := service.Catalog.Get(ctx, principal, claim.Result.SandboxID)
	if err != nil {
		t.Fatal(err)
	}
	manager.CleanupMu.Lock()
	oldCleanup := manager.Cleanups[before.ID]
	manager.CleanupMu.Unlock()
	if _, err = service.CommandAdmission.Execute(ctx, principal, "pause", workflow.Intent{
		Action:    "pause",
		SandboxID: before.ID,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err = service.CommandAdmission.Execute(ctx, principal, "resume", workflow.Intent{
		Action:    "resume",
		SandboxID: before.ID,
	}); err != nil {
		t.Fatal(err)
	}
	after, err := service.Dataplane.AdmitData(ctx, principal, before.ID)
	if err != nil || after.Instance == before.Instance || after.VMID == before.VMID {
		t.Fatal(before, after, err)
	}
	runtime.PolicyMu.Lock()
	count := len(runtime.Events)
	runtime.PolicyMu.Unlock()
	if err = oldCleanup(); err != nil {
		t.Fatal(err)
	}
	runtime.PolicyMu.Lock()
	current := len(runtime.Events)
	runtime.PolicyMu.Unlock()
	if current != count {
		t.Fatal("old binding changed resumed instance networking")
	}
	if _, err = service.Dataplane.AdmitData(ctx, principal, before.ID); err != nil {
		t.Fatal("old binding revoked resumed direct access", err)
	}
}

func TestHavenDirectRetirementCompletionAtomicity(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, rejection := range []string{
		"ABORT,'private direct failure'",
		"IGNORE",
	} {
		t.Run(rejection, func(t *testing.T) {
			service, runtime, _ := directFixture(t)
			principal := auth.Principal{
				TenantID: "tenant",
			}
			claim := (testfixture.SandboxClaims{
				App: service,
			}).Claim(t, "claim", nil, types.Policy{
				Mode: "direct",
				AllowedCIDRs: []string{
					"8.8.8.8/32",
				},
			})
			testutil.WaitFixtureWorker(t, service, claim.ID)
			if _, err := service.State.Database().Exec("CREATE TRIGGER deny_direct_completion BEFORE UPDATE ON operation_steps WHEN OLD.step_key='direct_retirement' AND NEW.status='succeeded' BEGIN SELECT RAISE(" + rejection + "); END"); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			if _, err := service.CommandAdmission.Execute(ctx, principal, "none", workflow.Intent{
				Action:    "configure",
				SandboxID: claim.Result.SandboxID,
				Policy: types.Policy{
					Mode: "none",
				},
			}); err == nil {
				t.Fatal("rejected direct completion published success")
			}
			retirement, err := machine.LoadDirectRetirement(ctx, service.State.Database(), claim.ID)
			if err != nil || retirement.Status != "running" || retirement.State.Phase != "pending" {
				t.Fatal("completion lost durable retirement intent", retirement, err)
			}
			source := retirement.Input.Source
			policy, err := machine.LoadPolicyWitness(ctx, service.State.Database(), source.Candidate)
			if err != nil || policy.OperationID != claim.ID || policy.Instance != source.State.Witness || policy.PolicyHash != machine.InstalledPolicyHash(retirement.Input.Policy) {
				t.Fatal("failed completion partially removed policy ownership", policy, err)
			}
			var cleanup string
			if err = service.State.Database().QueryRow("SELECT cleanup_status FROM operation_steps WHERE cleanup_id=?", "direct_policy:"+claim.ID).Scan(&cleanup); err != nil || cleanup != "pending" {
				t.Fatal("failed completion partially retired cleanup", cleanup, err)
			}
			if err = runtime.VerifyNetworkPolicy(ctx, source.Input.Resource, nil); err != nil {
				t.Fatal("fixture did not cross policy removal boundary", err)
			}
			if _, err = service.Dataplane.AdmitData(ctx, principal, claim.Result.SandboxID); err == nil {
				t.Fatal("uncommitted retirement authorized data delivery")
			}
			if _, err = service.State.Database().Exec("DROP TRIGGER deny_direct_completion"); err != nil {
				t.Fatal(err)
			}
			if err = service.Reconcile.ResumePending(); err != nil {
				t.Fatal(err)
			}
			testutil.WaitFixtureWorker(t, service, claim.ID)
			done, err := machine.LoadDirectRetirement(ctx, service.State.Database(), claim.ID)
			if err != nil || done.Status != "succeeded" || done.Hash != retirement.Hash || !reflect.DeepEqual(done.Input, retirement.Input) {
				t.Fatal("retirement recovery changed original proof", done, err)
			}
			if _, err = service.CommandAdmission.Execute(ctx, principal, "repair", workflow.Intent{
				Action:    "configure",
				SandboxID: claim.Result.SandboxID,
				Policy: types.Policy{
					Mode: "none",
				},
			}); err != nil {
				t.Fatal(err)
			}
			original, err := service.OperationMonitor.GetForTenant(ctx, "tenant", claim.ID)
			if err != nil || !reflect.DeepEqual(original, claim) {
				t.Fatal("retirement altered original claim result", original, claim, err)
			}
		})
	}
}

type directRuntime struct {
	*testfixture.RestorableRuntime

	PolicyMu    sync.Mutex
	Policy      map[string]*loomtypes.NetworkPolicy
	Events      []string
	RejectClear bool
}

func (runtime *directRuntime) record(event string) {
	runtime.PolicyMu.Lock()
	runtime.Events = append(runtime.Events, event)
	runtime.PolicyMu.Unlock()
}

func (runtime *directRuntime) SetNetworkEnabled(ctx context.Context, resource loomtypes.Resource, enabled bool) error {
	event := "off"
	if enabled {
		event = "on"
	}
	runtime.record(event)
	return runtime.ColdRuntime.SetNetworkEnabled(ctx, resource, enabled)
}

func (runtime *directRuntime) InstallNetworkPolicy(_ context.Context, resource loomtypes.Resource, policy *loomtypes.NetworkPolicy) error {
	runtime.PolicyMu.Lock()
	defer runtime.PolicyMu.Unlock()
	if policy == nil && runtime.RejectClear {
		return fmt.Errorf("private policy clear failure")
	}
	runtime.Events = append(runtime.Events, "policy")
	var copy *loomtypes.NetworkPolicy
	if policy != nil {
		value := *policy
		value.AllowedCIDRs = append([]string(nil), policy.AllowedCIDRs...)
		copy = &value
	}
	runtime.Policy[resource.VMID] = copy
	return nil
}

func (runtime *directRuntime) VerifyNetworkPolicy(_ context.Context, resource loomtypes.Resource, expected *loomtypes.NetworkPolicy) error {
	runtime.PolicyMu.Lock()
	defer runtime.PolicyMu.Unlock()
	if !reflect.DeepEqual(runtime.Policy[resource.VMID], expected) {
		return fmt.Errorf("private policy verification mismatch")
	}
	return nil
}

type directEgress struct {
	*testfixture.EgressFixture

	Service   *application.App
	CleanupMu sync.Mutex
	Cleanups  map[string]func() error
}

func (manager *directEgress) Bind(ctx context.Context, target egress.BindingTarget, policy types.Policy, secrets map[string]egress.Secret) error {
	id, tenant, path := target.SandboxID, target.TenantID, target.VSockPath
	if policy.Mode == "direct" {
		cleanup, err := manager.Service.DirectBindings.BindVerifiedDirect(ctx, egress.Binding{
			SandboxID: id,
			TenantID:  tenant,
			VSockPath: path,
			Mode:      "direct",
		}, policy)
		if err != nil {
			return err
		}
		manager.CleanupMu.Lock()
		manager.Cleanups[id] = cleanup
		manager.CleanupMu.Unlock()
	}
	return manager.EgressFixture.Bind(ctx, target, policy, secrets)
}

func (manager *directEgress) Revoke(id string) error {
	err := manager.EgressFixture.Revoke(id)
	manager.CleanupMu.Lock()
	defer manager.CleanupMu.Unlock()
	if cleanup := manager.Cleanups[id]; cleanup != nil {
		if failure := cleanup(); failure != nil {
			return errors.Join(err, failure)
		}
		delete(manager.Cleanups, id)
	}
	return err
}

func (manager *directEgress) Close() error {
	manager.CleanupMu.Lock()
	ids := make([]string, 0, len(manager.Cleanups))
	for id := range manager.Cleanups {
		ids = append(ids, id)
	}
	manager.CleanupMu.Unlock()
	var result error
	for _, id := range ids {
		result = errors.Join(result, manager.Revoke(id))
	}
	return errors.Join(result, manager.EgressFixture.Close())
}

func directFixture(t *testing.T) (*application.App, *directRuntime, *directEgress) {
	t.Helper()
	return directFixtureWithFault(t, nil)
}

func directFixtureWithFault(t *testing.T, fault func(string) error) (*application.App, *directRuntime, *directEgress) {
	t.Helper()
	guest := &testfixture.WorkloadFixture{}
	manager := &directEgress{
		EgressFixture: &testfixture.EgressFixture{
			Binds: map[string]map[string]egress.Secret{},
		},
		Cleanups: map[string]func() error{},
	}
	service, _ := testapp.ColdServiceWithOptions(t, application.Options{
		Fault:      fault,
		Guest:      guest,
		Egress:     manager,
		AdminToken: "fixture-root-token",
	}, func(backend *testfixture.ColdRuntime) loomtypes.Backend {
		return &directRuntime{
			RestorableRuntime: &testfixture.RestorableRuntime{
				ColdRuntime: backend,
			},
			Policy: map[string]*loomtypes.NetworkPolicy{},
		}
	})
	runtime := service.Options.Backend.(*directRuntime)
	manager.Service = service
	t.Cleanup(guest.Close)
	guest.Before = func(name string, _ loomtypes.Resource) error {
		if name == "activate" {
			runtime.record("admin")
		}
		return nil
	}
	return service, runtime, manager
}
