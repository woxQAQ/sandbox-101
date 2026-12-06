package sandbox_test

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/internal/workflow"
)

func TestHavenStopRequiresOriginalDiskFunding(t *testing.T) {
	testutil.ParallelLifecycle(t)
	for _, damage := range []string{
		"source",
		"amount",
		"holder",
	} {
		t.Run(damage, func(t *testing.T) {
			service, backend := testapp.ColdService(t, nil)
			claim := testfixture.ColdClaim(t, service, "source")
			history := testutil.AwaitColdWorker(t, service, claim.ID)
			other := testfixture.ColdClaim(t, service, "other")
			if history.Status != "succeeded" || testutil.AwaitColdWorker(t, service, other.ID).Status != "succeeded" {
				t.Fatal("fixture resources did not complete")
			}
			const readCurrent = "SELECT json_array(state,slot,directory,current_instance,generation_operation_id,resource_hash,verified,agent_ready,deleting,observation_hash) FROM vms WHERE id=? AND operation_id IS NULL"
			var before []byte
			if err := service.State.Database().QueryRow(readCurrent, claim.Result.VMID).Scan(&before); err != nil {
				t.Fatal(err)
			}
			var query string
			var changed, original, key any
			switch damage {
			case "source":
				query = "UPDATE quota_resources SET source_operation_id=? WHERE tenant_id='tenant' AND kind='vm_disk' AND resource_key=?"
				changed, original, key = other.ID, claim.ID, history.Input.DiskKey
			case "amount":
				query = "UPDATE quota_resources SET storage_mib=? WHERE tenant_id='tenant' AND kind='vm_disk' AND resource_key=?"
				changed, original, key = history.Input.Resource.Config.Shape.DiskMiB+1, history.Input.Resource.Config.Shape.DiskMiB, history.Input.DiskKey
			case "holder":
				// Keep the sandbox provisioning and on the expected instance so
				// admission reaches VerifyGeneration -> CountCostHolder, where
				// breaking the sandbox->VM ownership link invalidates the
				// derived disk holder.
				query = "UPDATE sandboxes SET vm_id=? WHERE id=?"
				changed, original, key = other.Result.VMID, claim.Result.VMID, claim.Result.SandboxID
			}
			if err := testutil.RequireWrite(service.State.Database().Exec(query, changed, key)); err != nil {
				t.Fatal(err)
			}
			var charged int64
			if err := service.State.Database().QueryRow("SELECT SUM(storage_mib) FROM quota_resources").Scan(&charged); err != nil {
				t.Fatal(err)
			}
			request := sandbox.StopRequest{
				TenantID:         "tenant",
				Key:              "stop",
				SandboxID:        claim.Result.SandboxID,
				ExpectedInstance: history.State.Witness,
			}
			accepted, err := service.Stops.AdmitStop(context.Background(), request)
			if err == nil || accepted.ID != "" || backend.Count("stop") != 0 {
				t.Fatal("unproved disk funding authorized stop", accepted, err)
			}
			if damage == "holder" && !strings.Contains(err.Error(), "disk custody") {
				t.Fatalf("holder damage rejected before disk custody check: %v", err)
			}
			var after []byte
			if err = service.State.Database().QueryRow(readCurrent, claim.Result.VMID).Scan(&after); err != nil || !bytes.Equal(before, after) {
				t.Fatal("rejected stop changed current custody", err)
			}
			var retained int64
			if err = service.State.Database().QueryRow("SELECT SUM(storage_mib) FROM quota_resources").Scan(&retained); err != nil || retained != charged {
				t.Fatal("rejected stop retired responsibility", retained, charged, err)
			}
			frozen, err := machine.LoadResourceStep(context.Background(), service.State.Database(), claim.ID)
			if err != nil || !bytes.Equal(workflow.Encode(frozen), workflow.Encode(history)) {
				t.Fatal("rejected stop rewrote original witness", err)
			}
			if err = testutil.RequireWrite(service.State.Database().Exec(query, original, key)); err != nil {
				t.Fatal(err)
			}
			accepted, err = service.Stops.AdmitStop(context.Background(), request)
			if err != nil {
				t.Fatal(err)
			}
			if stopped := testutil.AwaitStop(t, service, accepted.ID); stopped.Status != "succeeded" || backend.Count("stop") != 1 {
				t.Fatal("restored original proof did not permit exactly one stop", stopped)
			}
		})
	}
}
