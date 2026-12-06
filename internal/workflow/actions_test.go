package workflow_test

import (
	"errors"
	"testing"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestRecordAdmissionRejectsUndeclaredRequests(t *testing.T) {
	db := testfixture.OpenState(t).Database()
	repository := workflow.NewRepository(db)
	claim := workflow.Intent{
		Action:     "claim",
		Image:      "sha256:1",
		SnapshotID: "snap-1",
	}
	for _, tc := range []struct {
		name    string
		request workflow.Request
	}{
		{"undeclared_resource_action", workflow.Request{
			Action:   "provision",
			Resource: tenantResource("undeclared_resource_action"),
		}},
		{"resource_carries_foreign_parameter", workflow.Request{
			Action: "clone",
			Resource: &workflow.ResourceRequest{
				TenantID:   "tenant",
				Key:        "resource_carries_foreign_parameter",
				SnapshotID: "snap-1",
				Image:      "sha256:1",
			},
		}},
		{"undeclared_public_action", workflow.Request{
			Action: "suspend",
			Command: &workflow.Intent{
				Action:    "suspend",
				SandboxID: "sbx-1",
			},
		}},
		{"undeclared_resource_command_pair", workflow.Request{
			Action: "restore",
			Resource: &workflow.ResourceRequest{
				TenantID:         "tenant",
				Key:              "undeclared_resource_command_pair",
				SandboxID:        "sbx-1",
				SnapshotID:       "snap-1",
				ExpectedInstance: "run-1",
				StopOperationID:  "op-1",
			},
			Command: &claim,
		}},
		{"claim_differs_from_command", workflow.Request{
			Action: "claim",
			Resource: &workflow.ResourceRequest{
				TenantID: "tenant",
				Key:      "claim_differs_from_command",
				Image:    "sha256:2",
				Shape: types.Shape{
					VCPUs: 2,
				},
			},
			Command: &claim,
		}},
		{"clone_differs_from_claim", workflow.Request{
			Action: "clone",
			Resource: &workflow.ResourceRequest{
				TenantID:   "tenant",
				Key:        "clone_differs_from_claim",
				SnapshotID: "snap-2",
			},
			Command: &claim,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := repository.RecordAdmission(t.Context(), admissionFor(tc.name, tc.request))
			if !errors.Is(err, errs.ErrInvalid) {
				t.Fatalf("admission returned %v, want invalid", err)
			}
		})
	}
}

func TestRecordAdmissionKeepsForkBranchSnapshotsApart(t *testing.T) {
	// A fork branch clones the capture it made while its frozen command keeps
	// the fork request, so the two snapshot identities deliberately differ.
	db := testfixture.OpenState(t).Database()
	repository := workflow.NewRepository(db)
	request := workflow.Request{
		Action: "clone",
		Resource: &workflow.ResourceRequest{
			TenantID:   "tenant",
			Key:        "branch",
			SnapshotID: "snap-branch",
		},
		Command: &workflow.Intent{
			Action:    "fork_branch",
			SandboxID: "sbx-1",
		},
	}
	if err := repository.RecordAdmission(t.Context(), admissionFor("branch", request)); err != nil {
		t.Fatal(err)
	}
	source, err := repository.LoadProjectionSource(t.Context(), "branch")
	if err != nil {
		t.Fatal(err)
	}
	if !source.Request.Equal(request) {
		t.Fatalf("fork branch request round-tripped as %+v, want %+v", source.Request, request)
	}
}

func TestLoadProjectionRejectsDamagedResourceParameters(t *testing.T) {
	// The admitted row stays valid; only the frozen document gains a parameter
	// the clone action does not own, which is corrupt durable state.
	db := testfixture.OpenState(t).Database()
	repository := workflow.NewRepository(db)
	request := workflow.Request{
		Action: "clone",
		Resource: &workflow.ResourceRequest{
			TenantID:   "tenant",
			Key:        "damaged",
			SnapshotID: "snap-1",
		},
	}
	if err := repository.RecordAdmission(t.Context(), admissionFor("damaged", request)); err != nil {
		t.Fatal(err)
	}
	damaged := request
	damaged.Resource = &workflow.ResourceRequest{
		TenantID:   "tenant",
		Key:        "damaged",
		SnapshotID: "snap-1",
		Image:      "sha256:1",
	}
	if _, err := db.ExecContext(t.Context(), "UPDATE operations SET request=? WHERE id=?", workflow.Encode(damaged), "damaged"); err != nil {
		t.Fatal(err)
	}
	if _, err := repository.LoadProjectionSource(t.Context(), "damaged"); !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatalf("damaged resource parameter read back as %v, want manual recovery", err)
	}
}

func TestLoadTerminalViewChecksTheDeliveredAction(t *testing.T) {
	// The publication document is the only source of a terminal view, so an
	// action outside the declared vocabulary must be refused on read instead of
	// passing as a delivery without obligations.
	db := testfixture.OpenState(t).Database()
	repository := workflow.NewRepository(db)
	request := workflow.CommandRequest(workflow.Intent{
		Action:       "checkpoint_delete",
		CheckpointID: "ckpt-1",
	})
	if err := repository.RecordAdmission(t.Context(), admissionFor("deleted", request)); err != nil {
		t.Fatal(err)
	}
	if err := repository.MarkSucceededWithResult(t.Context(), "deleted", workflow.Result{}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		command types.Command
		ids     []string
	}{
		{"undeclared_delivered_action", types.Command{
			Action: "suspend",
		}, nil},
		{"missing_delivered_object", types.Command{
			Action: "claim",
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			view := types.Operation{
				ID:       "deleted",
				Key:      "deleted",
				TenantID: "tenant",
				Command:  tc.command,
				IDs:      tc.ids,
				Status:   "succeeded",
			}
			doc := workflow.Publication{
				ResponseHash: workflow.Digest(workflow.Encode(view)),
				View:         view,
			}
			if _, err := db.ExecContext(t.Context(), "UPDATE operations SET publication=? WHERE id=?", workflow.Encode(doc), "deleted"); err != nil {
				t.Fatal(err)
			}
			if _, err := workflow.LoadTerminalView(t.Context(), db, "deleted"); !errors.Is(err, errs.ErrManualRecovery) {
				t.Fatalf("delivery with %s read back as %v, want manual recovery", tc.name, err)
			}
		})
	}
}

// admissionFor builds a tenant admission around the request under test.
func admissionFor(id string, request workflow.Request) workflow.Admission {
	return workflow.Admission{
		ID:         id,
		Key:        id,
		ScopeKind:  workflow.ScopeTenant,
		ScopeID:    "tenant",
		CallerRole: "tenant",
		Request:    request,
	}
}

func tenantResource(id string) *workflow.ResourceRequest {
	return &workflow.ResourceRequest{
		TenantID: "tenant",
		Key:      id,
	}
}
