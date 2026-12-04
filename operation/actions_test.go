package operation_test

import (
	"errors"
	"testing"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/types"
)

// admissionFor builds a tenant admission around the request under test.
func admissionFor(id string, request operation.Request) operation.Admission {
	return operation.Admission{
		ID:         id,
		Key:        id,
		ScopeKind:  operation.ScopeTenant,
		ScopeID:    "tenant",
		CallerRole: "tenant",
		Request:    request,
	}
}

func tenantResource(id string) *operation.ResourceRequest {
	return &operation.ResourceRequest{
		TenantID: "tenant",
		Key:      id,
	}
}

func TestRecordAdmissionRejectsUndeclaredRequests(t *testing.T) {
	db := testfixture.OpenState(t).Database()
	repository := operation.New(db)
	claim := operation.Intent{
		Action:     "claim",
		Image:      "sha256:1",
		SnapshotID: "snap-1",
	}
	for _, tc := range []struct {
		name    string
		request operation.Request
	}{
		{"undeclared_resource_action", operation.Request{
			Action:   "provision",
			Resource: tenantResource("undeclared_resource_action"),
		}},
		{"resource_carries_foreign_parameter", operation.Request{
			Action: "clone",
			Resource: &operation.ResourceRequest{
				TenantID:   "tenant",
				Key:        "resource_carries_foreign_parameter",
				SnapshotID: "snap-1",
				Image:      "sha256:1",
			},
		}},
		{"undeclared_public_action", operation.Request{
			Action: "suspend",
			Command: &operation.Intent{
				Action:    "suspend",
				SandboxID: "sbx-1",
			},
		}},
		{"undeclared_resource_command_pair", operation.Request{
			Action: "restore",
			Resource: &operation.ResourceRequest{
				TenantID:         "tenant",
				Key:              "undeclared_resource_command_pair",
				SandboxID:        "sbx-1",
				SnapshotID:       "snap-1",
				ExpectedInstance: "run-1",
				StopOperationID:  "op-1",
			},
			Command: &claim,
		}},
		{"claim_differs_from_command", operation.Request{
			Action: "claim",
			Resource: &operation.ResourceRequest{
				TenantID: "tenant",
				Key:      "claim_differs_from_command",
				Image:    "sha256:2",
				Shape: types.Shape{
					VCPUs: 2,
				},
			},
			Command: &claim,
		}},
		{"clone_differs_from_claim", operation.Request{
			Action: "clone",
			Resource: &operation.ResourceRequest{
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
	repository := operation.New(db)
	request := operation.Request{
		Action: "clone",
		Resource: &operation.ResourceRequest{
			TenantID:   "tenant",
			Key:        "branch",
			SnapshotID: "snap-branch",
		},
		Command: &operation.Intent{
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
	repository := operation.New(db)
	request := operation.Request{
		Action: "clone",
		Resource: &operation.ResourceRequest{
			TenantID:   "tenant",
			Key:        "damaged",
			SnapshotID: "snap-1",
		},
	}
	if err := repository.RecordAdmission(t.Context(), admissionFor("damaged", request)); err != nil {
		t.Fatal(err)
	}
	damaged := request
	damaged.Resource = &operation.ResourceRequest{
		TenantID:   "tenant",
		Key:        "damaged",
		SnapshotID: "snap-1",
		Image:      "sha256:1",
	}
	if _, err := db.ExecContext(t.Context(), "UPDATE operations SET request=? WHERE id=?", operation.Encode(damaged), "damaged"); err != nil {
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
	repository := operation.New(db)
	request := operation.CommandRequest(operation.Intent{
		Action:       "checkpoint_delete",
		CheckpointID: "ckpt-1",
	})
	if err := repository.RecordAdmission(t.Context(), admissionFor("deleted", request)); err != nil {
		t.Fatal(err)
	}
	if err := repository.MarkSucceededWithResult(t.Context(), "deleted", operation.Result{}); err != nil {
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
			doc := operation.Publication{
				ResponseHash: operation.Digest(operation.Encode(view)),
				View:         view,
			}
			if _, err := db.ExecContext(t.Context(), "UPDATE operations SET publication=? WHERE id=?", operation.Encode(doc), "deleted"); err != nil {
				t.Fatal(err)
			}
			if _, err := operation.LoadTerminalView(t.Context(), db, "deleted"); !errors.Is(err, errs.ErrManualRecovery) {
				t.Fatalf("delivery with %s read back as %v, want manual recovery", tc.name, err)
			}
		})
	}
}
