package operation_test

import (
	"errors"
	"testing"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/operation"
)

func TestSubmittedActionAdmissionAndProjection(t *testing.T) {
	db := testfixture.OpenState(t).Database()
	repo := operation.New(db)
	ctx := t.Context()
	claim := &operation.Intent{
		Action:     "claim",
		SnapshotID: "snapshot",
	}
	clone := &operation.Intent{
		Action: "clone",
	}
	for _, tc := range []struct {
		name      string
		command   *operation.Intent
		submitted *operation.Intent
	}{
		{"physical_action_submitted", claim, clone},
		{"empty_submitted_action", claim, &operation.Intent{}},
		{"missing_admitted_command", nil, claim},
	} {
		t.Run(tc.name, func(t *testing.T) {
			admission := operation.Admission{
				ID:         tc.name,
				Key:        tc.name,
				ScopeKind:  operation.ScopeTenant,
				ScopeID:    "tenant",
				CallerRole: "tenant",
				Request: operation.Request{
					Action: "clone",
					Resource: &operation.ResourceRequest{
						TenantID:   "tenant",
						Key:        tc.name,
						SnapshotID: "snapshot",
					},
					Command:   tc.command,
					Submitted: tc.submitted,
				},
			}
			damaged := operation.Encode(admission.Request)
			if err := repo.RecordAdmission(ctx, admission); !errors.Is(err, errs.ErrInvalid) {
				t.Fatalf("admission returned %v, want invalid", err)
			}

			// Seed a valid row of the same request kind, then change only its submitted command.
			admission.Request.Submitted = admission.Request.Command
			if err := repo.RecordAdmission(ctx, admission); err != nil {
				t.Fatal(err)
			}
			source, err := repo.LoadProjectionSource(ctx, admission.ID)
			if err != nil || !source.Request.Equal(admission.Request) {
				t.Fatalf("valid clone request did not round-trip: %v", err)
			}
			if _, err := db.ExecContext(ctx, "UPDATE operations SET request=? WHERE id=?", damaged, admission.ID); err != nil {
				t.Fatal(err)
			}
			if _, err := repo.LoadProjectionSource(ctx, admission.ID); !errors.Is(err, errs.ErrManualRecovery) {
				t.Fatalf("damaged request projection returned %v, want manual recovery", err)
			}
		})
	}
}
