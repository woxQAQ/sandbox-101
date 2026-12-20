package core

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

type policyFault struct {
	EgressClient

	calls   int
	failure error
}

func (p *policyFault) UpdateEgress(context.Context, protocol.UpdateEgressRequest) (protocol.UpdateEgressResponse, error) {
	p.calls++
	return protocol.UpdateEgressResponse{}, p.failure
}

func TestPolicyRejectionAndUnconfirmedSwap(t *testing.T) {
	s, vm, _ := captureFixture(t)
	ctx := t.Context()
	host := &policyFault{
		EgressClient: vm,
		failure:      types.NewError(types.ErrCodeInvalidInput, "update", "", nil),
	}
	s.cfg.Egress = host
	s.cfg.Runtime = &releaseRuntime{
		Manager: vm,
	}
	ticket, err := s.AcquireWorkloadTicket(ctx, WorkloadAccessRequest{
		Namespace: "a",
		SandboxID: "parent",
		Action:    types.ActionSessionOpen,
	})
	sourceOK(t, err)
	defer ticket.Release()
	before, err := s.sandboxRecord(ctx, "a", "parent")
	sourceOK(t, err)
	req := types.SetEgressRequest{
		SandboxID:        "parent",
		ExpectedRevision: 1,
		Egress: types.EgressSpec{
			AllowedHosts: []string{"example.org"},
		},
	}
	_, err = s.SetEgress(ctx, "a", "reject", req)
	sourceCode(t, err, types.ErrCodeInvalidInput)
	after, err := s.sandboxRecord(ctx, "a", "parent")
	sourceOK(t, err)
	if !reflect.DeepEqual(before, after) || ticket.Context.Err() != nil || vm.revoked {
		t.Fatal("rejected policy disturbed existing sandbox")
	}
	host.failure = errors.New("lost response")
	for range 2 {
		_, err = s.SetEgress(ctx, "a", "lost", req)
		sourceCode(t, err, types.ErrCodeOutcomeUnknown)
		if types.ToAPIError(err, "").TargetID != "parent" {
			t.Fatal("lost policy target")
		}
	}
	if host.calls != 2 || !vm.revoked || ticket.Context.Err() == nil {
		t.Fatal("unverified policy remained live or was replayed")
	}
	final, err := s.sandboxRecord(ctx, "a", "parent")
	sourceOK(t, err)
	if final.Sandbox.State != types.SandboxStateFailed || final.Sandbox.Revision != 2 || final.PendingOp != store.PendingOpNone {
		t.Fatal("uncertain policy did not converge to failed")
	}
}

func TestExplicitRenewRequiresTTLAndCannotReviveExpiredSandbox(t *testing.T) {
	s, _, parent := captureFixture(t)
	ctx := t.Context()
	now := parent.Sandbox.CreatedAt.Add(time.Minute)
	s.cfg.Clock = func() time.Time {
		return now
	}
	req := types.RenewSandboxRequest{
		SandboxID:        "parent",
		ExpectedRevision: 1,
	}
	_, err := s.RenewSandbox(ctx, "a", "extend", req)
	sourceCode(t, err, types.ErrCodeInvalidInput)
	req.TTLSeconds = parent.TTLSeconds
	box, err := s.RenewSandbox(ctx, "a", "extend", req)
	sourceOK(t, err)
	if box.Revision != 2 || !box.ExpiresAt.Equal(now.Add(time.Hour)) {
		t.Fatal("invalid renewal consumed the revision or idempotency key")
	}
	now = box.ExpiresAt
	req.ExpectedRevision = 2
	req.TTLSeconds = 120
	_, err = s.RenewSandbox(ctx, "a", "expired", req)
	sourceCode(t, err, types.ErrCodeConflict)
	rec, err := s.sandboxRecord(ctx, "a", box.ID)
	sourceOK(t, err)
	if rec.Sandbox.Revision != box.Revision || rec.TTLSeconds != parent.TTLSeconds {
		t.Fatal("renew revived expired sandbox")
	}
}
