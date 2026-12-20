package core

import (
	"context"
	"encoding/pem"
	"reflect"
	"testing"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

type staleLaunchRuntime struct {
	runtime.Manager
}

func (v staleLaunchRuntime) StartInstance(ctx context.Context, req runtime.StartRequest) (*runtime.InstanceReceipt, error) {
	r, err := v.Manager.StartInstance(ctx, req)
	if err == nil {
		r.BootID = "previous-boot"
	}
	return r, err
}

func TestLaunchRejectsUntrustedBindingInputs(t *testing.T) {
	for _, fault := range []string{"stale receipt", "unhealthy audit", "invalid key", "invalid CA"} {
		t.Run(fault, func(t *testing.T) {
			s, h, req := newLifecycle(t)
			switch fault {
			case "stale receipt":
				s.cfg.Runtime = staleLaunchRuntime{h}
			case "unhealthy audit":
				h.ping.AuditHealthy = false
			case "invalid key":
				h.ping.PublicKey.Key = nil
			case "invalid CA":
				h.ping.CAPEM = string(pem.EncodeToMemory(&pem.Block{
					Type:  "CERTIFICATE",
					Bytes: []byte("invalid DER"),
				}))
			}
			if _, err := s.CreateSandbox(t.Context(), "a", "create", req); err == nil {
				t.Fatal("published sandbox with untrusted binding inputs")
			}
			h.expect(t, "prepare", "start", "revoke", "destroy", "remove-volume")
		})
	}
}

type unconfirmedLaunchBinding struct {
	EgressClient
}

func (e unconfirmedLaunchBinding) BindEgress(ctx context.Context, req protocol.BindEgressRequest) (protocol.BindEgressResponse, error) {
	_, err := e.EgressClient.BindEgress(ctx, req)
	return protocol.BindEgressResponse{}, err
}

func TestColdActivationLossSealsTarget(t *testing.T) {
	s, h, req := newLifecycle(t)
	before := s.ledger.Snapshot()
	h.activateErr = context.DeadlineExceeded
	_, err := s.CreateSandbox(t.Context(), "a", "create", req)
	sourceCode(t, err, types.ErrCodeOutcomeUnknown)
	id := types.ToAPIError(err, "").TargetID
	if id == "" || id != h.binding.SandboxID || persistedBox(t, s, id).Sandbox.State != types.SandboxStateDestroyed {
		t.Fatal("interrupted activation lost its target")
	}
	h.expect(t, "prepare", "start", "bind", "clock", "reseed", "activate", "revoke", "destroy", "remove-volume")
	if before != s.ledger.Snapshot() {
		t.Fatal("failed activation leaked capacity")
	}
	h.activateErr = nil
	_, err = s.CreateSandbox(t.Context(), "a", "create", req)
	sourceCode(t, err, types.ErrCodeOutcomeUnknown)
	if types.ToAPIError(err, "").TargetID != id {
		t.Fatal("replay allocated a new target")
	}
	h.expect(t)
}

func TestDrainingBlocksNewCarriersButAllowsDestruction(t *testing.T) {
	s, h, req := newLifecycle(t)
	ctx := t.Context()
	before := s.ledger.Snapshot()
	box := coldSandbox(t, s, h, req)
	paused := pauseBox(t, s, h, box)
	_, err := s.SetDraining(ctx, types.SetDrainingRequest{
		Draining: true,
	})
	sourceOK(t, err)
	_, err = s.CreateSandbox(ctx, "a", "another", req)
	sourceCode(t, err, types.ErrCodeUnavailable)
	_, err = s.ResumeSandbox(ctx, "a", "resume", types.ResumeSandboxRequest{
		SandboxID: box.ID,
	})
	sourceCode(t, err, types.ErrCodeUnavailable)
	if !reflect.DeepEqual(persistedBox(t, s, box.ID), paused) {
		t.Fatal("draining changed paused sandbox")
	}
	h.expect(t)
	sourceOK(t, s.DestroySandbox(ctx, "a", "destroy", types.DestroySandboxRequest{
		SandboxID: box.ID,
	}))
	if s.ledger.Snapshot() != before {
		t.Fatal("removed sleep snapshot remains charged")
	}
}

func TestLaunchKeepsRestorePausedUntilBindingConfirmed(t *testing.T) {
	s, h, req := newLifecycle(t)
	paused := pauseBox(t, s, h, coldSandbox(t, s, h, req))
	s.cfg.Egress = unconfirmedLaunchBinding{h}
	_, err := s.ResumeSandbox(t.Context(), "a", "resume", types.ResumeSandboxRequest{
		SandboxID: paused.Sandbox.ID,
	})
	if err == nil {
		t.Fatal("resumed without an acknowledged binding")
	}
	h.expect(t, "clone", "restore", "bind", "revoke", "destroy", "remove-volume")
}
