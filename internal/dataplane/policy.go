package dataplane

import (
	"context"
	"log/slog"
	"reflect"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/types"
)

func (p *Plane) verifyDirectNetwork(ctx context.Context, vm sandbox.VMRecord, resource hosttypes.Resource, settings sandbox.Settings) error {
	expected, err := sandbox.DirectNetworkPolicy(settings.Policy)
	if err != nil {
		return err
	}
	if vm.NetworkMode != types.PolicyModeDirect || !reflect.DeepEqual(vm.NetworkPolicy, expected) {
		return errs.Fail(ErrConflict, "dataplane.verify_direct.policy_mismatch", slog.String("vm", vm.ID))
	}
	backend, ok := p.backend.(hosttypes.NetworkPolicyBackend)
	if !ok {
		return errs.Fail(ErrIncompatible, "dataplane.verify_direct.backend_unavailable")
	}
	return backend.VerifyNetworkPolicy(ctx, resource, expected)
}

func (p *Plane) rejectNetwork(view types.Sandbox, configRev int64, cause error) error {
	// Schedule background rebind without holding the caller's lifecycle lock.
	if !p.lifetime.Begin() {
		return cause
	}
	go func() {
		defer p.lifetime.End()
		ctx, cancel := context.WithTimeout(p.ctx, 10*time.Second)
		defer cancel()
		if _, err := p.sandbox.Rebind(ctx, auth.Principal{
			TenantID: view.TenantID,
		}, view.ID, configRev); err != nil {
			joined := errs.Join("dataplane.reject_network.rebind", []error{cause, err}, slog.String("sandbox", view.ID))
			slog.Warn("silo background direct-network rebind failed", "sandbox", view.ID, errs.LogAttr(joined))
			p.recordBindingError(view.ID, joined)
		}
	}()
	return cause
}
