package dataplane

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/types"
)

func (p *Plane) verifyDirectNetwork(ctx context.Context, vm sandbox.VMRecord, resource loomtypes.Resource, settings sandbox.Settings) error {
	expected, err := sandbox.DirectNetworkPolicy(settings.Policy)
	if err != nil {
		return err
	}
	if vm.NetworkMode != types.PolicyModeDirect || !reflect.DeepEqual(vm.NetworkPolicy, expected) {
		return fmt.Errorf("%w: direct admission lacks matching installed policy record", errs.ErrConflict)
	}
	backend, ok := p.backend.(loomtypes.NetworkPolicyBackend)
	if !ok {
		return fmt.Errorf("%w: direct policy effects unavailable", errs.ErrIncompatible)
	}
	return backend.VerifyNetworkPolicy(ctx, resource, expected)
}

func (p *Plane) rejectNetwork(view types.Sandbox, configRev int64, cause error) error {
	// Schedule background rebind without holding the caller's lifecycle lock.
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := p.sandbox.Rebind(ctx, auth.Principal{
			TenantID: view.TenantID,
		}, view.ID, configRev); err != nil {
			p.recordBindingError(view.ID, errors.Join(cause, err))
		}
	}()
	return cause
}
