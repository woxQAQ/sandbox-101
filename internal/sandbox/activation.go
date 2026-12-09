package sandbox

import (
	"context"
	"time"

	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host/guest"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/types"
)

// Egress is the host-side egress portal manager consumed by sandbox activation.
type Egress interface {
	// Bind activates the egress policy and in-memory secrets for target.
	Bind(ctx context.Context, target egress.BindingTarget, policy types.Policy, secrets map[string]egress.Secret) error
	// Revoke tears down any active egress binding for sandboxID.
	Revoke(sandboxID string) error
}

// ConnectionCloser revokes active data-plane sockets for one sandbox.
type ConnectionCloser interface {
	// CloseSandboxConnections closes every tracked data-plane stream owned by sandboxID.
	CloseSandboxConnections(sandboxID string)
}

func (s *Service) revokeEgress(sandboxID string) error {
	if s.egress == nil {
		return nil
	}
	return s.egress.Revoke(sandboxID)
}

type directPolicyHandle struct {
	backend  hosttypes.Backend
	resource hosttypes.Resource
	policy   *hosttypes.NetworkPolicy
}

func (d directPolicyHandle) Verify(ctx context.Context) error {
	netBackend, ok := d.backend.(hosttypes.NetworkPolicyBackend)
	if !ok {
		return errs.Fail(ErrIncompatible, "sandbox.direct.backend_unavailable")
	}
	return netBackend.VerifyNetworkPolicy(ctx, d.resource, d.policy)
}

func (d directPolicyHandle) Teardown() error {
	netBackend, ok := d.backend.(hosttypes.NetworkPolicyBackend)
	if !ok {
		return errs.Fail(ErrIncompatible, "sandbox.direct.backend_unavailable")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	obs, err := d.backend.Inspect(ctx, d.resource)
	if err != nil || !obs.Alive {
		return err
	}
	if err := d.backend.SetNetworkEnabled(ctx, d.resource, false); err != nil {
		return err
	}
	return netBackend.InstallNetworkPolicy(ctx, d.resource, nil)
}

type activationParams struct {
	VM             VMRecord
	SandboxID      string
	TenantID       string
	Settings       Settings
	ActiveRevision int64
	ResetIdentity  bool
}

// activateVM enforces strict network-off -> policy -> guest -> egress -> network-on
// ordering before returning the installed direct policy (nil outside direct mode).
func (s *Service) activateVM(ctx context.Context, params activationParams) (*hosttypes.NetworkPolicy, error) {
	if s.guest == nil {
		return nil, errs.Fail(ErrIncompatible, "sandbox.activate.guest_unavailable")
	}
	resource := params.VM.Resource(s.stateDir)
	policy := params.Settings.Policy

	// Step 1: always keep NIC down before changing network policy or identity.
	if err := s.backend.SetNetworkEnabled(ctx, resource, false); err != nil {
		return nil, err
	}

	// Step 2: install or revoke direct kernel network policy while links are down.
	directPolicy, err := s.configureVMNetworkPolicy(ctx, resource, params.VM.NetworkMode, policy)
	if err != nil {
		return nil, err
	}

	// Step 3: activate guest identity, env (placeholders only), and network mode.
	if err := s.activateGuest(ctx, resource, params); err != nil {
		return nil, err
	}

	// Step 4: bind or revoke host egress portal.
	if err := s.bindVMEgress(ctx, resource, params, directPolicy); err != nil {
		return nil, err
	}

	// Step 5: enable direct NIC only after policy verification, guest activation, and egress bind succeed.
	if policy.Mode == types.PolicyModeDirect {
		if err := s.backend.SetNetworkEnabled(ctx, resource, true); err != nil {
			_ = s.revokeEgress(params.SandboxID)
			return nil, err
		}
	}

	return directPolicy, nil
}

func (s *Service) configureVMNetworkPolicy(
	ctx context.Context,
	resource hosttypes.Resource,
	prevMode string,
	policy types.Policy,
) (*hosttypes.NetworkPolicy, error) {
	if policy.Mode == types.PolicyModeDirect {
		directPolicy, err := DirectNetworkPolicy(policy)
		if err != nil {
			return nil, err
		}
		netBackend, ok := s.backend.(hosttypes.NetworkPolicyBackend)
		if !ok {
			return nil, errs.Fail(ErrIncompatible, "sandbox.activate.direct_backend_unavailable")
		}
		if err := netBackend.InstallNetworkPolicy(ctx, resource, directPolicy); err != nil {
			return nil, err
		}
		if err := netBackend.VerifyNetworkPolicy(ctx, resource, directPolicy); err != nil {
			return nil, err
		}
		return directPolicy, nil
	}
	if prevMode == types.PolicyModeDirect {
		if netBackend, ok := s.backend.(hosttypes.NetworkPolicyBackend); ok {
			if err := netBackend.InstallNetworkPolicy(ctx, resource, nil); err != nil {
				return nil, err
			}
		}
	}
	return nil, nil
}

func (s *Service) activateGuest(ctx context.Context, resource hosttypes.Resource, params activationParams) error {
	policy := params.Settings.Policy
	caPEM := ""
	if policy.Mode == types.PolicyModeProxy {
		caPEM = s.caPEM
	}
	if err := s.guest.Activate(ctx, resource, guest.Activation{
		SandboxID:     params.SandboxID,
		Hostname:      params.SandboxID,
		ResetIdentity: params.ResetIdentity,
		Env:           params.Settings.GuestEnv(),
		Network:       policy.Mode,
		CAPEM:         caPEM,
	}); err != nil {
		return err
	}
	return s.guest.Info(ctx, resource)
}

func (s *Service) bindVMEgress(
	ctx context.Context,
	resource hosttypes.Resource,
	params activationParams,
	directPolicy *hosttypes.NetworkPolicy,
) error {
	if err := s.revokeEgress(params.SandboxID); err != nil {
		return err
	}
	policy := params.Settings.Policy
	if policy.Mode != types.PolicyModeProxy && policy.Mode != types.PolicyModeDirect {
		return nil
	}
	if s.egress == nil {
		return errs.Fail(ErrIncompatible, "sandbox.activate.egress_unavailable")
	}
	var secrets map[string]egress.Secret
	if policy.Mode == types.PolicyModeProxy {
		var err error
		secrets, err = resolveCredentialsVersion(s.credentials, params.Settings.CredentialsVersion, params.TenantID, params.Settings.Secrets)
		if err != nil {
			return err
		}
	}
	target := egress.BindingTarget{
		SandboxID: params.SandboxID,
		TenantID:  params.TenantID,
		VSockPath: guest.Socket(resource),
		Revision:  params.ActiveRevision,
	}
	if policy.Mode == types.PolicyModeDirect {
		target.Direct = directPolicyHandle{
			backend:  s.backend,
			resource: resource,
			policy:   directPolicy,
		}
	}
	return s.egress.Bind(ctx, target, policy, secrets)
}
