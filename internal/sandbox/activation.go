package sandbox

import (
	"context"
	"log/slog"
	"net/netip"
	"time"

	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host"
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
	backend  host.Backend
	resource host.Resource
	policy   *host.NetworkPolicy
}

func (d directPolicyHandle) Verify(ctx context.Context) error {
	netBackend, ok := d.backend.(host.NetworkPolicyBackend)
	if !ok {
		return errs.Fail(ErrIncompatible, "sandbox.direct.backend_unavailable")
	}
	return netBackend.VerifyNetworkPolicy(ctx, d.resource, d.policy)
}

func (d directPolicyHandle) Teardown() error {
	netBackend, ok := d.backend.(host.NetworkPolicyBackend)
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
	ExpectFrozen   bool
	ExpectUnfrozen bool
	SyncClock      bool
}

type preparedActivation struct {
	DirectPolicy *host.NetworkPolicy
	Freeze       host.GuestFreeze
	Params       activationParams
}

// prepareActivation executes Phase 1 of activation while keeping workload
// execution gated: NIC off -> Direct policy -> optional SyncClock ->
// guest.Activate(keep_frozen=true) -> host egress bind -> Direct NIC on.
func (s *Service) prepareActivation(ctx context.Context, params activationParams) (preparedActivation, error) {
	if s.guest == nil {
		return preparedActivation{}, errs.Fail(ErrIncompatible, "sandbox.activate.guest_unavailable")
	}
	resource := params.VM.Resource(s.dataDir)
	policy := params.Settings.Policy

	// Step 1: always keep NIC down before changing network policy or identity.
	if err := s.backend.SetNetworkEnabled(ctx, resource, false); err != nil {
		return preparedActivation{}, err
	}

	// Step 2: install or revoke direct kernel network policy while links are down.
	directPolicy, err := s.configureVMNetworkPolicy(ctx, resource, params.VM.NetworkMode, policy)
	if err != nil {
		return preparedActivation{}, err
	}

	// Step 3: refresh warm VM wall clock and activate guest identity/env/network without unfreezing.
	if params.SyncClock {
		if err := s.guest.SyncClock(ctx, resource); err != nil {
			return preparedActivation{}, err
		}
	}
	freeze, err := s.activateGuestPrepared(ctx, resource, params)
	if err != nil {
		return preparedActivation{}, err
	}

	// Step 4: bind or revoke host egress portal while workload stays gated.
	if err := s.bindVMEgress(ctx, resource, params, directPolicy); err != nil {
		return preparedActivation{}, err
	}

	// Step 5: enable direct NIC only after policy verification, guest activation, and egress bind succeed.
	if policy.Mode == types.PolicyModeDirect {
		if err := s.backend.SetNetworkEnabled(ctx, resource, true); err != nil {
			_ = s.revokeEgress(params.SandboxID)
			return preparedActivation{}, err
		}
	}

	return preparedActivation{
		DirectPolicy: directPolicy,
		Freeze:       freeze,
		Params:       params,
	}, nil
}

// releaseWorkload executes Phase 2 of activation: releasing the workload freeze
// (or opening manual_quiesced on cold/running paths) and confirming readiness via Info.
func (s *Service) releaseWorkload(ctx context.Context, prepared preparedActivation) error {
	if s.guest == nil {
		return errs.Fail(ErrIncompatible, "sandbox.release_workload.guest_unavailable")
	}
	resource := prepared.Params.VM.Resource(s.dataDir)
	if prepared.Freeze.NeedsReclaim() {
		thawed, err := s.guest.Thaw(ctx, resource, host.GuestThawRequest{
			Mode:      host.GuestThawReclaim,
			FreezeGen: prepared.Freeze.FreezeGen,
		})
		if err != nil {
			return err
		}
		if thawed.NeedsReclaim() {
			return errs.NewUncertain("sandbox.release_workload.still_frozen", slog.String("vm", prepared.Params.VM.ID))
		}
	} else {
		after, err := s.guest.Activate(ctx, resource, s.guestActivationPayload(prepared.Params, false, false))
		if err != nil {
			return err
		}
		if after.NeedsReclaim() {
			return errs.NewUncertain("sandbox.release_workload.unexpected_frozen", slog.String("vm", prepared.Params.VM.ID))
		}
	}
	return s.guest.Info(ctx, resource)
}

func (s *Service) activateVM(ctx context.Context, params activationParams) (*host.NetworkPolicy, error) {
	prepared, err := s.prepareActivation(ctx, params)
	if err != nil {
		return nil, err
	}
	if err := s.releaseWorkload(ctx, prepared); err != nil {
		return nil, err
	}
	return prepared.DirectPolicy, nil
}

func (s *Service) configureVMNetworkPolicy(
	ctx context.Context,
	resource host.Resource,
	prevMode string,
	policy types.Policy,
) (*host.NetworkPolicy, error) {
	if policy.Mode == types.PolicyModeDirect {
		directPolicy, err := DirectNetworkPolicy(policy)
		if err != nil {
			return nil, err
		}
		netBackend, ok := s.backend.(host.NetworkPolicyBackend)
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
		if netBackend, ok := s.backend.(host.NetworkPolicyBackend); ok {
			if err := netBackend.InstallNetworkPolicy(ctx, resource, nil); err != nil {
				return nil, err
			}
		}
	}
	return nil, nil
}

func (s *Service) guestActivationPayload(params activationParams, resetIdentity, keepFrozen bool) host.GuestActivation {
	policy := params.Settings.Policy
	caPEM := ""
	if policy.Mode == types.PolicyModeProxy {
		caPEM = s.caPEM
	}
	return host.GuestActivation{
		SandboxID:     params.SandboxID,
		Hostname:      params.SandboxID,
		ResetIdentity: resetIdentity,
		KeepFrozen:    keepFrozen,
		Env:           params.Settings.GuestEnv(),
		Network:       policy.Mode,
		CAPEM:         caPEM,
	}
}

func (s *Service) activateGuestPrepared(ctx context.Context, resource host.Resource, params activationParams) (host.GuestFreeze, error) {
	freeze, err := s.guest.Activate(ctx, resource, s.guestActivationPayload(params, params.ResetIdentity, true))
	if err != nil {
		return host.GuestFreeze{}, err
	}
	if params.ExpectFrozen && (!freeze.Frozen || freeze.FreezeGen == 0) {
		return host.GuestFreeze{}, errs.Fail(ErrIncompatible, "sandbox.activate.expected_frozen",
			slog.String("vm", params.VM.ID),
		)
	}
	if params.ExpectUnfrozen && freeze.NeedsReclaim() {
		return host.GuestFreeze{}, errs.Fail(ErrConflict, "sandbox.activate.unexpected_frozen",
			slog.String("vm", params.VM.ID),
		)
	}
	if freeze.NeedsReclaim() && freeze.FreezeGen == 0 {
		return host.GuestFreeze{}, errs.Fail(ErrIncompatible, "sandbox.activate.missing_freeze_gen",
			slog.String("vm", params.VM.ID),
		)
	}
	return freeze, nil
}

func (s *Service) bindVMEgress(
	ctx context.Context,
	resource host.Resource,
	params activationParams,
	directPolicy *host.NetworkPolicy,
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
		VSockPath: host.GuestSocket(resource),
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

// DirectNetworkPolicy validates and converts a public direct Policy into the
// host canonical IPv4 network policy.
func DirectNetworkPolicy(policy types.Policy) (*host.NetworkPolicy, error) {
	if policy.Mode != types.PolicyModeDirect || len(policy.AllowedHosts) != 0 {
		return nil, errs.InvalidInput("sandbox.direct_policy", "direct mode requires IPv4 CIDRs without hostname rules")
	}
	limit := policy.MaxConnections
	if limit == 0 {
		limit = 256
	}
	if limit < 1 || limit > 65535 || len(policy.AllowedCIDRs) > 256 {
		return nil, errs.InvalidInput("sandbox.direct_policy", "invalid direct connection budget")
	}
	seen := map[netip.Prefix]bool{}
	for _, raw := range policy.AllowedCIDRs {
		prefix, err := netip.ParsePrefix(raw)
		if err != nil || !prefix.Addr().Is4() || prefix != prefix.Masked() || prefix.String() != raw || seen[prefix] {
			return nil, errs.InvalidInput("sandbox.direct_policy", "direct mode requires unique canonical IPv4 CIDRs")
		}
		seen[prefix] = true
	}
	result := &host.NetworkPolicy{
		Version:        1,
		AllowedCIDRs:   append([]string(nil), policy.AllowedCIDRs...),
		MaxConnections: limit,
	}
	return result, host.ValidateNetworkPolicy(result)
}
