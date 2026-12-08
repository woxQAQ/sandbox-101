package sandbox

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"sync"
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

type pendingDirectTarget struct {
	resource hosttypes.Resource
	policy   *hosttypes.NetworkPolicy
}

// Activations coordinates in-process egress bindings and direct-mode host
// verification/teardown callbacks for active sandboxes.
type Activations struct {
	mu            sync.Mutex
	backend       hosttypes.Backend
	egress        Egress
	bindings      map[string]string
	pendingDirect map[string]pendingDirectTarget
}

func NewActivations(backend hosttypes.Backend, egressManager Egress) *Activations {
	return &Activations{
		backend:       backend,
		egress:        egressManager,
		bindings:      make(map[string]string),
		pendingDirect: make(map[string]pendingDirectTarget),
	}
}

// AttachEgress wires the egress manager after EgressFactory finishes creating it.
func (a *Activations) AttachEgress(egressManager Egress) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.egress = egressManager
}

// BindingFingerprint identifies one activation revision bound to one guest vsock endpoint.
func BindingFingerprint(activeRevision int64, vsockPath string) string {
	return fmt.Sprintf("%d:%s", activeRevision, vsockPath)
}

// Binding returns the last committed binding fingerprint for sandboxID.
func (a *Activations) Binding(sandboxID string) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.bindings[sandboxID]
}

func (a *Activations) setBinding(sandboxID, fingerprint string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.bindings[sandboxID] = fingerprint
}

func (a *Activations) clearBinding(sandboxID string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.bindings, sandboxID)
}

// RevokeEgressBinding tears down any active host egress binding for sandboxID
// and clears its in-process fingerprint once teardown succeeds.
func (a *Activations) RevokeEgressBinding(sandboxID string) error {
	a.mu.Lock()
	eg := a.egress
	a.mu.Unlock()
	if eg != nil {
		if err := eg.Revoke(sandboxID); err != nil {
			return err
		}
	}
	a.clearBinding(sandboxID)
	return nil
}

func (a *Activations) setPendingDirect(sandboxID string, target pendingDirectTarget) func() {
	a.mu.Lock()
	a.pendingDirect[sandboxID] = target
	a.mu.Unlock()
	return func() {
		a.mu.Lock()
		delete(a.pendingDirect, sandboxID)
		a.mu.Unlock()
	}
}

// BindVerifiedDirect implements egress.Options.BindVerifiedDirect. It verifies
// that the direct nftables policy was installed on the exact candidate VM and
// returns a teardown callback that brings the NIC down and revokes direct rules.
func (a *Activations) BindVerifiedDirect(ctx context.Context, binding egress.Binding, policy types.Policy) (func() error, error) {
	expected, err := DirectNetworkPolicy(policy)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	target, ok := a.pendingDirect[binding.SandboxID]
	a.mu.Unlock()
	if !ok {
		return nil, errs.Fail(ErrConflict, "sandbox.direct.no_pending_activation", slog.String("sandbox", binding.SandboxID))
	}
	if guest.Socket(target.resource) != binding.VSockPath || !reflect.DeepEqual(target.policy, expected) {
		return nil, errs.Fail(ErrConflict, "sandbox.direct.target_mismatch", slog.String("sandbox", binding.SandboxID))
	}
	netBackend, ok := a.backend.(hosttypes.NetworkPolicyBackend)
	if !ok {
		return nil, errs.Fail(ErrIncompatible, "sandbox.direct.backend_unavailable")
	}
	if err := netBackend.VerifyNetworkPolicy(ctx, target.resource, expected); err != nil {
		return nil, err
	}
	resource := target.resource
	backend := a.backend
	return func() error {
		teardownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		obs, inspectErr := backend.Inspect(teardownCtx, resource)
		if inspectErr != nil {
			return inspectErr
		}
		if !obs.Alive {
			return nil
		}
		if err := backend.SetNetworkEnabled(teardownCtx, resource, false); err != nil {
			return err
		}
		return netBackend.InstallNetworkPolicy(teardownCtx, resource, nil)
	}, nil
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

	// Step 4: bind or revoke host egress portal and record binding fingerprint.
	if err := s.bindVMEgress(ctx, resource, params, directPolicy); err != nil {
		return nil, err
	}

	// Step 5: enable direct NIC only after policy verification, guest activation, and egress bind succeed.
	if policy.Mode == types.PolicyModeDirect {
		if err := s.backend.SetNetworkEnabled(ctx, resource, true); err != nil {
			_ = s.activations.RevokeEgressBinding(params.SandboxID)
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
	if err := s.activations.RevokeEgressBinding(params.SandboxID); err != nil {
		return err
	}
	policy := params.Settings.Policy
	if policy.Mode != types.PolicyModeProxy && policy.Mode != types.PolicyModeDirect {
		return nil
	}
	vsockPath := guest.Socket(resource)
	if s.egress != nil {
		var secrets map[string]egress.Secret
		if policy.Mode == types.PolicyModeProxy {
			var err error
			secrets, err = resolveCredentialsVersion(s.credentials, params.Settings.CredentialsVersion, params.TenantID, params.Settings.Secrets)
			if err != nil {
				return err
			}
		}
		var clearPending func()
		if policy.Mode == types.PolicyModeDirect {
			clearPending = s.activations.setPendingDirect(params.SandboxID, pendingDirectTarget{
				resource: resource,
				policy:   directPolicy,
			})
		}
		err := s.egress.Bind(ctx, egress.BindingTarget{
			SandboxID: params.SandboxID,
			TenantID:  params.TenantID,
			VSockPath: vsockPath,
		}, policy, secrets)
		if clearPending != nil {
			clearPending()
		}
		if err != nil {
			return err
		}
	}
	s.activations.setBinding(params.SandboxID, BindingFingerprint(params.ActiveRevision, vsockPath))
	return nil
}
