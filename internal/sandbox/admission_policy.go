package sandbox

import (
	"fmt"
	"strings"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/credentials"
	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/ephemeral"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// AdmissionPolicy validates lease, network and environment settings and
// resolves host-only credentials from the node-private credential source.
type AdmissionPolicy struct {
	registry    *ephemeral.Registry
	credentials *credentials.Store
	maxTTL      time.Duration
}

// PreparedCommand holds the sanitized command, validated settings and the
// resolved host-only secret values. Only Command and Settings may be persisted;
// secret values live in the credential store and the process registry.
type PreparedCommand struct {
	Command  workflow.Intent
	Settings Settings
	Secrets  map[string]egress.Secret
}

func NewAdmissionPolicy(maxTTL time.Duration, registry *ephemeral.Registry, credentialStore *credentials.Store) *AdmissionPolicy {
	return &AdmissionPolicy{
		registry:    registry,
		credentials: credentialStore,
		maxTTL:      maxTTL,
	}
}

// PrepareCommand validates the command's settings, applies defaults and
// resolves host secret values from the frozen credential version. Requests
// never carry credential truth: a secret entry with a value is rejected.
func (sc *AdmissionPolicy) PrepareCommand(principal auth.Principal, command workflow.Intent) (*PreparedCommand, error) {
	env, descriptors, err := splitEnv(command.Env)
	if err != nil {
		return nil, err
	}
	secrets, err := sc.ResolveSecrets(principal, command)
	if err != nil {
		return nil, err
	}
	policy := command.Policy
	if policy.Mode == "" {
		policy.Mode = "proxy"
	}
	if policy.Mode != "none" && policy.Mode != "proxy" && policy.Mode != "direct" {
		return nil, errs.InvalidInput("invalid network mode")
	}
	if len(secrets) > 0 && policy.Mode != "proxy" {
		return nil, errs.InvalidInput("host credentials require proxy mode")
	}
	if policy.Mode == "direct" {
		if _, err = machine.DirectNetworkPolicy(policy); err != nil {
			return nil, err
		}
	}
	ttl := command.TTLSeconds
	if ttl == 0 {
		ttl = 300
	}
	if ttl < 1 || ttl > int64(sc.maxTTL.Seconds()) {
		return nil, errs.InvalidInput("lease duration exceeds host bound")
	}
	onExpire := command.OnExpire
	if onExpire == "" {
		onExpire = "kill"
	}
	if onExpire != "kill" && onExpire != "pause" {
		return nil, errs.InvalidInput("on_expire must be kill or pause")
	}
	return &PreparedCommand{
		Command: workflow.SanitizedCommand(command),
		Settings: Settings{
			Env:                env,
			Policy:             policy,
			Secrets:            descriptors,
			CredentialsVersion: command.CredentialsVersion,
			TTLSeconds:         ttl,
			OnExpire:           onExpire,
			AutoRenew:          command.AutoRenew,
		},
		Secrets: secrets,
	}, nil
}

// ResolveSecrets builds the host-only secret values for one command by reading
// its referenced credential version. A version owned by another tenant, an
// unreadable version or a name without a matching env descriptor is rejected;
// callers keep their responsibility and retry.
func (sc *AdmissionPolicy) ResolveSecrets(principal auth.Principal, command workflow.Intent) (map[string]egress.Secret, error) {
	secrets := map[string]egress.Secret{}
	var descriptorsPresent bool
	for _, value := range command.Env {
		if value.IsSecret() {
			descriptorsPresent = true
		}
	}
	if !descriptorsPresent {
		if command.CredentialsVersion != "" {
			return nil, errs.InvalidInput("credential version requires secret descriptors")
		}
		return secrets, nil
	}
	if command.CredentialsVersion == "" {
		return nil, errs.InvalidInput("host credentials require a credential version reference")
	}
	if sc.credentials == nil {
		return nil, fmt.Errorf("%w: credential source unavailable", errs.ErrIncompatible)
	}
	version, err := sc.credentials.ReadSecretVersion(command.CredentialsVersion)
	if err != nil {
		return nil, err
	}
	if version.Tenant != principal.TenantID {
		return nil, fmt.Errorf("%w: credential version belongs to another tenant", errs.ErrNotFound)
	}
	descriptors := map[string]egress.Injection{}
	for name, value := range command.Env {
		if value.IsSecret() {
			descriptors[name] = *value.Inject
		}
	}
	return buildSecrets(version, descriptors)
}

// resolveCredentialsVersion reads one frozen credential version for its owning
// tenant and pairs the values with the configuration's descriptors. A missing
// version keeps the caller's responsibility; it retries later.
func resolveCredentialsVersion(credentialStore *credentials.Store, version, tenantID string, descriptors map[string]egress.Injection) (map[string]egress.Secret, error) {
	if credentialStore == nil {
		return nil, fmt.Errorf("%w: credential source unavailable", errs.ErrIncompatible)
	}
	frozen, err := credentialStore.ReadSecretVersion(version)
	if err != nil {
		return nil, err
	}
	if frozen.Tenant != tenantID {
		return nil, fmt.Errorf("%w: credential version belongs to another tenant", errs.ErrNotFound)
	}
	return buildSecrets(frozen, descriptors)
}

// buildSecrets pairs one credential version's truth values with the frozen
// injection descriptors of an active configuration.
func buildSecrets(version credentials.SecretVersion, descriptors map[string]egress.Injection) (map[string]egress.Secret, error) {
	out := map[string]egress.Secret{}
	for name, descriptor := range descriptors {
		truth, ok := version.Values[name]
		if !ok || truth == "" {
			return nil, fmt.Errorf("%w: credential version lacks %s", errs.ErrNotFound, name)
		}
		out[name] = egress.Secret{
			Value:       truth,
			Hosts:       append([]string(nil), descriptor.Hosts...),
			Header:      descriptor.Header,
			Placeholder: descriptor.Placeholder,
		}
	}
	return out, nil
}

// CredentialsMissing reports whether an active configuration's secret values
// are neither resident in the process registry nor resolvable from a frozen
// credential version.
func (sc *AdmissionPolicy) CredentialsMissing(id string, settings Settings) bool {
	if len(settings.Secrets) == 0 {
		return false
	}
	if settings.hasCredentials(sc.registry.SandboxSecrets(id)) {
		return false
	}
	return settings.CredentialsVersion == ""
}

// splitEnv separates guest-visible environment values from host-only
// credential descriptors. Secret values are never accepted inline; callers
// resolve them from the credential version.
func splitEnv(env map[string]types.EnvVar) (map[string]string, map[string]egress.Injection, error) {
	visible := map[string]string{}
	descriptors := map[string]egress.Injection{}
	for key, value := range env {
		if key == "" || len(key) > 256 || strings.ContainsAny(key, "=\x00\n") || strings.ContainsRune(value.Value, 0) {
			return nil, nil, errs.InvalidInput("invalid environment variable")
		}
		if value.IsSecret() {
			if value.Value != "" {
				return nil, nil, errs.InvalidInput("inline credential values are rejected; reference a credential version")
			}
			if value.Inject == nil || len(value.Inject.Hosts) == 0 || value.Inject.Header == "" {
				return nil, nil, errs.InvalidInput("host credential requires authorized injection")
			}
			descriptors[key] = *value.Inject
			if value.Inject.Placeholder != "" {
				visible[key] = value.Inject.Placeholder
			}
		} else {
			visible[key] = value.Value
		}
	}
	return visible, descriptors, nil
}
