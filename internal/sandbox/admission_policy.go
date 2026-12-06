package sandbox

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/machine"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// AdmissionPolicy validates lease, network, and environment settings and derives
// host-only injection descriptors from the referenced immutable credential version.
type AdmissionPolicy struct {
	credentials *store.CredentialStore
	maxTTL      time.Duration
}

// PreparedCommand holds the frozen command and validated settings. Secret truth
// values remain exclusively in the node-private credential store and are never
// persisted into SQLite metadata.
type PreparedCommand struct {
	Command  workflow.Intent
	Settings Settings
}

func newAdmissionPolicy(maxTTL time.Duration, credentialStore *store.CredentialStore) *AdmissionPolicy {
	return &AdmissionPolicy{
		credentials: credentialStore,
		maxTTL:      maxTTL,
	}
}

// PrepareCommand validates settings, applies defaults, and derives host-only
// injection descriptors directly from the referenced frozen credential version.
func (sc *AdmissionPolicy) PrepareCommand(principal auth.Principal, command workflow.Intent) (*PreparedCommand, error) {
	visible, err := validatePlainEnv(command.Env)
	if err != nil {
		return nil, err
	}
	var descriptors map[string]types.Injection
	if command.CredentialsVersion != "" {
		descriptors, err = sc.resolveDescriptors(principal, command.CredentialsVersion, visible)
		if err != nil {
			return nil, err
		}
	}
	policy := command.Policy
	if policy.Mode == "" {
		policy.Mode = "proxy"
	}
	if policy.Mode != "none" && policy.Mode != "proxy" && policy.Mode != "direct" {
		return nil, errs.InvalidInput("invalid network mode")
	}
	if len(descriptors) > 0 && policy.Mode != "proxy" {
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
		Command: command,
		Settings: Settings{
			Env:                visible,
			Policy:             policy,
			Secrets:            descriptors,
			CredentialsVersion: command.CredentialsVersion,
			TTLSeconds:         ttl,
			OnExpire:           onExpire,
			AutoRenew:          command.AutoRenew,
		},
	}, nil
}

// resolveDescriptors loads the immutable credential version owned by principal
// and derives the non-sensitive injection descriptors to freeze into SQLite.
func (sc *AdmissionPolicy) resolveDescriptors(principal auth.Principal, versionID string, plainEnv map[string]string) (map[string]types.Injection, error) {
	if sc.credentials == nil {
		return nil, fmt.Errorf("%w: credential source unavailable", errs.ErrIncompatible)
	}
	version, err := sc.credentials.ReadSecretVersion(versionID)
	if err != nil {
		return nil, err
	}
	if version.Tenant != principal.TenantID {
		return nil, fmt.Errorf("%w: credential version belongs to another tenant", errs.ErrNotFound)
	}
	descriptors := make(map[string]types.Injection, len(version.Entries))
	for name, entry := range version.Entries {
		if _, collision := plainEnv[name]; collision {
			return nil, errs.InvalidInput("credential name conflicts with environment variable")
		}
		descriptors[name] = types.Injection{
			Hosts:       slices.Clone(entry.Hosts),
			Header:      entry.Header,
			Placeholder: entry.Placeholder,
		}
	}
	return descriptors, nil
}

// resolveCredentialsVersion reads one frozen credential version for its owning
// tenant, verifies that every frozen descriptor matches the immutable version,
// and returns the host-only egress secrets for binding.
func resolveCredentialsVersion(credentialStore *store.CredentialStore, version, tenantID string, descriptors map[string]types.Injection) (map[string]egress.Secret, error) {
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
	out := make(map[string]egress.Secret, len(descriptors))
	for name, descriptor := range descriptors {
		entry, ok := frozen.Entries[name]
		if !ok || entry.Value == "" {
			return nil, fmt.Errorf("%w: credential version lacks %s", errs.ErrNotFound, name)
		}
		if entry.Header != descriptor.Header || entry.Placeholder != descriptor.Placeholder || !reflect.DeepEqual(entry.Hosts, descriptor.Hosts) {
			return nil, fmt.Errorf("%w: credential version %s descriptor mismatch for %s", errs.ErrManualRecovery, version, name)
		}
		out[name] = egress.Secret{
			Value:       entry.Value,
			Hosts:       slices.Clone(entry.Hosts),
			Header:      entry.Header,
			Placeholder: entry.Placeholder,
		}
	}
	return out, nil
}

func validatePlainEnv(env map[string]string) (map[string]string, error) {
	visible := make(map[string]string, len(env))
	for key, value := range env {
		if key == "" || len(key) > 256 || strings.ContainsAny(key, "=\x00\n") || strings.ContainsRune(value, 0) {
			return nil, errs.InvalidInput("invalid environment variable")
		}
		visible[key] = value
	}
	return visible, nil
}
