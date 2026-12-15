package sandbox

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/credential"
	"github.com/woxQAQ/silo/types"
)

// Fence reasons distinguish re-entrant crash-recovery fences from hard isolation fences.
const (
	// FenceReasonRebindInProgress marks a transient re-entrant fence written by
	// startup recovery and Rebind so repeated daemon crashes converge cleanly.
	FenceReasonRebindInProgress = "rebind_in_progress"
	// FenceReasonUncertainCapture marks a hard isolation fence written when
	// capture rollback or Rebind recovery leaves guest state uncertain.
	FenceReasonUncertainCapture = "capture_recovery_uncertain"
	// FenceReasonConfigureFailed marks a hard isolation fence written when
	// Configure fails mid-flight after revoking live bindings.
	FenceReasonConfigureFailed = "configure_failed"
)

// SecretDescriptor holds non-sensitive injection metadata persisted in sandbox settings.
type SecretDescriptor struct {
	Hosts       []string `json:"hosts"`
	Header      string   `json:"header"`
	Placeholder string   `json:"placeholder,omitempty"`
}

// Settings holds the sandbox's desired runtime configuration, lease parameters,
// and non-sensitive secret injection descriptors. Secret truth values stay
// exclusively in the node-private CredentialStore.
type Settings struct {
	Env                map[string]string           `json:"env"`
	Metadata           map[string]string           `json:"metadata,omitempty"`
	Policy             types.Policy                `json:"policy"`
	Secrets            map[string]SecretDescriptor `json:"secrets,omitempty"`
	CredentialsVersion string                      `json:"credentials_version,omitempty"`
	TTLSeconds         int64                       `json:"ttl_seconds"`
	OnExpire           string                      `json:"on_expire"`
	AutoRenew          bool                        `json:"auto_renew"`
	Deadline           time.Time                   `json:"deadline"`
	PausedUntil        time.Time                   `json:"paused_until"`
	ActiveEpoch        string                      `json:"active_epoch,omitempty"`
	ActiveRevision     int64                       `json:"active_revision,omitempty"`
	FenceReason        string                      `json:"fence_reason,omitempty"`
	PauseOpID          string                      `json:"pause_op_id,omitempty"`
}

// GuestEnv returns the guest-visible environment variables: plain Env combined
// with harmless placeholders derived from Secrets.
func (s Settings) GuestEnv() map[string]string {
	out := make(map[string]string, len(s.Env)+len(s.Secrets))
	maps.Copy(out, s.Env)
	for name, descriptor := range s.Secrets {
		if descriptor.Placeholder != "" {
			out[name] = descriptor.Placeholder
		}
	}
	return out
}

// RebindInProgress reports whether s records a transient re-entrant rebind fence.
func (s Settings) RebindInProgress() bool {
	return s.FenceReason == FenceReasonRebindInProgress
}

// HardFenced reports whether a sandbox fenced in SQLite is under a hard
// isolation fence (including an unspecified reason, fail-closed) rather than
// a transient re-entrant rebind fence.
func (s Settings) HardFenced(fenced bool) bool {
	return fenced && !s.RebindInProgress()
}

// NeedsRebind reports whether a running sandbox requires an epoch rebind and
// is not blocked by a hard isolation fence.
func (s Settings) NeedsRebind(fenced bool, epoch string) bool {
	if s.HardFenced(fenced) {
		return false
	}
	return s.ActiveEpoch != epoch || s.RebindInProgress()
}

// LoadSettings decodes the persisted settings for sandboxID.
func LoadSettings(ctx context.Context, db store.DBTX, sandboxID string) (Settings, int64, error) {
	row, err := dbgen.New(db).GetSandbox(ctx, sandboxID)
	if err != nil {
		return Settings{}, 0, err
	}
	s, present, err := store.UnmarshalDoc[Settings](row.Settings)
	if err != nil {
		return Settings{}, 0, err
	}
	if !present {
		return Settings{}, 0, fmt.Errorf("sandbox %s has empty settings", sandboxID)
	}
	return s, row.ConfigRevision, nil
}

const (
	defaultPolicyMode      = types.PolicyModeProxy
	defaultLeaseTTLSeconds = int64(300)
	defaultOnExpire        = types.OnExpireKill
)

// settingsInput names the caller-controlled settings fields a provisioning or
// configure request may set.
type settingsInput struct {
	Env                map[string]string
	Metadata           map[string]string
	Policy             types.Policy
	CredentialsVersion string
	TTLSeconds         int64
	OnExpire           string
	AutoRenew          bool
}

// prepareSettings validates env, policy, credentials_version, ttl and on_expire.
func (s *Service) prepareSettings(principal auth.Principal, input settingsInput) (Settings, error) {
	visible, err := validatePlainEnv(input.Env)
	if err != nil {
		return Settings{}, err
	}
	metadata, err := validateMetadata(input.Metadata)
	if err != nil {
		return Settings{}, err
	}
	var descriptors map[string]SecretDescriptor
	if input.CredentialsVersion != "" {
		descriptors, err = s.resolveDescriptors(principal, input.CredentialsVersion, visible)
		if err != nil {
			return Settings{}, err
		}
	}
	policy := input.Policy
	if policy.Mode == "" {
		policy.Mode = defaultPolicyMode
	}
	if policy.Mode != types.PolicyModeNone && policy.Mode != types.PolicyModeProxy && policy.Mode != types.PolicyModeDirect {
		return Settings{}, errs.InvalidInput("sandbox.settings", "invalid network mode")
	}
	if len(descriptors) > 0 && policy.Mode != types.PolicyModeProxy {
		return Settings{}, errs.InvalidInput("sandbox.settings", "host credentials require proxy mode")
	}
	if policy.Mode == types.PolicyModeDirect {
		if _, err = DirectNetworkPolicy(policy); err != nil {
			return Settings{}, err
		}
	}
	ttl := input.TTLSeconds
	if ttl == 0 {
		ttl = defaultLeaseTTLSeconds
	}
	if ttl < 1 || ttl > int64(s.maxTTL.Seconds()) {
		return Settings{}, errs.InvalidInput("sandbox.settings", "lease duration exceeds host bound")
	}
	onExpire := input.OnExpire
	if onExpire == "" {
		onExpire = defaultOnExpire
	}
	if onExpire != types.OnExpireKill && onExpire != types.OnExpirePause {
		return Settings{}, errs.InvalidInput("sandbox.settings", "on_expire must be kill or pause")
	}
	return Settings{
		Env:                visible,
		Metadata:           metadata,
		Policy:             policy,
		Secrets:            descriptors,
		CredentialsVersion: input.CredentialsVersion,
		TTLSeconds:         ttl,
		OnExpire:           onExpire,
		AutoRenew:          input.AutoRenew,
	}, nil
}

func (s *Service) resolveDescriptors(principal auth.Principal, versionID string, plainEnv map[string]string) (map[string]SecretDescriptor, error) {
	if s.credentials == nil {
		return nil, errs.Fail(ErrIncompatible, "sandbox.credentials.source_unavailable")
	}
	version, err := s.credentials.ReadSecretVersion(versionID)
	if err != nil {
		return nil, err
	}
	if version.Tenant != principal.TenantID {
		return nil, errs.Fail(ErrNotFound, "sandbox.credentials.tenant_mismatch", slog.String("version", versionID))
	}
	descriptors := make(map[string]SecretDescriptor, len(version.Entries))
	for name, entry := range version.Entries {
		if _, collision := plainEnv[name]; collision {
			return nil, errs.InvalidInput("sandbox.credentials.resolve", "credential name conflicts with environment variable")
		}
		descriptors[name] = SecretDescriptor{
			Hosts:       slices.Clone(entry.Hosts),
			Header:      entry.Header,
			Placeholder: entry.Placeholder,
		}
	}
	return descriptors, nil
}

func resolveCredentialsVersion(credentialStore *credential.Store, version, tenantID string, descriptors map[string]SecretDescriptor) (map[string]egress.Secret, error) {
	if len(descriptors) == 0 {
		return nil, nil
	}
	if credentialStore == nil {
		return nil, errs.Fail(ErrIncompatible, "sandbox.credentials.source_unavailable")
	}
	frozen, err := credentialStore.ReadSecretVersion(version)
	if err != nil {
		return nil, err
	}
	if frozen.Tenant != tenantID {
		return nil, errs.Fail(ErrNotFound, "sandbox.credentials.tenant_mismatch", slog.String("version", version))
	}
	out := make(map[string]egress.Secret, len(descriptors))
	for name := range descriptors {
		entry, ok := frozen.Entries[name]
		if !ok || entry.Value == "" {
			return nil, errs.Fail(ErrNotFound, "sandbox.credentials.missing_entry",
				slog.String("version", version),
				slog.String("entry", name),
			)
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
			return nil, errs.InvalidInput("sandbox.settings.env", "invalid environment variable")
		}
		visible[key] = value
	}
	return visible, nil
}

const (
	maxMetadataKeys  = 32
	maxMetadataKey   = 64
	maxMetadataValue = 256
	maxMetadataBytes = 4096
)

func validateMetadata(metadata map[string]string) (map[string]string, error) {
	if len(metadata) == 0 {
		return nil, nil
	}
	if len(metadata) > maxMetadataKeys {
		return nil, errs.InvalidInput("sandbox.settings.metadata", "metadata exceeds 32 keys")
	}
	out := make(map[string]string, len(metadata))
	for key, value := range metadata {
		if key == "" || len(key) > maxMetadataKey || len(value) > maxMetadataValue || !utf8.ValidString(key) || !utf8.ValidString(value) {
			return nil, errs.InvalidInput("sandbox.settings.metadata", "invalid metadata entry")
		}
		out[key] = value
	}
	encoded, err := json.Marshal(out)
	if err != nil || len(encoded) > maxMetadataBytes {
		return nil, errs.InvalidInput("sandbox.settings.metadata", "metadata exceeds 4 KiB")
	}
	return out, nil
}
