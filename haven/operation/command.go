package operation

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/types"
)

// Intent includes the generation observed by host-initiated configuration changes.
// Its JSON encoding is frozen as the durable request document; equal retries
// must produce equal encodings.
type Intent struct {
	ObservedGeneration string                  `json:"observed_generation,omitempty"`
	Action             string                  `json:"action"`
	SandboxID          string                  `json:"sandbox_id,omitempty"`
	CheckpointID       string                  `json:"checkpoint_id,omitempty"`
	Image              string                  `json:"image,omitempty"`
	Shape              types.Shape             `json:"shape,omitempty"`
	SnapshotID         string                  `json:"snapshot_id,omitempty"`
	Warmup             string                  `json:"warmup,omitempty"`
	TTLSeconds         int64                   `json:"ttl_seconds,omitempty"`
	OnExpire           string                  `json:"on_expire,omitempty"`
	AutoRenew          bool                    `json:"auto_renew,omitempty"`
	LeaseDeadline      time.Time               `json:"lease_deadline"`
	Env                map[string]types.EnvVar `json:"env,omitempty"`
	Policy             types.Policy            `json:"policy"`
	Count              int                     `json:"count,omitempty"`
	CredentialsVersion string                  `json:"credentials_version,omitempty"`
}

// NewIntent copies the public fields into the stable representation used for replay.
func NewIntent(command types.Command) Intent {
	return Intent{
		Action:             command.Action,
		SandboxID:          command.SandboxID,
		CheckpointID:       command.CheckpointID,
		Image:              command.Image,
		Shape:              command.Shape,
		SnapshotID:         command.SnapshotID,
		Warmup:             command.Warmup,
		TTLSeconds:         command.TTLSeconds,
		OnExpire:           command.OnExpire,
		AutoRenew:          command.AutoRenew,
		LeaseDeadline:      command.LeaseDeadline,
		Env:                command.Env,
		Policy:             command.Policy,
		Count:              command.Count,
		CredentialsVersion: command.CredentialsVersion,
	}
}

// CommandRequest records the sanitized business intent accepted for replay.
func CommandRequest(command Intent) Request {
	return Request{
		Action:  command.Action,
		Command: &command,
	}
}

// ValidateCredentialValues checks that a command can be frozen without storing
// a host-only or injected value. An absent command carries no credentials.
func (command *Intent) ValidateCredentialValues() error {
	if command == nil {
		return nil
	}
	for name, value := range command.Env {
		if value.Value != "" && (value.IsSecret() || value.Inject != nil) {
			return fmt.Errorf("%w: environment %s carries an unpurged credential", errs.ErrInvalid, name)
		}
	}
	return nil
}

func (c Intent) equal(other Intent) bool {
	if !c.LeaseDeadline.Equal(other.LeaseDeadline) || !slices.Equal(c.Policy.AllowedHosts, other.Policy.AllowedHosts) || !slices.Equal(c.Policy.AllowedCIDRs, other.Policy.AllowedCIDRs) {
		return false
	}
	c.LeaseDeadline = other.LeaseDeadline
	c.Policy.AllowedHosts = nil
	other.Policy.AllowedHosts = nil
	c.Policy.AllowedCIDRs = nil
	other.Policy.AllowedCIDRs = nil
	c.Env = canonicalEnv(c.Env)
	other.Env = canonicalEnv(other.Env)
	return reflect.DeepEqual(c, other)
}

// canonicalEnv copies the submitted values and descriptors using the frozen
// representation of empty host lists. Credential values still participate in equality.
func canonicalEnv(env map[string]types.EnvVar) map[string]types.EnvVar {
	if len(env) == 0 {
		return nil
	}
	result := make(map[string]types.EnvVar, len(env))
	for key, value := range env {
		if value.Inject != nil {
			inject := *value.Inject
			inject.Hosts = append([]string(nil), inject.Hosts...)
			value.Inject = &inject
		}
		result[key] = value
	}
	return result
}

func SanitizedCommand(command Intent) Intent {
	command.Env = canonicalEnv(command.Env)
	for key, value := range command.Env {
		if value.IsSecret() {
			value.Value = ""
			command.Env[key] = value
		}
	}
	return command
}

// LiveTenantRequestAndResult returns the admitted parameters and result in one snapshot.
func (r *Repository) LiveTenantRequestAndResult(ctx context.Context, id, tenant string) (Request, Result, error) {
	var result Result
	row, err := r.LoadProjectionSource(ctx, id)
	if err != nil {
		return Request{}, result, err
	}
	if row.ScopeKind != ScopeTenant || row.ScopeID != tenant || IsTerminal(row.Status) {
		return Request{}, result, fmt.Errorf("operation tenant or lifecycle changed")
	}
	return row.Request, row.Result, nil
}

func (r *Repository) MarkRunningWithResult(ctx context.Context, id string, result Result) error {
	return r.updateResult(ctx, id, "running", result)
}
