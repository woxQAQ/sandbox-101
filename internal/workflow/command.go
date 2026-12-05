package workflow

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/woxQAQ/haven/types"
)

// Intent includes the generation observed by host-initiated configuration changes.
// Its JSON encoding is frozen as the durable request document; equal retries
// must produce equal encodings.
type Intent struct {
	ObservedGeneration string            `json:"observed_generation,omitempty"`
	Action             string            `json:"action"`
	SandboxID          string            `json:"sandbox_id,omitempty"`
	CheckpointID       string            `json:"checkpoint_id,omitempty"`
	Image              string            `json:"image,omitempty"`
	Shape              types.Shape       `json:"shape"`
	SnapshotID         string            `json:"snapshot_id,omitempty"`
	Warmup             string            `json:"warmup,omitempty"`
	TTLSeconds         int64             `json:"ttl_seconds,omitempty"`
	OnExpire           string            `json:"on_expire,omitempty"`
	AutoRenew          bool              `json:"auto_renew,omitempty"`
	LeaseDeadline      time.Time         `json:"lease_deadline"`
	Env                map[string]string `json:"env,omitempty"`
	Policy             types.Policy      `json:"policy"`
	Count              int               `json:"count,omitempty"`
	CredentialsVersion string            `json:"credentials_version,omitempty"`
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
		Env:                cloneEnv(command.Env),
		Policy:             command.Policy,
		Count:              command.Count,
		CredentialsVersion: command.CredentialsVersion,
	}
}

// CommandRequest records the business intent accepted for replay.
func CommandRequest(command Intent) Request {
	command.Env = cloneEnv(command.Env)
	return Request{
		Action:  command.Action,
		Command: &command,
	}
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
	c.Env = cloneEnv(c.Env)
	other.Env = cloneEnv(other.Env)
	return reflect.DeepEqual(c, other)
}

func cloneEnv(env map[string]string) map[string]string {
	if len(env) == 0 {
		return nil
	}
	return maps.Clone(env)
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
