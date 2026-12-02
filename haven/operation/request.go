package operation

import (
	"database/sql"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/loom/imageimport"
	"github.com/woxQAQ/haven/operation/internal/dbgen"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/types"
)

// ResourceRequest identifies the original allocation, predecessor or cleanup target.
// TenantID and Key come from the operation's immutable scope and idempotency key.
type ResourceRequest struct {
	TenantID          string      `json:"tenant_id,omitempty"`
	Key               string      `json:"key,omitempty"`
	Image             string      `json:"image,omitempty"`
	Shape             types.Shape `json:"shape,omitempty"`
	SandboxID         string      `json:"sandbox_id,omitempty"`
	SnapshotID        string      `json:"snapshot_id,omitempty"`
	ExpectedInstance  string      `json:"expected_instance,omitempty"`
	StopOperationID   string      `json:"stop_operation_id,omitempty"`
	SourceOperationID string      `json:"source_operation_id,omitempty"`
	CacheBuilder      string      `json:"cache_builder,omitempty"`
	CacheDiffID       string      `json:"cache_diff_id,omitempty"`
}

// Request is the admitted intent. A resource admission can also carry the tenant
// command that caused it, for example a claim served by cloning a golden snapshot.
// Command is the admitted business view after workflow normalization; Submitted
// keeps the caller's raw command when normalization changed fields, so idempotent
// retries compare what was actually submitted. The whole value is frozen as one
// document on the operation row.
type Request struct {
	Action    string                          `json:"action"`
	Resource  *ResourceRequest                `json:"resource,omitempty"`
	Command   *Intent                         `json:"command,omitempty"`
	Submitted *Intent                         `json:"submitted,omitempty"`
	Import    *imageimport.ImageImportOptions `json:"import,omitempty"`
	GC        *types.GCOptions                `json:"gc,omitempty"`
}

func (r Request) kind() (string, error) {
	switch {
	case r.Import != nil && r.Action == "image_import" && r.GC == nil && r.Resource == nil && r.Command == nil:
		return "image_import", nil
	case r.GC != nil && r.Action == "gc" && r.Import == nil && r.Resource == nil && r.Command == nil:
		return "gc", nil
	case r.Import == nil && r.GC == nil && r.Action != "":
		if r.Resource != nil {
			if r.Command != nil {
				return "resource_command", nil
			}
			return "resource", nil
		}
		if r.Command != nil && r.Command.Action == r.Action {
			return "command", nil
		}
	}
	return "", fmt.Errorf("inconsistent request for action %q", r.Action)
}

func (r Request) Equal(other Request) bool {
	if r.Command != nil && other.Command != nil {
		if !r.Command.equal(*other.Command) {
			return false
		}
		r.Command = nil
		other.Command = nil
	}
	if r.Submitted != nil && other.Submitted != nil {
		if !r.Submitted.equal(*other.Submitted) {
			return false
		}
		r.Submitted = nil
		other.Submitted = nil
	}
	return reflect.DeepEqual(r, other)
}

func (r Request) ResourceFor(action string) (ResourceRequest, error) {
	if r.Action != action || r.Resource == nil {
		return ResourceRequest{}, fmt.Errorf("expected %s resource request, got %s", action, r.Action)
	}
	return *r.Resource, nil
}

// The admitted and submitted commands describe the same public action, even
// when the resource workflow executes a different action such as clone. The
// action must belong to the declared command vocabulary.
func (r Request) validateCommands() error {
	if r.Command != nil && r.Command.Action == "" {
		return fmt.Errorf("%w: admitted command requires a public action", errs.ErrInvalid)
	}
	if r.Command != nil {
		if _, declared := commandActions[r.Command.Action]; !declared {
			return fmt.Errorf("%w: undeclared public action %q", errs.ErrInvalid, r.Command.Action)
		}
	}
	if r.Submitted != nil && (r.Command == nil || r.Submitted.Action != r.Command.Action) {
		return fmt.Errorf("%w: submitted command must match the admitted public action", errs.ErrInvalid)
	}
	if err := r.Command.ValidateCredentialValues(); err != nil {
		return err
	}
	return r.Submitted.ValidateCredentialValues()
}

// encodeRequest freezes the admitted intent as one document. The scope check
// binds tenant resource requests to the operation's immutable identity; the
// action checks reject parameters no reader would accept.
func encodeRequest(a Admission) ([]byte, error) {
	r := a.Request
	if s := r.Resource; s != nil {
		if a.ScopeKind == ScopeTenant && (s.TenantID != a.ScopeID || s.Key != a.Key) {
			return nil, fmt.Errorf("resource request scope or key changed")
		}
		if a.ScopeKind != ScopeTenant && (s.TenantID != "" || s.Key != "") {
			return nil, fmt.Errorf("node request has tenant identity")
		}
	}
	if err := r.validateResource(); err != nil {
		return nil, err
	}
	if err := r.validateCommands(); err != nil {
		return nil, err
	}
	if err := r.validateResourceCommand(); err != nil {
		return nil, err
	}
	return Encode(r), nil
}

// decodeRequest reloads and reverifies the frozen intent. A missing or
// inconsistent document is corrupt durable state, never a defaulted request.
func decodeRequest(row dbgen.Operation) (Request, error) {
	request, present, err := store.UnmarshalDoc[Request](row.Request)
	if err != nil {
		return request, err
	}
	if !present {
		return request, sql.ErrNoRows
	}
	if request.Action != row.Action {
		return request, fmt.Errorf("%w: operation %s request action changed", errs.ErrManualRecovery, row.ID)
	}
	if s := request.Resource; s != nil {
		if row.ScopeKind == ScopeTenant && (s.TenantID != row.ScopeID || s.Key != row.IdemKey) {
			return request, fmt.Errorf("%w: operation %s request scope changed", errs.ErrManualRecovery, row.ID)
		}
		if row.ScopeKind != ScopeTenant && (s.TenantID != "" || s.Key != "") {
			return request, fmt.Errorf("%w: operation %s request scope changed", errs.ErrManualRecovery, row.ID)
		}
	}
	kind, err := request.kind()
	if err != nil {
		return request, fmt.Errorf("%w: operation %s: %v", errs.ErrManualRecovery, row.ID, err)
	}
	if kind != row.RequestKind {
		return request, fmt.Errorf("%w: operation %s request kind changed", errs.ErrManualRecovery, row.ID)
	}
	// Reading reverifies the declared shape only. Same-source equality is an
	// admission contract: a stored pair that disagrees was already refused, and
	// re-deriving it here would guess at the caller's original intent.
	if err := request.validateResource(); err != nil {
		return request, fmt.Errorf("%w: operation %s: %v", errs.ErrManualRecovery, row.ID, err)
	}
	if err := request.validateCommands(); err != nil {
		return request, fmt.Errorf("%w: operation %s: %v", errs.ErrManualRecovery, row.ID, err)
	}
	return request, nil
}
