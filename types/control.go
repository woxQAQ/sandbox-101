package types

import (
	"errors"
	"math"
	"time"
)

// CreateSandboxRequest creates a new Sandbox (Revision=1) from a ready public
// Image or same-namespace Snapshot. Shape, Labels, Guest, and Lifecycle are
// fixed at creation time.
type CreateSandboxRequest struct {
	Source     SandboxSource     `json:"source"`
	Shape      Shape             `json:"shape"`
	Labels     map[string]string `json:"labels,omitempty"`
	Guest      GuestConfig       `json:"guest,omitempty"`
	Lifecycle  LifecyclePolicy   `json:"lifecycle"`
	Egress     EgressSpec        `json:"egress,omitempty"`
	TTLSeconds uint64            `json:"ttl_seconds"`
}

// Validate checks source, shape, guest config, lifecycle, egress, and TTL.
func (r CreateSandboxRequest) Validate() error {
	if err := r.Source.Validate(); err != nil {
		return err
	}
	if err := r.Shape.Validate(); err != nil {
		return err
	}
	if err := validateLeaseAndLabels(r.TTLSeconds, r.Labels); err != nil {
		return err
	}
	return validateOverrides(&r.Guest, &r.Lifecycle, &r.Egress)
}

// ForkSandboxRequest derives an independent child Sandbox (Revision=1) from a
// same-namespace running or paused parent without persisting a Snapshot.
// The child locks the parent's Shape, receives a fresh TTLSeconds, and takes
// Labels strictly from the request (never cloning parent labels). Nil Guest,
// Lifecycle, or Egress pointers inherit the parent's values; non-nil pointers
// explicitly replace or clear them.
type ForkSandboxRequest struct {
	ParentSandboxID string            `json:"parent_sandbox_id"`
	TTLSeconds      uint64            `json:"ttl_seconds"`
	Labels          map[string]string `json:"labels,omitempty"`
	Guest           *GuestConfig      `json:"guest,omitempty"`
	Lifecycle       *LifecyclePolicy  `json:"lifecycle,omitempty"`
	Egress          *EgressSpec       `json:"egress,omitempty"`
}

// Validate checks parent identity, fresh TTL, labels, and any explicit overrides.
func (r ForkSandboxRequest) Validate() error {
	if err := requireID(r.ParentSandboxID); err != nil {
		return err
	}
	if err := validateLeaseAndLabels(r.TTLSeconds, r.Labels); err != nil {
		return err
	}
	return validateOverrides(r.Guest, r.Lifecycle, r.Egress)
}

// RenewSandboxRequest extends a Sandbox's lease expiration and advances its
// persisted Revision by 1.
type RenewSandboxRequest struct {
	SandboxID        string `json:"sandbox_id"`
	TTLSeconds       uint64 `json:"ttl_seconds"`
	ExpectedRevision uint64 `json:"expected_revision,omitempty"`
}

// Validate checks sandbox identity and positive TTLSeconds.
func (r RenewSandboxRequest) Validate() error {
	if err := requireID(r.SandboxID); err != nil {
		return err
	}
	return validateTTL(r.TTLSeconds)
}

// SetEgressRequest atomically replaces host-side outbound policy and encrypted
// credentials in silo-egress without touching guest state or restarting the VM.
type SetEgressRequest struct {
	SandboxID        string     `json:"sandbox_id"`
	Egress           EgressSpec `json:"egress"`
	ExpectedRevision uint64     `json:"expected_revision,omitempty"`
}

// Validate checks sandbox identity and declarative EgressSpec invariants.
func (r SetEgressRequest) Validate() error {
	if err := requireID(r.SandboxID); err != nil {
		return err
	}
	return r.Egress.Validate()
}

// CaptureSnapshotRequest captures an immutable full machine Snapshot from a
// running same-namespace Sandbox without advancing Sandbox.Revision.
type CaptureSnapshotRequest struct {
	SandboxID string `json:"sandbox_id"`
}

// Validate checks that SandboxID is non-empty.
func (r CaptureSnapshotRequest) Validate() error {
	return requireID(r.SandboxID)
}

// PauseSandboxRequest suspends a running Sandbox into paused state and releases
// its execution instance.
type PauseSandboxRequest struct {
	SandboxID        string `json:"sandbox_id"`
	ExpectedRevision uint64 `json:"expected_revision,omitempty"`
}

// Validate checks that SandboxID is non-empty.
func (r PauseSandboxRequest) Validate() error {
	return requireID(r.SandboxID)
}

// ResumeSandboxRequest restores a paused Sandbox into running state on a fresh
// execution instance.
type ResumeSandboxRequest struct {
	SandboxID        string `json:"sandbox_id"`
	ExpectedRevision uint64 `json:"expected_revision,omitempty"`
}

// Validate checks that SandboxID is non-empty.
func (r ResumeSandboxRequest) Validate() error {
	return requireID(r.SandboxID)
}

// DestroySandboxRequest idempotently terminates any non-destroyed Sandbox and
// releases its physical resources and internal pause snapshot.
type DestroySandboxRequest struct {
	SandboxID        string `json:"sandbox_id"`
	ExpectedRevision uint64 `json:"expected_revision,omitempty"`
}

// Validate checks that SandboxID is non-empty.
func (r DestroySandboxRequest) Validate() error {
	return requireID(r.SandboxID)
}

// ListSandboxesRequest filters Sandboxes within the caller's namespace.
type ListSandboxesRequest struct {
	Labels map[string]string `json:"labels,omitempty"`
	States []SandboxState    `json:"states,omitempty"`
	Limit  int               `json:"limit,omitempty"`
	Cursor string            `json:"cursor,omitempty"`
}

// ListSandboxesResponse returns a page of Sandboxes within the caller's
// namespace.
type ListSandboxesResponse struct {
	Sandboxes  []Sandbox `json:"sandboxes"`
	NextCursor string    `json:"next_cursor,omitempty"`
}

// ListSnapshotsRequest filters Snapshots within the caller's namespace.
type ListSnapshotsRequest struct {
	SourceSandboxID string          `json:"source_sandbox_id,omitempty"`
	States          []SnapshotState `json:"states,omitempty"`
	Limit           int             `json:"limit,omitempty"`
	Cursor          string          `json:"cursor,omitempty"`
}

// ListSnapshotsResponse returns a page of Snapshots within the caller's
// namespace.
type ListSnapshotsResponse struct {
	Snapshots  []Snapshot `json:"snapshots"`
	NextCursor string     `json:"next_cursor,omitempty"`
}

// DeleteSnapshotRequest marks an unreferenced same-namespace Snapshot for
// deletion.
type DeleteSnapshotRequest struct {
	SnapshotID string `json:"snapshot_id"`
}

// Validate checks that SnapshotID is non-empty.
func (r DeleteSnapshotRequest) Validate() error {
	return requireID(r.SnapshotID)
}

// ImportImageRequest imports an OCI image artifact into the node-public Image
// catalog over the local SO_PEERCRED admin UDS. Reference may be either a clean
// absolute host path (OCI layout directory or .tar/.tar.gz/.tar.zst archive) or
// a remote OCI reference; optional Digest pins the expected manifest digest.
type ImportImageRequest struct {
	Reference string `json:"reference"`
	Digest    string `json:"digest,omitempty"`
}

// Validate checks that Reference satisfies ParseImportSource and that any
// non-empty Digest satisfies IsSHA256Digest.
func (r ImportImageRequest) Validate() error {
	if r.Digest != "" && !IsSHA256Digest(r.Digest) {
		return errors.New("invalid manifest digest")
	}
	_, err := ParseImportSource(r.Reference)
	return err
}

// ListImagesRequest filters node-public Images over the local admin UDS.
type ListImagesRequest struct {
	States []ImageState `json:"states,omitempty"`
	Limit  int          `json:"limit,omitempty"`
	Cursor string       `json:"cursor,omitempty"`
}

// ListImagesResponse returns a page of node-public Images.
type ListImagesResponse struct {
	Images     []Image `json:"images"`
	NextCursor string  `json:"next_cursor,omitempty"`
}

// DeleteImageRequest marks an unreferenced node-public Image for deletion over
// the local admin UDS.
type DeleteImageRequest struct {
	Digest string `json:"digest"`
}

// Validate checks that Digest is non-empty.
func (r DeleteImageRequest) Validate() error {
	return requireID(r.Digest)
}

// SetDrainingRequest toggles node draining mode over the local admin UDS.
type SetDrainingRequest struct {
	Draining bool `json:"draining"`
}

// NodeStatus reports node health, compatibility identity, egress sealing public
// key, and schedulable capacity over the local admin UDS. AvailableCapacity is
// the sum of raw free capacity and preemptible standby cache capacity; internal
// cache pools and watermarks are never exposed.
type NodeStatus struct {
	Healthy             bool            `json:"healthy"`
	Draining            bool            `json:"draining"`
	Arch                string          `json:"arch"`
	CompatFingerprint   string          `json:"compat_fingerprint"`
	EgressPublicKey     EgressPublicKey `json:"egress_public_key"`
	TotalCapacity       Capacity        `json:"total_capacity"`
	AvailableCapacity   Capacity        `json:"available_capacity"`
	StuckReleasingCount int             `json:"stuck_releasing_count,omitempty"`
}

func validateTTL(seconds uint64) error {
	if seconds == 0 || seconds > math.MaxInt64/uint64(time.Second) {
		return errors.New("invalid lease duration")
	}
	return nil
}

func validateLeaseAndLabels(ttl uint64, labels map[string]string) error {
	if err := validateTTL(ttl); err != nil {
		return err
	}
	for k, v := range labels {
		if requireID(k) != nil || !validText(v) {
			return errors.New("invalid label")
		}
	}
	return nil
}

func validateOverrides(guest *GuestConfig, policy *LifecyclePolicy, egress *EgressSpec) error {
	if guest != nil {
		if err := guest.Validate(); err != nil {
			return err
		}
	}
	if policy != nil {
		if err := policy.Validate(); err != nil {
			return err
		}
	}
	if egress != nil {
		return egress.Validate()
	}
	return nil
}
