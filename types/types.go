// Package types defines Silo's public domain views, control-plane requests,
// offline capability tokens, declarative egress sealing contracts, and
// canonical error recovery types.
package types

import (
	"errors"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

// ImageState enumerates the lifecycle states of a node-public immutable Image.
type ImageState string

const (
	ImageStateImporting ImageState = "importing"
	ImageStateReady     ImageState = "ready"
	ImageStateDeleting  ImageState = "deleting"
)

// Valid reports whether s is a defined ImageState.
func (s ImageState) Valid() bool {
	return s == ImageStateImporting || s == ImageStateReady || s == ImageStateDeleting
}

// SnapshotState enumerates the lifecycle states of a namespace-private full
// machine Snapshot.
type SnapshotState string

const (
	SnapshotStateCapturing SnapshotState = "capturing"
	SnapshotStateReady     SnapshotState = "ready"
	SnapshotStateDeleting  SnapshotState = "deleting"
)

// Valid reports whether s is a defined SnapshotState.
func (s SnapshotState) Valid() bool {
	return s == SnapshotStateCapturing || s == SnapshotStateReady || s == SnapshotStateDeleting
}

// SandboxState enumerates the lifecycle states of a Sandbox aggregate root.
type SandboxState string

const (
	SandboxStateCreating  SandboxState = "creating"
	SandboxStateRunning   SandboxState = "running"
	SandboxStatePaused    SandboxState = "paused"
	SandboxStateFailed    SandboxState = "failed"
	SandboxStateDestroyed SandboxState = "destroyed"
)

// Valid reports whether s is a defined SandboxState.
func (s SandboxState) Valid() bool {
	return s == SandboxStateCreating || s == SandboxStateRunning || s == SandboxStatePaused || s.Terminal()
}

// Terminal reports whether s is a terminal Sandbox state (failed or destroyed).
func (s SandboxState) Terminal() bool {
	return s == SandboxStateFailed || s == SandboxStateDestroyed
}

// ExpireAction selects what happens when a Sandbox's TTL expires.
type ExpireAction string

const (
	ExpireActionPause   ExpireAction = "pause"
	ExpireActionDestroy ExpireAction = "destroy"
)

// Valid reports whether a is a defined ExpireAction.
func (a ExpireAction) Valid() bool {
	return a == ExpireActionPause || a == ExpireActionDestroy
}

// SandboxSourceKind distinguishes the two immutable read-only sources from
// which a Sandbox may be created.
type SandboxSourceKind string

const (
	SandboxSourceImage    SandboxSourceKind = "image"
	SandboxSourceSnapshot SandboxSourceKind = "snapshot"
)

// Valid reports whether k is a defined SandboxSourceKind.
func (k SandboxSourceKind) Valid() bool {
	return k == SandboxSourceImage || k == SandboxSourceSnapshot
}

// SandboxSource identifies the immutable Image or Snapshot used to create a
// Sandbox. When Kind is SandboxSourceImage, creation requests accept either a
// bare single-platform sha256 digest or a remote OCI reference (never a host
// filesystem path); persisted Sandbox records always normalize ID to the
// resolved single-platform BaseImageDigest.
type SandboxSource struct {
	Kind SandboxSourceKind `json:"kind"`
	ID   string            `json:"id"`
}

// Validate checks that the source kind is valid and its identifier obeys the
// source-kind contract: SandboxSourceImage requires a valid bare digest or
// remote OCI reference via ParseSandboxImageSource (rejecting host paths), and
// SandboxSourceSnapshot requires a non-empty snapshot identifier.
func (s SandboxSource) Validate() error {
	if !s.Kind.Valid() {
		return errors.New("invalid sandbox source")
	}
	if s.Kind == SandboxSourceImage {
		_, err := ParseSandboxImageSource(s.ID)
		return err
	}
	return requireID(s.ID)
}

// Shape defines the immutable compute and writable disk budget of a Sandbox.
type Shape struct {
	VCPUs     uint32 `json:"vcpus"`
	MemoryMiB uint32 `json:"memory_mib"`
	DiskMiB   uint32 `json:"disk_mib"`
}

// Validate checks positive dimensions. The node checks capacity at admission.
func (s Shape) Validate() error {
	if s.VCPUs == 0 || s.MemoryMiB == 0 || s.DiskMiB == 0 {
		return errors.New("invalid shape")
	}
	return nil
}

// GuestConfig defines initial guest process defaults fixed at Sandbox creation
// or fork time. Subsequent processes override env/cwd/user per OpenSession call.
type GuestConfig struct {
	Env     map[string]string `json:"env,omitempty"`
	Workdir string            `json:"workdir,omitempty"`
	User    string            `json:"user,omitempty"`
}

// Validate checks environment variable keys and path/user fields.
func (c GuestConfig) Validate() error {
	if c.Workdir != "" && !strings.HasPrefix(c.Workdir, "/") {
		return errors.New("guest workdir must be absolute")
	}
	if !validText(c.Workdir) || !validText(c.User) {
		return errors.New("invalid guest defaults")
	}
	for key, value := range c.Env {
		if !envName.MatchString(key) || !validText(value) {
			return errors.New("invalid guest environment")
		}
	}
	return nil
}

// LifecyclePolicy defines immutable lease-expiration and on-demand wake rules
// fixed at Sandbox creation or fork time.
type LifecyclePolicy struct {
	OnExpire     ExpireAction `json:"on_expire"`
	AutoRenew    bool         `json:"auto_renew,omitempty"`
	WakeOnAccess bool         `json:"wake_on_access,omitempty"`
}

// Validate checks that OnExpire is a defined ExpireAction.
func (p LifecyclePolicy) Validate() error {
	if !p.OnExpire.Valid() {
		return errors.New("invalid expiration action")
	}
	return nil
}

// Capacity represents node compute and disk resource quantities.
type Capacity struct {
	VCPUs     uint32 `json:"vcpus"`
	MemoryMiB uint64 `json:"memory_mib"`
	DiskBytes uint64 `json:"disk_bytes"`
}

// Image is the public view of a node-public, immutable OCI-imported rootfs
// image. Images carry neither a namespace nor a TTL.
type Image struct {
	Digest       string      `json:"digest"`
	State        ImageState  `json:"state"`
	Arch         string      `json:"arch"`
	DefaultGuest GuestConfig `json:"default_guest"`
	SizeBytes    uint64      `json:"size_bytes"`
	CreatedAt    time.Time   `json:"created_at"`
}

// Snapshot is the public view of a namespace-private, immutable full machine
// state capture (memory, device state, and writable disk delta). Snapshots
// carry no TTL and have no disk-only or cross-namespace public variant.
type Snapshot struct {
	ID                string        `json:"id"`
	Namespace         string        `json:"namespace"`
	State             SnapshotState `json:"state"`
	SourceSandboxID   string        `json:"source_sandbox_id,omitempty"`
	ImageDigest       string        `json:"image_digest"`
	Shape             Shape         `json:"shape"`
	CompatFingerprint string        `json:"compat_fingerprint"`
	SizeBytes         uint64        `json:"size_bytes"`
	CreatedAt         time.Time     `json:"created_at"`
}

// Sandbox is the public view of a namespace-private logical compute aggregate.
// It is the sole domain object carrying a TTL lease and monotonic OCC Revision.
// Internal execution carriers (Instance and Standby Cache) are never exposed.
type Sandbox struct {
	ID            string            `json:"id"`
	Namespace     string            `json:"namespace"`
	State         SandboxState      `json:"state"`
	Revision      uint64            `json:"revision"`
	Source        SandboxSource     `json:"source"`
	Shape         Shape             `json:"shape"`
	Labels        map[string]string `json:"labels,omitempty"`
	Guest         GuestConfig       `json:"guest"`
	Lifecycle     LifecyclePolicy   `json:"lifecycle"`
	AllowedHosts  []string          `json:"allowed_hosts"`
	ExpiresAt     time.Time         `json:"expires_at"`
	FailureReason string            `json:"failure_reason,omitempty"`
	CreatedAt     time.Time         `json:"created_at"`
	UpdatedAt     time.Time         `json:"updated_at"`
}

var envName = regexp.MustCompile("^[A-Za-z_][A-Za-z0-9_]*$")

func validText(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func requireID(s string) error {
	if s == "" || strings.TrimSpace(s) != s || !validText(s) || strings.ContainsAny(s, "\r\n\t") {
		return errors.New("invalid identifier")
	}
	return nil
}
