// Package storage manages unprivileged OCI unpack, content-addressed EROFS
// layers, atomic full-machine Snapshot sealing and compatibility verification,
// reflink COW writable volumes, and confined physical cleanup without holding
// persistent state.
package storage

import "context"

// Manager defines Silo's stateless host storage boundary invoked by internal/core.
type Manager interface {
	Layout() Layout

	// ImportImage runs the unprivileged unpack worker to verify and materialize
	// an OCI layout or archive into content-addressed EROFS layers, a merged
	// root.erofs metadata image, and boot files, committing them atomically.
	ImportImage(ctx context.Context, req ImportImageRequest) (ImageArtifact, error)

	// PrepareWritableVolume provisions a fresh ext4 writable image sized to
	// diskMiB for a cold-boot or Standby Cache Instance.
	PrepareWritableVolume(ctx context.Context, instanceID string, diskMiB uint32) (WritableVolume, error)

	// CloneWritableVolume creates a one-way COW writable disk for instanceID
	// from sourceDiskPath (a sealed Snapshot disk or quiesced parent Instance
	// disk), attempting FICLONE reflink first and falling back to sparse-aware
	// copy when the underlying filesystem does not support reflinks.
	CloneWritableVolume(ctx context.Context, instanceID, sourceDiskPath string) (WritableVolume, error)

	// SealSnapshot fsyncs and atomically commits staged VMM memory/state files,
	// a COW clone of the instance's writable disk, and a signed compatibility
	// manifest into an immutable read-only Snapshot directory.
	SealSnapshot(ctx context.Context, req SealSnapshotRequest) (SnapshotArtifact, error)

	// VerifySnapshotCompat verifies a Snapshot's compatibility fingerprint,
	// architecture, image digest, shape, and optional file SHA-256 digests,
	// returning types.ErrCodeIncompatible on mismatch.
	VerifySnapshotCompat(ctx context.Context, req VerifySnapshotRequest) (SnapshotManifest, error)

	// RemoveImage idempotently deletes images/<digest>/ and any unreferenced
	// content-addressed EROFS layers explicitly supplied by core.
	RemoveImage(ctx context.Context, digest string, unusedDiffIDs []string) error

	// RemoveSnapshot idempotently deletes snapshots/<snapshotID>/.
	RemoveSnapshot(ctx context.Context, snapshotID string) error

	// RemoveInstanceVolume idempotently deletes instances/<instanceID>/.
	RemoveInstanceVolume(ctx context.Context, instanceID string) error

	// CleanStaging sweeps all incomplete staging directories under staging/
	// during daemon startup reconciliation.
	CleanStaging(ctx context.Context) error
}

// HostManager is the local Linux filesystem implementation of Manager.
type HostManager struct{}

var _ Manager = (*HostManager)(nil)

// NewHostManager initializes the controlled DataDir directory tree and returns
// a stateless HostManager.
func NewHostManager(cfg Config) (*HostManager, error) {
	panic("unimplemented")
}

// Layout returns the confined host storage layout.
func (m *HostManager) Layout() Layout {
	panic("unimplemented")
}

// ImportImage materializes and atomically commits an OCI image via the isolated
// unpack subprocess.
func (m *HostManager) ImportImage(ctx context.Context, req ImportImageRequest) (ImageArtifact, error) {
	panic("unimplemented")
}

// PrepareWritableVolume creates and formats a fresh ext4 writable volume.
func (m *HostManager) PrepareWritableVolume(ctx context.Context, instanceID string, diskMiB uint32) (WritableVolume, error) {
	panic("unimplemented")
}

// CloneWritableVolume performs a one-way FICLONE (or sparse fallback) COW clone
// of sourceDiskPath into instanceID's private directory.
func (m *HostManager) CloneWritableVolume(ctx context.Context, instanceID, sourceDiskPath string) (WritableVolume, error) {
	panic("unimplemented")
}

// SealSnapshot fsyncs and atomically commits a full-machine Snapshot directory.
func (m *HostManager) SealSnapshot(ctx context.Context, req SealSnapshotRequest) (SnapshotArtifact, error) {
	panic("unimplemented")
}

// VerifySnapshotCompat verifies Snapshot compatibility and integrity prior to
// restore.
func (m *HostManager) VerifySnapshotCompat(ctx context.Context, req VerifySnapshotRequest) (SnapshotManifest, error) {
	panic("unimplemented")
}

// RemoveImage idempotently deletes an image directory and core-identified
// unreferenced EROFS layers under DataDir.
func (m *HostManager) RemoveImage(ctx context.Context, digest string, unusedDiffIDs []string) error {
	panic("unimplemented")
}

// RemoveSnapshot idempotently deletes a Snapshot directory under DataDir.
func (m *HostManager) RemoveSnapshot(ctx context.Context, snapshotID string) error {
	panic("unimplemented")
}

// RemoveInstanceVolume idempotently deletes an Instance volume directory under
// DataDir.
func (m *HostManager) RemoveInstanceVolume(ctx context.Context, instanceID string) error {
	panic("unimplemented")
}

// CleanStaging removes all ephemeral staging subdirectories under DataDir.
func (m *HostManager) CleanStaging(ctx context.Context) error {
	panic("unimplemented")
}
