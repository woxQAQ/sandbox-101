package storage

import (
	"context"
	"errors"
	"path/filepath"
	"time"

	"github.com/woxQAQ/silo/types"
)

// Default archive extraction bounds, EROFS device cap (matching guest/init),
// and snapshot manifest format version.
const (
	DefaultMaxArchiveBytes   int64 = 4 << 30
	DefaultMaxExtractedBytes int64 = 8 << 30
	DefaultMaxEntries              = 200_000
	DefaultUnpackTimeout           = 5 * time.Minute
	MaxDataLayerDevices            = 16
	SnapshotFormatVersion          = 1
)

// Config configures the stateless host storage manager.
type Config struct {
	DataDir           string
	HostArch          string
	CompatFingerprint string
	Unpack            UnpackConfig
	Registry          RegistryConfig
	MkfsExt4Binary    string
}

// ImageSourceKind identifies an image input source for StageImage.
type ImageSourceKind string

const (
	ImageSourceLocal    ImageSourceKind = "oci-local"
	ImageSourceRegistry ImageSourceKind = "oci-registry"
)

// Valid reports whether k is a supported ImageSourceKind.
func (k ImageSourceKind) Valid() bool {
	return k == ImageSourceLocal || k == ImageSourceRegistry
}

// ImportImageRequest describes a local OCI path (layout directory or
// .tar/.tar.gz/.tar.zst archive) or remote OCI registry reference to
// materialize via StageImage and the offline unpack subprocess.
type ImportImageRequest struct {
	Kind           ImageSourceKind
	SourcePath     string
	Ref            types.ImageRef
	ExpectedDigest string
	// Resolved pins registry staging to metadata previously verified by this manager.
	Resolved *RemoteDigestResolution
}

// Validate verifies input source kind, source path or remote OCI reference,
// and optional digest syntax.
func (r ImportImageRequest) Validate() error {
	if !r.Kind.Valid() || (r.ExpectedDigest != "" && !digestOK(r.ExpectedDigest)) {
		return errors.New("invalid OCI source")
	}
	if r.Kind == ImageSourceRegistry {
		ref, err := types.ParseImageRef(r.Ref.Canonical())
		if r.Ref.Digest != "" {
			r.Ref.Tag = ""
		}
		if err != nil || r.SourcePath != "" || ref != r.Ref {
			return errors.New("invalid remote OCI reference")
		}
		return nil
	}
	if r.Resolved != nil || !filepath.IsAbs(r.SourcePath) || r.Ref != (types.ImageRef{}) {
		return errors.New("invalid local OCI source")
	}
	return nil
}

// LayerMeta records one content-addressed read-only EROFS layer file.
type LayerMeta struct {
	DiffID    string `json:"diff_id"`
	Path      string `json:"path"`
	SizeBytes uint64 `json:"size_bytes"`
}

// ImageStorageMeta is the host-local storage descriptor persisted by core in
// store.ImageRecord.StorageMeta. All paths are relative to DataDir.
type ImageStorageMeta struct {
	RootEROFS     string      `json:"root_erofs"`
	KernelPath    string      `json:"kernel_path"`
	InitramfsPath string      `json:"initramfs_path"`
	Layers        []LayerMeta `json:"layers"`
}

// ImageBootFiles holds verified host paths resolved from persisted ImageStorageMeta.
type ImageBootFiles struct {
	KernelPath     string
	InitramfsPath  string
	RootEROFSPath  string
	DataLayerPaths []string
}

// SnapshotRestoreFiles holds the verified host restore directory resolved from
// persisted SnapshotStorageMeta.
type SnapshotRestoreFiles struct {
	RestoreDir string
}

// ImageArtifact describes a staged image's EROFS root, layers, and boot
// carrier files once prepared for atomic publication.
type ImageArtifact struct {
	Digest       string
	Arch         string
	DefaultGuest types.GuestConfig
	SizeBytes    uint64
	Meta         ImageStorageMeta
}

// WritableVolume describes an exclusive COW ext4 writable disk provisioned for
// one execution Instance, plus an optional private backing directory for
// running-fork state files.
type WritableVolume struct {
	InstanceID string
	Dir        string
	DiskPath   string
	BackingDir string
	SizeBytes  uint64
}

// SnapshotStage owns a private staging directory bound to one source instance.
// Always call Close to release staging files, even after Seal succeeds.
type SnapshotStage interface {
	Dir() string
	Seal(ctx context.Context, req SealSnapshotRequest) (SnapshotArtifact, error)
	Close() error
}

// SealSnapshotRequest specifies the VMM state files inside a SnapshotStage
// directory to seal atomically into an immutable read-only Snapshot.
type SealSnapshotRequest struct {
	SnapshotID            string
	ImageDigest           string
	Shape                 types.Shape
	ConfigFile            string
	MemoryFile            string
	StateFile             string
	HostCompatFingerprint string
}

// Validate checks required identifiers, shape, and staging file names/paths.
func (r SealSnapshotRequest) Validate() error {
	if !idOK(r.SnapshotID) || !digestOK(r.ImageDigest) || r.HostCompatFingerprint == "" {
		return errors.New("invalid snapshot identity")
	}
	if r.ConfigFile == "" || r.StateFile == "" || r.MemoryFile == "" {
		return errors.New("invalid snapshot input")
	}
	return r.Shape.Validate()
}

// SnapshotFileDigest records the verified size and SHA-256 checksum of one file
// inside an immutable Snapshot directory.
type SnapshotFileDigest struct {
	RelPath   string `json:"rel_path"`
	SizeBytes uint64 `json:"size_bytes"`
	SHA256    string `json:"sha256"`
}

// SnapshotManifest is fsynced and stored as manifest.json inside each committed
// Snapshot directory for compatibility and integrity verification before restore.
type SnapshotManifest struct {
	FormatVersion     int                `json:"format_version"`
	SnapshotID        string             `json:"snapshot_id"`
	ImageDigest       string             `json:"image_digest"`
	Arch              string             `json:"arch"`
	CompatFingerprint string             `json:"compat_fingerprint"`
	Shape             types.Shape        `json:"shape"`
	Config            SnapshotFileDigest `json:"config"`
	Memory            SnapshotFileDigest `json:"memory"`
	DeviceState       SnapshotFileDigest `json:"device_state"`
	WritableDisk      SnapshotFileDigest `json:"writable_disk"`
}

// SnapshotStorageMeta is the host-local descriptor persisted by core in
// store.SnapshotRecord.StorageMeta. All paths are relative to DataDir.
type SnapshotStorageMeta struct {
	Dir          string `json:"dir"`
	ManifestPath string `json:"manifest_path"`
	ConfigPath   string `json:"config_path"`
	MemoryPath   string `json:"memory_path"`
	StatePath    string `json:"state_path"`
	WritablePath string `json:"writable_path"`
}

// SnapshotArtifact is returned by SnapshotStage.Seal after fsync and atomic commit.
type SnapshotArtifact struct {
	SnapshotID        string
	CompatFingerprint string
	SizeBytes         uint64
	Manifest          SnapshotManifest
	Meta              SnapshotStorageMeta
}

// VerifySnapshotRequest checks a committed Snapshot against the current host
// architecture, VMM/kernel compatibility fingerprint, source image, and shape.
// Mismatches return types.ErrCodeIncompatible.
type VerifySnapshotRequest struct {
	SnapshotID                string
	ExpectedImageDigest       string
	ExpectedShape             types.Shape
	ExpectedArch              string
	ExpectedCompatFingerprint string
}

// Validate checks required snapshot verification parameters.
func (r VerifySnapshotRequest) Validate() error {
	if !idOK(r.SnapshotID) || !digestOK(r.ExpectedImageDigest) || r.ExpectedArch == "" || r.ExpectedCompatFingerprint == "" {
		return errors.New("invalid snapshot expectation")
	}
	return r.ExpectedShape.Validate()
}
