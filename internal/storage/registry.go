package storage

import (
	"context"
	"net/netip"
	"time"
)

// Default remote OCI registry pull metadata limits, byte budgets, and
// slow-drip stall guard thresholds.
const (
	DefaultMaxMetadataBytes       int64 = metadataLimit
	DefaultMaxCompressedPullBytes int64 = DefaultMaxArchiveBytes
	DefaultRegistryPullTimeout          = 10 * time.Minute
	DefaultRegistryStallWindow          = 30 * time.Second
	DefaultRegistryStallMinBytes  int64 = 64 << 10
)

// RegistryConfig defines host-side policy, authentication, and transport bounds
// for the controlled remote OCI registry raw-blob stager. Network I/O strictly
// transfers opaque bytes and verifies OCI descriptors (Size, SHA-256) without
// performing decompression or tar parsing.
type RegistryConfig struct {
	AllowedRegistries           []string
	AllowedPrivateRegistries    []string
	AllowedPrivateCIDRs         []netip.Prefix
	AllowInsecureHTTPRegistries []string
	AuthFile                    string
	MaxMetadataBytes            int64
	MaxCompressedPullBytes      int64
	PullTimeout                 time.Duration
	StallWindow                 time.Duration
	StallMinBytes               int64
}

// Validate checks host registry policy allowlists, AuthFile path hygiene, and
// positive metadata/pull/stall-guard bounds.
func (c RegistryConfig) Validate() error {
	panic("unimplemented")
}

func (c *RegistryConfig) defaults() error {
	if c.MaxMetadataBytes == 0 {
		c.MaxMetadataBytes = DefaultMaxMetadataBytes
	}
	if c.MaxCompressedPullBytes == 0 {
		c.MaxCompressedPullBytes = DefaultMaxCompressedPullBytes
	}
	if c.PullTimeout == 0 {
		c.PullTimeout = DefaultRegistryPullTimeout
	}
	if c.StallWindow == 0 {
		c.StallWindow = DefaultRegistryStallWindow
	}
	if c.StallMinBytes == 0 {
		c.StallMinBytes = DefaultRegistryStallMinBytes
	}
	return nil
}

// StagedRegistryLayout describes the local OCI layout staged from a remote
// registry before handing off to the offline silo-unpack worker. Any layer
// whose DiffID is already sealed under layers/<diff_id>.erofs is cloned as an
// independent read-only inode (0440, unpack_gid) into the staged input tree and
// recorded in PreseededLayers so its remote blob download and decompression are
// skipped.
type StagedRegistryLayout struct {
	LayoutDir       string
	ManifestDigest  string
	Arch            string
	PreseededLayers []string
}

// stageRegistryImage executes phase 1 of remote image materialization:
//   - Enforce AllowedRegistries, HTTPS-by-default (unless explicitly listed in
//     AllowInsecureHTTPRegistries), and Post-DNS IP Guard (blocking loopback,
//     link-local, cloud metadata, and unauthorized private ranges).
//   - Load optional read-only Docker config.json / OCI auth.json credentials
//     with strict exact-hostname matching and strip credentials on cross-host
//     redirects; credentials never reach the offline unpack worker.
//   - Resolve multi-arch OCI Index / Docker Manifest List up to
//     MaxOCIIndexDepth (skipping attestation manifests) to linux/<HostArch>,
//     mapping platform/arch mismatch to types.ErrCodeIncompatible.
//   - Verify Manifest and Config descriptors (Size, SHA-256) under
//     MaxMetadataBytes; clone any locally sealed layers/<diff_id>.erofs as
//     independent read-only inodes (0440, unpack_gid) to skip remote download;
//     stream remaining raw compressed layer blobs under MaxCompressedPullBytes
//     and the Slow-Drip Stall Guard with zero decompression or tar parsing.
//   - Map upstream errors: 404 -> NotFound, 401/403 -> Forbidden,
//     429/5xx/network/stall timeout -> Unavailable, policy/digest/size failure
//     -> InvalidInput, platform mismatch -> Incompatible.
func (m *HostManager) stageRegistryImage(ctx context.Context, req ImportImageRequest, scratch string) (StagedRegistryLayout, error) {
	panic("unimplemented")
}
