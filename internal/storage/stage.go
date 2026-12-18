package storage

import "context"

// RemoteDigestResolution is the verified host-compatible single-platform image
// identity resolved from a remote OCI registry without downloading layer blobs
// or running offline unpack.
type RemoteDigestResolution struct {
	Digest string
	Arch   string
}

// StagedImage holds an offline-unpacked, verified OCI image inside private
// staging directories ready for sub-millisecond atomic catalog publication.
// Callers must invoke either Commit (under the short catalog publication lock)
// or Abort to release temporary staging directories.
type StagedImage struct {
	Artifact ImageArtifact
}

// Commit atomically installs any uncached EROFS layers and publishes the
// immutable image directory into the host catalog, then cleans up temporary
// staging directories.
func (s *StagedImage) Commit(ctx context.Context) (ImageArtifact, error) {
	panic("unimplemented")
}

// Abort idempotently removes temporary staging directories without publishing
// to the host catalog.
func (s *StagedImage) Abort() error {
	panic("unimplemented")
}

// StagedImageImporter is an optional interface implemented by HostManager that
// separates lock-free remote staging and offline unpack from sub-millisecond
// catalog publication, and exposes a lightweight remote manifest digest probe.
type StagedImageImporter interface {
	// ResolveRemoteDigest fetches and verifies only the remote OCI index/manifest
	// and image config to resolve the host-matching single-platform manifest
	// digest and architecture without downloading layer blobs.
	ResolveRemoteDigest(ctx context.Context, req ImportImageRequest) (RemoteDigestResolution, error)

	// StageImage runs optional remote raw-blob staging and offline unpack into
	// private staging directories without holding any catalog lock. The caller
	// must finalize the returned StagedImage via Commit or Abort.
	StageImage(ctx context.Context, req ImportImageRequest) (*StagedImage, error)
}

var _ StagedImageImporter = (*HostManager)(nil)

// ResolveRemoteDigest implements StagedImageImporter.
func (m *HostManager) ResolveRemoteDigest(ctx context.Context, req ImportImageRequest) (RemoteDigestResolution, error) {
	panic("unimplemented")
}

// StageImage implements StagedImageImporter.
func (m *HostManager) StageImage(ctx context.Context, req ImportImageRequest) (*StagedImage, error) {
	panic("unimplemented")
}
