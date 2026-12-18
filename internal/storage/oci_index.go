package storage

// Multi-arch OCI Image Index / Docker Manifest List traversal bounds and media
// type identifiers shared by the online Registry Fetcher and offline unpacker.
const (
	MaxOCIIndexDepth = 3

	MediaTypeOCIIndex             = "application/vnd.oci.image.index.v1+json"
	MediaTypeDockerManifestList   = "application/vnd.docker.distribution.manifest.list.v2+json"
	MediaTypeOCIManifest          = "application/vnd.oci.image.manifest.v1+json"
	MediaTypeDockerManifestV2     = "application/vnd.docker.distribution.manifest.v2+json"
	AnnotationDockerReferenceType = "vnd.docker.reference.type"
	AttestationManifestType       = "attestation-manifest"
)

type ociPlatform struct {
	Architecture string `json:"architecture"`
	OS           string `json:"os"`
	Variant      string `json:"variant,omitempty"`
}

type ociIndex struct {
	SchemaVersion int          `json:"schemaVersion"`
	MediaType     string       `json:"mediaType,omitempty"`
	Manifests     []descriptor `json:"manifests"`
}

func isIndexMediaType(mediaType string) bool {
	return mediaType == MediaTypeOCIIndex || mediaType == MediaTypeDockerManifestList
}

// selectPlatformManifest walks a root manifest list or nested OCI Index up to
// MaxOCIIndexDepth levels, skips attestation manifests
// (vnd.docker.reference.type=attestation-manifest), honors expectedDigest when
// non-empty, and selects the single-platform manifest matching
// linux/<targetArch>. Returns types.ErrCodeIncompatible when no matching
// platform exists.
func selectPlatformManifest(
	root []descriptor,
	targetArch string,
	expectedDigest string,
	loadIndex func(descriptor) (ociIndex, error),
) (descriptor, error) {
	panic("unimplemented")
}
