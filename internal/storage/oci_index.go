package storage

import (
	"errors"

	"github.com/woxQAQ/silo/types"
)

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
	var pinMismatch bool
	var visit func([]descriptor, int) (descriptor, error)
	visit = func(entries []descriptor, depth int) (descriptor, error) {
		var fallback descriptor
		for _, d := range entries {
			if d.Annotations[AnnotationDockerReferenceType] == AttestationManifestType {
				continue
			}
			if p := d.Platform; p != nil && (p.OS != "linux" || p.Architecture != targetArch) {
				continue
			}
			if isIndexMediaType(d.MediaType) {
				if depth >= MaxOCIIndexDepth {
					return descriptor{}, errors.New("nested OCI index exceeds depth limit")
				}
				nested, err := loadIndex(d)
				if err != nil {
					return descriptor{}, err
				}
				if nested.SchemaVersion != 2 || (nested.MediaType != "" && !isIndexMediaType(nested.MediaType)) {
					return descriptor{}, errors.New("invalid nested OCI index")
				}
				selected, err := visit(nested.Manifests, depth+1)
				if err != nil || selected.Digest != "" {
					return selected, err
				}
				continue
			}
			if expectedDigest != "" && d.Digest != expectedDigest {
				pinMismatch = true
				continue
			}
			if d.MediaType != "" && d.MediaType != MediaTypeOCIManifest && d.MediaType != MediaTypeDockerManifestV2 {
				continue
			}
			if _, err := blobPath(d); err != nil {
				return descriptor{}, err
			}
			if d.Platform != nil {
				return d, nil
			}
			if fallback.Digest == "" {
				fallback = d
			}
		}
		return fallback, nil
	}
	d, err := visit(root, 1)
	if err == nil && d.Digest == "" {
		if pinMismatch {
			return descriptor{}, types.NewError(types.ErrCodeInvalidInput, "import.digest", "", nil)
		}
		return descriptor{}, types.NewError(types.ErrCodeIncompatible, "import.platform", "", nil)
	}
	return d, err
}
