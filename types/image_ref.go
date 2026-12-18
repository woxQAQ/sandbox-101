package types

// Canonical defaults applied when normalizing remote OCI image references.
const (
	DefaultOCIRegistry         = "docker.io"
	DefaultOCIRepositoryPrefix = "library"
	DefaultOCITag              = "latest"
)

// ImageRef is a canonicalized remote OCI image reference of the form
// registry/repository[:tag][@sha256:...].
//
// Normalization rules enforced by ParseImageRef:
//   - Legacy Docker Hub aliases (index.docker.io, registry-1.docker.io)
//     canonicalize to DefaultOCIRegistry.
//   - References without an explicit registry host default to DefaultOCIRegistry,
//     and single-segment repositories under DefaultOCIRegistry expand to
//     library/<name>.
//   - References carrying neither a tag nor a digest default to DefaultOCITag.
//   - Schemes (://), userinfo, queries (?), fragments (#), backslashes,
//     whitespace, control characters, host filesystem paths, "."/".." path
//     segments, and bare sha256:... digests are rejected.
type ImageRef struct {
	Registry   string
	Repository string
	Tag        string
	Digest     string
}

// Canonical returns the normalized reference string used as the local OCI
// reference index key and singleflight coalescing key. Digest-pinned references
// format as registry/repository@sha256:...; tag references format as
// registry/repository:tag.
func (r ImageRef) Canonical() string {
	panic("unimplemented")
}

// String returns r.Canonical().
func (r ImageRef) String() string {
	return r.Canonical()
}

// SandboxImageSourceKind distinguishes a bare single-platform digest from a
// remote OCI reference in SandboxSource(kind=image).
type SandboxImageSourceKind string

const (
	SandboxImageSourceDigest SandboxImageSourceKind = "digest"
	SandboxImageSourceRef    SandboxImageSourceKind = "ref"
)

// ParsedSandboxImageSource is the classified form of SandboxSource.ID when
// SandboxSource.Kind is SandboxSourceImage.
type ParsedSandboxImageSource struct {
	Kind   SandboxImageSourceKind
	Digest string
	Ref    ImageRef
}

// ImportSourceKind distinguishes a local host filesystem path from a remote
// OCI reference in ImportImageRequest.Reference.
type ImportSourceKind string

const (
	ImportSourcePath ImportSourceKind = "path"
	ImportSourceRef  ImportSourceKind = "ref"
)

// ParsedImportSource is the classified form of ImportImageRequest.Reference.
type ParsedImportSource struct {
	Kind ImportSourceKind
	Path string
	Ref  ImageRef
}

// IsSHA256Digest reports whether s is strictly of the form sha256:<64-lower-hex>.
func IsSHA256Digest(s string) bool {
	panic("unimplemented")
}

// ParseImageRef validates and canonicalizes a remote OCI image reference
// ([host[:port]/]path[:tag][@sha256:...]).
func ParseImageRef(raw string) (ImageRef, error) {
	panic("unimplemented")
}

// ParseSandboxImageSource classifies a SandboxSource(kind=image) identifier as
// either a bare single-platform digest (sha256:<64-lower-hex>) or a normalized
// remote OCI reference. Host filesystem paths and malformed strings are rejected.
func ParseSandboxImageSource(raw string) (ParsedSandboxImageSource, error) {
	panic("unimplemented")
}

// ParseImportSource classifies an ImportImageRequest.Reference as either a clean
// absolute host filesystem path or a normalized remote OCI reference. Relative
// paths, schemes, bare digests, and traversal segments are rejected.
func ParseImportSource(raw string) (ParsedImportSource, error) {
	panic("unimplemented")
}
