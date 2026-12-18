package types

import (
	"errors"
	"net/netip"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"unicode"
)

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
	name := r.Registry + "/" + r.Repository
	if r.Digest != "" {
		return name + "@" + r.Digest
	}
	return name + ":" + r.Tag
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
	return digestPattern.MatchString(s)
}

var (
	errImageRef       = errors.New("invalid OCI image reference")
	authorityPattern  = regexp.MustCompile(`^([A-Za-z0-9.-]+|\[[a-fA-F0-9:.]+\])(?::([1-9][0-9]{0,4}))?$`)
	digestPattern     = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
	tagPattern        = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$`)
	repositoryPattern = regexp.MustCompile(`^[a-z0-9]+(?:(?:/|[._]|__|-+)[a-z0-9]+)*$`)
)

func registryHost(raw string) (string, error) {
	parts := authorityPattern.FindStringSubmatch(raw)
	if parts == nil {
		return "", errImageRef
	}
	host, port := strings.ToLower(parts[1]), parts[2]
	if host[0] == '[' {
		ip, err := netip.ParseAddr(host[1 : len(host)-1])
		if err != nil || !ip.Is6() {
			return "", errImageRef
		}
		host = "[" + ip.String() + "]"
	} else if _, err := netip.ParseAddr(host); err != nil && ValidateExactHost(host) != nil {
		return "", errImageRef
	}
	if port != "" {
		if _, err := strconv.ParseUint(port, 10, 16); err != nil {
			return "", errImageRef
		}
		return host + ":" + port, nil
	}
	if host == "index.docker.io" || host == "registry-1.docker.io" {
		return DefaultOCIRegistry, nil
	}
	return host, nil
}

// ValidateRegistryPrefix checks a canonical registry authority with an optional
// repository prefix. Policy entries never acquire implicit Docker Hub defaults.
func ValidateRegistryPrefix(entry string) error {
	host, prefix, hasPath := strings.Cut(entry, "/")
	canonical, err := registryHost(host)
	if err != nil || canonical != host || (hasPath && !validRepository(host, prefix)) {
		return errors.New("invalid registry or repository prefix")
	}
	return nil
}

func validRepository(host, repo string) bool {
	return len(host)+1+len(repo) <= 255 && repositoryPattern.MatchString(repo)
}

// ParseImageRef validates and canonicalizes a remote OCI image reference
// ([host[:port]/]path[:tag][@sha256:...]).
func ParseImageRef(raw string) (ImageRef, error) {
	name, digest, pinned := strings.Cut(raw, "@")
	if pinned && !IsSHA256Digest(digest) {
		return ImageRef{}, errImageRef
	}
	// Never interpret a malformed local digest as a Docker Hub tag.
	if strings.HasPrefix(name, "sha256:") && !strings.Contains(name, "/") {
		return ImageRef{}, errImageRef
	}
	var tag string
	if i := strings.LastIndexByte(name, ':'); i > strings.LastIndexByte(name, '/') {
		name, tag = name[:i], name[i+1:]
		if !tagPattern.MatchString(tag) {
			return ImageRef{}, errImageRef
		}
	} else if !pinned {
		tag = DefaultOCITag
	}
	host, repo := DefaultOCIRegistry, name
	first, rest, slash := strings.Cut(name, "/")
	if slash && (strings.ContainsAny(first, ".:") || strings.EqualFold(first, "localhost")) {
		var err error
		host, err = registryHost(first)
		if err != nil {
			return ImageRef{}, err
		}
		repo = rest
	}
	if host == DefaultOCIRegistry && !strings.Contains(repo, "/") {
		repo = DefaultOCIRepositoryPrefix + "/" + repo
	}
	if !validRepository(host, repo) {
		return ImageRef{}, errImageRef
	}
	return ImageRef{
		Registry:   host,
		Repository: repo,
		Tag:        tag,
		Digest:     digest,
	}, nil
}

// ParseSandboxImageSource classifies a SandboxSource(kind=image) identifier as
// either a bare single-platform digest (sha256:<64-lower-hex>) or a normalized
// remote OCI reference. Host filesystem paths and malformed strings are rejected.
func ParseSandboxImageSource(raw string) (ParsedSandboxImageSource, error) {
	if IsSHA256Digest(raw) {
		return ParsedSandboxImageSource{
			Kind:   SandboxImageSourceDigest,
			Digest: raw,
		}, nil
	}
	ref, err := ParseImageRef(raw)
	if err != nil {
		return ParsedSandboxImageSource{}, err
	}
	return ParsedSandboxImageSource{
		Kind: SandboxImageSourceRef,
		Ref:  ref,
	}, nil
}

// ParseImportSource classifies an ImportImageRequest.Reference as either a clean
// absolute host filesystem path or a normalized remote OCI reference. Relative
// paths, schemes, bare digests, and traversal segments are rejected.
func ParseImportSource(raw string) (ParsedImportSource, error) {
	if filepath.IsAbs(raw) {
		if raw == "/" || filepath.Clean(raw) != raw || requireID(raw) != nil || strings.ContainsFunc(raw, unicode.IsControl) {
			return ParsedImportSource{}, errors.New("invalid local image path")
		}
		return ParsedImportSource{
			Kind: ImportSourcePath,
			Path: raw,
		}, nil
	}
	ref, err := ParseImageRef(raw)
	if err != nil {
		return ParsedImportSource{}, err
	}
	return ParsedImportSource{
		Kind: ImportSourceRef,
		Ref:  ref,
	}, nil
}
