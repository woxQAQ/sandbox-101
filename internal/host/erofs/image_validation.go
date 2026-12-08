package erofs

import (
	"archive/tar"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	digest "github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/woxQAQ/silo/internal/fsutil"
)

type countedHash struct {
	h     hash.Hash
	bytes int64
}

func newSHA256() *countedHash {
	return &countedHash{
		h: sha256.New(),
	}
}

func (h *countedHash) Write(b []byte) (int, error) {
	n, e := h.h.Write(b)
	h.bytes += int64(n)
	return n, e
}

func SHAName(s string) (string, error) {
	d, err := digest.Parse(s)
	if err != nil || d.Algorithm() != digest.SHA256 {
		return "", errors.New("only canonical sha256 OCI descriptors accepted")
	}
	return d.Encoded(), nil
}

func ReadBlobJSON(file, want string, v any) error {
	f, e := os.Open(file)
	if e != nil {
		return e
	}
	defer func() {
		_ = f.Close()
	}()
	b, e := io.ReadAll(io.LimitReader(f, (16<<20)+1))
	if e != nil {
		return e
	}
	if len(b) > 16<<20 {
		return errors.New("OCI metadata exceeds 16 MiB")
	}
	sum := sha256.Sum256(b)
	if "sha256:"+hex.EncodeToString(sum[:]) != want {
		return errors.New("OCI metadata checksum mismatch")
	}
	return json.Unmarshal(b, v)
}

func Blob(root, digest string) (string, error) {
	n, e := SHAName(digest)
	if e != nil {
		return "", e
	}
	p := filepath.Join(root, "blobs", "sha256", n)
	if e = fsutil.Regular(p); e != nil {
		return "", e
	}
	hash, e := fsutil.DigestFile(p)
	if e != nil {
		return "", e
	}
	if hash != digest {
		return "", errors.New("OCI blob checksum mismatch")
	}
	return p, nil
}

func tarPath(s string) error {
	if before, ok := strings.CutSuffix(s, "/"); ok {
		s = before
	}
	if s == "" || strings.HasPrefix(s, "/") {
		return errors.New("unsafe OCI tar path")
	}
	for part := range strings.SplitSeq(s, "/") {
		if part == "" || part == ".." {
			return errors.New("unsafe OCI tar path")
		}
	}
	return nil
}

// LayerInput identifies the compressed file and its expected uncompressed digest.
// MediaType selects decompression; DiffID authenticates the complete tar stream.
type LayerInput struct {
	Path      string
	MediaType string
	DiffID    string
}

// LayerLimits bounds the complete uncompressed stream and its tar entry count.
type LayerLimits struct {
	MaxBytes int64
	MaxFiles int64
}

// ValidateLayer applies the same OCI preflight to both materializers.
func ValidateLayer(input LayerInput, limits LayerLimits) (int64, int64, error) {
	file, media, diffID := input.Path, input.MediaType, input.DiffID
	maxBytes, maxFiles := limits.MaxBytes, limits.MaxFiles
	f, err := os.Open(file)
	if err != nil {
		return 0, 0, err
	}
	defer func() {
		_ = f.Close()
	}()
	var stream io.Reader = f
	switch media {
	case v1.MediaTypeImageLayerGzip,
		"application/vnd.docker.image.rootfs.diff.tar.gzip":
		g, e := gzip.NewReader(f)
		if e != nil {
			return 0, 0, e
		}
		defer func() {
			_ = g.Close()
		}()
		stream = g
	case v1.MediaTypeImageLayer:
	default:
		return 0, 0, fmt.Errorf("only uncompressed/gzip OCI layers supported, got %s", media)
	}
	// Validate the uncompressed digest and tar's complete stream (including padding).
	hash := newSHA256()
	limited := io.LimitReader(stream, maxBytes+1)
	tee := io.TeeReader(limited, hash)
	tr := tar.NewReader(tee)
	var size, count int64
	for {
		h, e := tr.Next()
		if e == io.EOF {
			break
		}
		if e != nil {
			return 0, 0, e
		}
		count++
		if count > maxFiles {
			return 0, 0, errors.New("OCI file count exceeds bound")
		}
		if e = validateLayerTarEntry(h, maxBytes, size); e != nil {
			return 0, 0, e
		}
		size += h.Size
		if _, e = io.Copy(io.Discard, tr); e != nil {
			return 0, 0, e
		}
	}
	rest, err := io.Copy(io.Discard, tee)
	if err != nil {
		return 0, 0, err
	}
	_ = rest
	if hash.bytes > maxBytes {
		return 0, 0, errors.New("OCI decompression bound exceeded")
	}
	if "sha256:"+hex.EncodeToString(hash.h.Sum(nil)) != diffID {
		return 0, 0, errors.New("OCI diff_id mismatch")
	}
	return hash.bytes, count, nil
}

func validateLayerTarEntry(h *tar.Header, maxBytes, size int64) error {
	if err := tarPath(h.Name); err != nil {
		return err
	}
	switch h.Typeflag {
	case tar.TypeReg, tar.TypeDir, tar.TypeSymlink:
	case tar.TypeLink:
		if err := tarPath(h.Linkname); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported OCI tar special file %q", h.Name)
	}
	if h.Size < 0 || h.Size > maxBytes-size {
		return errors.New("OCI expanded size exceeds bound")
	}
	if strings.HasPrefix(path.Base(h.Name), ".wh.") && (h.Typeflag != tar.TypeReg || h.Size != 0) {
		return errors.New("invalid whiteout marker")
	}
	return validateMergedOCIEntry(h)
}
