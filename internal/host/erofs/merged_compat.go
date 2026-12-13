package erofs

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"strings"

	ocidigest "github.com/opencontainers/go-digest"
	specs "github.com/opencontainers/image-spec/specs-go"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/woxQAQ/silo/internal/fsutil"
)

const (
	// This is self-contained OCI compatibility, not the shared fsmeta layout or
	// the historical, unversioned merged builder.
	MergedOCIEROFSLayout = "merged-oci-erofs-v1"
	mergedOCIProfile     = "umoci-native-merged-v3;unix-paths;raw-unpack;umask=077;host-tools;private-directory;4096;noinline_data;workers=1;uuid=manifest;mkfs-time=0;mtime=preserve;xattrs=native;boot=fsck-openroot"
)

func MergedOCIBuilder(tools map[string]string) string {
	var profile strings.Builder
	profile.WriteString(mergedOCIProfile)
	for _, tool := range []string{"umoci", "mkfs.erofs", "fsck.erofs"} {
		profile.WriteString("\n" + tool + "=" + tools[tool])
	}
	sum := sha256.Sum256([]byte(profile.String()))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func MergedOCITools(ctx context.Context, tools map[string]string) (map[string]string, error) {
	if os.Geteuid() != 0 {
		return nil, errors.New("OCI compatibility materializer requires effective UID 0 to preserve ownership")
	}
	for _, tool := range []string{"umoci"} {
		if _, err := exec.LookPath(tool); err != nil {
			return nil, fmt.Errorf("required OCI compatibility tool missing: %s", tool)
		}
		out, err := command(ctx, tool, "--version")
		if err != nil {
			return nil, err
		}
		tools[tool] = strings.TrimSpace(string(out))
	}
	if !supportedUmoci(tools["umoci"]) {
		return nil, errors.New("OCI compatibility materializer requires umoci 0.6.0")
	}
	return tools, nil
}

func supportedUmoci(version string) bool {
	return strings.HasPrefix(version, "umoci version 0.6.0\n") || version == "umoci version 0.6.0"
}

// Security/resource/digest validation is shared with native layered preflight.
// Only restrictions imposed by independently converting each tar are relaxed.
//
//nolint:staticcheck // Validate both legacy tar headers and the deprecated xattr map accepted by archive/tar.
func validateMergedOCIEntry(h *tar.Header) error {
	bad := func(reason string) error {
		return fmt.Errorf("unsupported OCI compatibility entry %q: %s", h.Name, reason)
	}
	if path.Clean(h.Name) == "." && h.Typeflag != tar.TypeDir {
		return errors.New("OCI root entry must be a directory")
	}
	if !validTarMetadataRange(h) {
		return bad("metadata outside supported range")
	}
	if h.Typeflag == tar.TypeSymlink && h.Mode != 0o777 {
		return bad("Linux symlinks require mode 0777")
	}
	if h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeRegA && h.Size != 0 {
		return errors.New("OCI nonregular entry has data")
	}
	if base := path.Base(path.Clean(h.Name)); strings.HasPrefix(base, ".wh.") && base != ".wh..wh..opq" {
		if victim := strings.TrimPrefix(base, ".wh."); victim == "" || victim == "." || victim == ".." {
			return errors.New("invalid OCI whiteout target")
		}
	}
	for key := range h.PAXRecords {
		if after, ok := strings.CutPrefix(key, "SCHILY.xattr."); ok {
			if !supportedLayerXattr(after) {
				return bad("unsupported xattr namespace")
			}
			continue
		}
		switch key {
		case "path",
			"linkpath",
			"size",
			"uid",
			"gid",
			"uname",
			"gname",
			"mtime":
		default:
			return bad("unsupported PAX attribute " + key)
		}
	}
	for key := range h.Xattrs {
		if !supportedLayerXattr(key) {
			return bad("unsupported xattr namespace")
		}
	}
	return nil
}

func validTarMetadataRange(h *tar.Header) bool {
	if h.Uid < 0 || uint64(h.Uid) >= 1<<32-1 {
		return false
	}
	if h.Gid < 0 || uint64(h.Gid) >= 1<<32-1 {
		return false
	}
	if h.Mode < 0 || h.Mode & ^int64(0o7777) != 0 {
		return false
	}
	return h.ModTime.Unix() >= 0
}

func (m ImageManifest) validMergedOCILayout() bool {
	if m.Format != 3 || m.Layout != MergedOCIEROFSLayout || m.Architecture != runtime.GOARCH {
		return false
	}
	if len(m.Artifacts) != 0 || len(m.Files) != 3 {
		return false
	}
	return len(m.DiffIDs) > 0 && len(m.DiffIDs) <= MaxImageDataDevices && len(m.Layers) == len(m.DiffIDs)
}

func (m ImageManifest) validMergedOCITools() bool {
	if _, err := SHAName(m.Builder); err != nil || m.Builder != MergedOCIBuilder(m.Tools) {
		return false
	}
	if !supportedUmoci(m.Tools["umoci"]) || !supportedEROFSVersion(m.Tools["mkfs.erofs"]) || !supportedEROFSVersion(m.Tools["fsck.erofs"]) {
		return false
	}
	return erofsVersion.FindString(m.Tools["mkfs.erofs"]) == erofsVersion.FindString(m.Tools["fsck.erofs"])
}

func (m ImageManifest) validateMergedOCI() error {
	bad := func() error {
		return errors.New("invalid OCI merged EROFS materialization identity")
	}
	if !m.validMergedOCILayout() {
		return bad()
	}
	if _, err := SHAName(m.Digest); err != nil {
		return bad()
	}
	if !m.validMergedOCITools() {
		return bad()
	}
	for _, name := range []string{"kernel", "initramfs", "root.erofs"} {
		if _, err := SHAName(m.Files[name]); err != nil {
			return bad()
		}
	}
	for i, diff := range m.DiffIDs {
		if _, err := SHAName(diff); err != nil {
			return bad()
		}
		if _, err := SHAName(m.Layers[i]); err != nil {
			return bad()
		}
	}
	return nil
}

func (m ImageManifest) verifyMergedOCI(dir, want string) error {
	if m.Digest != want {
		return errors.New("image digest mismatch")
	}
	if err := m.validateMergedOCI(); err != nil {
		return err
	}
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || filepath.Base(dir) != m.Digest[7:] ||
		filepath.Base(filepath.Dir(dir)) != "images" {
		return errors.New("image directory does not match manifest")
	}
	for _, parent := range []string{filepath.Dir(dir), dir} {
		st, err := os.Lstat(parent)
		if err != nil {
			return err
		}
		if !st.IsDir() {
			return errors.New("image directory traverses a symlink or nondirectory")
		}
	}
	return m.VerifyMergedOCIArtifacts(dir)
}

func (m ImageManifest) VerifyMergedOCIArtifacts(dir string) error {
	if err := m.validateMergedOCI(); err != nil {
		return err
	}
	for rel, hash := range m.Files {
		if err := verifyImmutable(dir, rel, hash); err != nil {
			return err
		}
	}
	sb, size, err := erofsSuper(filepath.Join(dir, "root.erofs"))
	if err != nil {
		return err
	}
	if binary.LittleEndian.Uint16(sb[86:]) != 0 || binary.LittleEndian.Uint32(sb[80:]) != 0 ||
		uint64(binary.LittleEndian.Uint32(sb[36:])) != uint64(size/4096) ||
		hex.EncodeToString(sb[48:64]) != m.Digest[7:39] {
		return errors.New("invalid self-contained OCI merged EROFS superblock")
	}
	return nil
}

func materializeMergedOCI(ctx context.Context, input, out, digest string) (err error) {
	// Construct a minimal trusted index. No source index tags, URLs, annotations
	// or runtime configuration can select a different image for unpacking.
	if err := fsutil.WriteJSON(filepath.Join(input, "oci-layout"), v1.ImageLayout{
		Version: "1.0.0",
	}); err != nil {
		return err
	}
	n, _ := SHAName(digest)
	st, err := os.Stat(filepath.Join(input, "blobs", "sha256", n))
	if err != nil {
		return err
	}
	index := v1.Index{
		Versioned: specs.Versioned{
			SchemaVersion: 2,
		},
		Manifests: []v1.Descriptor{
			{
				MediaType: v1.MediaTypeImageManifest,
				Digest:    ocidigest.Digest(digest),
				Size:      st.Size(),
				Annotations: map[string]string{
					v1.AnnotationRefName: "compat",
				},
			},
		},
	}
	if err = fsutil.WriteJSON(filepath.Join(input, "index.json"), index); err != nil {
		return err
	}
	stage, err := os.MkdirTemp(out, ".unpack-")
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, os.RemoveAll(stage))
	}()
	root := filepath.Join(stage, "root")
	umoci, err := exec.LookPath("umoci")
	if err != nil {
		return err
	}
	umoci, err = filepath.EvalSymlinks(umoci)
	if err != nil {
		return err
	}
	// Set the child umask without changing the daemon's process-wide umask.
	if err = RunImageTool(ctx, out, "sh", "-euc", `umask 077; exec "$@"`, "image-unpack",
		umoci, "raw", "unpack", "--image", input+":compat", root); err != nil {
		return err
	}
	if err = RunImageTool(ctx, out, "mkfs.erofs", "--quiet", "--workers=1", "-b4096",
		"-E", "noinline_data", "-T0", "--mkfs-time", "--preserve-mtime", "-U",
		layerUUID(digest), filepath.Join(out, "root.erofs"), root); err != nil {
		return err
	}
	if err = os.RemoveAll(stage); err != nil {
		return err
	}
	return extractImageBoot(ctx, out, nil, filepath.Join(out, "root.erofs"))
}
