package erofs

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/woxQAQ/silo/internal/fsutil"
)

const (
	LayeredEROFSLayout  = "layered-erofs-v1"
	MaxImageDataDevices = 16

	// Changing the supported tar subset, flags, root policy or block mapping
	// requires a new profile. Exact tool versions also participate in the key.
	layerProfileVersion      = "erofs-native-rebuild-v2"
	layerProfilePathMode     = "unix-paths"
	layerProfileTarMode      = "tar=f"
	layerProfileWhiteoutMode = "aufs"
	layerProfileBlockSize    = "4096"
	layerProfileExtOpt       = "noinline_data"
	layerProfileWorkers      = "workers=1"
	layerProfileUUIDMode     = "uuid=diff_id"
	layerProfileMkfsTime     = "mkfs-time=0"
	layerProfileMtimeMode    = "mtime=preserve"
	layerProfileRootPolicy   = "root=0:0:0777:0"
	layerProfileParentsMode  = "explicit-parents"
	layerProfileHardlinkMode = "backward-regular-hardlinks"
	layerProfileOvlfsStrip   = "ovlfs-strip=1"
)

func buildLayerProfile() string {
	return strings.Join([]string{
		layerProfileVersion,
		layerProfilePathMode,
		layerProfileTarMode,
		layerProfileWhiteoutMode,
		layerProfileBlockSize,
		layerProfileExtOpt,
		layerProfileWorkers,
		layerProfileUUIDMode,
		layerProfileMkfsTime,
		layerProfileMtimeMode,
		layerProfileRootPolicy,
		layerProfileParentsMode,
		layerProfileHardlinkMode,
		layerProfileOvlfsStrip,
	}, ";")
}

// ImageArtifact paths are relative to the engine state directory. DeviceID is
// zero for fsmeta and 1-based for device_table slots, in OCI bottom-to-top order.
// CacheSHA256 authenticates the data device's adjacent layer.json receipt.
type ImageArtifact struct {
	Role        string `json:"role"`
	Path        string `json:"path"`
	SHA256      string `json:"sha256"`
	DiffID      string `json:"diff_id,omitempty"`
	DeviceID    int    `json:"device_id"`
	GuestPath   string `json:"guest_path"`
	Serial      string `json:"serial"`
	CacheSHA256 string `json:"cache_sha256,omitempty"`
}

func ImageBuilder(tools map[string]string) string {
	profile := buildLayerProfile()
	if tools["go-erofs"] != "" {
		profile = sharedLayerProfile + "\n" + tools["go-erofs"]
	}
	sum := sha256.Sum256([]byte(profile + "\n" + tools["mkfs.erofs"] + "\n" + tools["fsck.erofs"]))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func LayerRelativePath(builder, diff string) string {
	return filepath.Join("layer-cache", builder[7:], diff[7:], "layer.erofs")
}

func layerUUID(diff string) string {
	s := diff[7:39]
	return s[:8] + "-" + s[8:12] + "-" + s[12:16] + "-" + s[16:20] + "-" + s[20:]
}

func DataArtifact(identity LayerArtifactIdentity, index int) ImageArtifact {
	builder, diff := identity.Builder, identity.DiffID
	return ImageArtifact{
		Role:        "layer",
		Path:        LayerRelativePath(builder, diff),
		SHA256:      identity.SHA256,
		DiffID:      diff,
		DeviceID:    index + 1,
		GuestPath:   fmt.Sprintf("/sandbox/ro/data-%04d.erofs", index),
		Serial:      fmt.Sprintf("sandbox-data-%04d", index),
		CacheSHA256: identity.CacheSHA256,
	}
}

func (m ImageManifest) validLayeredLayout() bool {
	if m.Format != 2 || m.Layout != LayeredEROFSLayout || m.Architecture != runtime.GOARCH {
		return false
	}
	if len(m.DiffIDs) < 1 || len(m.DiffIDs) > MaxImageDataDevices {
		return false
	}
	return len(m.Layers) == len(m.DiffIDs) && len(m.Artifacts) == len(m.DiffIDs)+1
}

func (m ImageManifest) validLayeredTools() bool {
	if _, err := SHAName(m.Builder); err != nil || m.Builder != ImageBuilder(m.Tools) {
		return false
	}
	if goEROFS := m.Tools["go-erofs"]; goEROFS != "" && goEROFS != sharedEROFSVersion {
		return false
	}
	if !supportedEROFSVersion(m.Tools["mkfs.erofs"]) || !supportedEROFSVersion(m.Tools["fsck.erofs"]) {
		return false
	}
	return erofsVersion.FindString(m.Tools["mkfs.erofs"]) == erofsVersion.FindString(m.Tools["fsck.erofs"])
}

func (m ImageManifest) validateLayered() error {
	bad := func() error {
		return errors.New("invalid layered EROFS materialization identity/order")
	}
	if !m.validLayeredLayout() {
		return bad()
	}
	name, err := SHAName(m.Digest)
	if err != nil {
		return bad()
	}
	if !m.validLayeredTools() {
		return bad()
	}
	if len(m.Files) != 3 {
		return bad()
	}
	for _, file := range []string{"kernel", "initramfs", "fsmeta.erofs"} {
		if _, err = SHAName(m.Files[file]); err != nil {
			return bad()
		}
	}
	meta := ImageArtifact{
		Role:      "fsmeta",
		Path:      filepath.Join("images", name, "fsmeta.erofs"),
		SHA256:    m.Files["fsmeta.erofs"],
		GuestPath: "/sandbox/ro/fsmeta.erofs",
		Serial:    "sandbox-root",
	}
	if m.Artifacts[0] != meta {
		return bad()
	}
	for i, diff := range m.DiffIDs {
		a := m.Artifacts[i+1]
		for _, value := range []string{diff, m.Layers[i], a.SHA256, a.CacheSHA256} {
			if _, err = SHAName(value); err != nil {
				return bad()
			}
		}
		if a != DataArtifact(LayerArtifactIdentity{
			Builder:     m.Builder,
			DiffID:      diff,
			SHA256:      a.SHA256,
			CacheSHA256: a.CacheSHA256,
		}, i) {
			return bad()
		}
	}
	return nil
}

func (m ImageManifest) verifyLayered(dir, want string) error {
	if m.Digest != want {
		return errors.New("image digest mismatch")
	}
	if err := m.validateLayered(); err != nil {
		return err
	}
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || filepath.Base(dir) != m.Digest[7:] ||
		filepath.Base(filepath.Dir(dir)) != "images" {
		return errors.New("image directory does not match manifest")
	}
	for _, p := range []string{filepath.Dir(dir), dir} {
		st, err := os.Lstat(p)
		if err != nil {
			return err
		}
		if !st.IsDir() {
			return errors.New("image directory traverses a symlink or nondirectory")
		}
	}
	return m.VerifyLayeredArtifacts(filepath.Dir(filepath.Dir(dir)), dir)
}

func (m ImageManifest) VerifyLayeredArtifacts(state, imageDir string) error {
	if err := m.validateLayered(); err != nil {
		return err
	}
	for rel, hash := range m.Files {
		if err := verifyImmutable(imageDir, rel, hash); err != nil {
			return err
		}
	}
	var layers []string
	verified := map[string]ImageArtifact{}
	for _, a := range m.Artifacts[1:] {
		if previous, ok := verified[a.DiffID]; ok {
			if previous.SHA256 != a.SHA256 || previous.CacheSHA256 != a.CacheSHA256 {
				return errors.New("repeated layer cache identity mismatch")
			}
		} else {
			if err := verifyImmutable(
				state,
				filepath.Join(filepath.Dir(a.Path), "layer.json"),
				a.CacheSHA256,
			); err != nil {
				return err
			}
			cached, err := loadLayerCache(state, m.Builder, a.DiffID)
			if err != nil {
				return err
			}
			if cached.SHA256 != a.SHA256 || (cached.Profile == sharedLayerProfile) != m.SharedLayered() {
				return errors.New("layer cache receipt mismatch")
			}
			verified[a.DiffID] = a
		}
		layers = append(layers, filepath.Join(state, a.Path))
	}
	return verifyImageDeviceTable(filepath.Join(imageDir, "fsmeta.erofs"), layers, m.DiffIDs, m.SharedLayered())
}

func validRelativeArtifactPath(rel string) bool {
	if filepath.IsAbs(rel) || rel == "." || filepath.Clean(rel) != rel {
		return false
	}
	return !strings.HasPrefix(rel, "../") && !strings.Contains(rel, "\\")
}

// Refuse symlink components and writable artifacts, not only a final symlink.
// The daemon owns the private state directory and serializes all mutations.
func verifyImmutable(root, rel, want string) error {
	if !validRelativeArtifactPath(rel) {
		return errors.New("invalid immutable artifact path")
	}
	file := root
	parts := strings.Split(rel, string(filepath.Separator))
	for i, p := range parts {
		file = filepath.Join(file, p)
		st, err := os.Lstat(file)
		if err != nil {
			return err
		}
		if i < len(parts)-1 {
			if !st.IsDir() {
				return errors.New("artifact traverses non-directory")
			}
		} else if !st.Mode().IsRegular() || st.Mode().Perm()&0o222 != 0 || st.Size() == 0 {
			return errors.New("artifact must be nonempty, regular and readonly")
		}
	}
	got, err := fsutil.DigestFile(file)
	if err == nil && got != want {
		err = fmt.Errorf("immutable artifact checksum mismatch: %s", rel)
	}
	return err
}

// This is a bounded format reader, never an EROFS writer. Native mkfs owns all
// inodes, xattrs and chunk indexes; native fsck checks them before publication.
func erofsSuper(file string) ([]byte, int64, error) {
	if err := fsutil.Regular(file); err != nil {
		return nil, 0, err
	}
	f, err := os.Open(file)
	if err != nil {
		return nil, 0, err
	}
	defer func() {
		_ = f.Close()
	}()
	st, err := f.Stat()
	if err != nil {
		return nil, 0, err
	}
	sb := make([]byte, 128)
	if _, err = f.ReadAt(sb, 1024); err != nil {
		return nil, 0, err
	}
	if binary.LittleEndian.Uint32(sb) != 0xe0f5e1e2 || sb[12] != 12 || sb[13] != 0 || st.Size()%4096 != 0 {
		return nil, 0, errors.New("unsupported EROFS superblock")
	}
	return sb, st.Size(), nil
}

func verifyDeviceTable(meta string, layers, diffs []string) error {
	return verifyImageDeviceTable(meta, layers, diffs, false)
}

func verifyImageDeviceTable(meta string, layers, diffs []string, shared bool) error {
	sb, size, err := erofsSuper(meta)
	if err != nil {
		return err
	}
	bad := func() error {
		return errors.New("EROFS device_table/order/block identity mismatch")
	}
	// The materializer never emits 48-bit, compressed or alternate-block layouts.
	features := binary.LittleEndian.Uint32(sb[80:])
	if features&0x8 == 0 || features & ^uint32(0xc) != 0 || int(binary.LittleEndian.Uint16(sb[86:])) != len(layers) ||
		binary.LittleEndian.Uint64(sb[16:]) <= 1 {
		return bad()
	}
	offset := int64(binary.LittleEndian.Uint16(sb[88:])) * 128
	if offset < 1152 || offset+int64(len(layers))*128 > size {
		return bad()
	}
	f, err := os.Open(meta)
	if err != nil {
		return err
	}
	defer func() {
		_ = f.Close()
	}()
	mapped := uint64(size / 4096)
	for i, layer := range layers {
		lsb, layerSize, x := erofsSuper(layer)
		if x != nil {
			return x
		}
		if binary.LittleEndian.Uint16(lsb[86:]) != 0 || binary.LittleEndian.Uint32(lsb[80:]) != 0 ||
			uint64(binary.LittleEndian.Uint32(lsb[36:])) != uint64(layerSize/4096) ||
			hex.EncodeToString(lsb[48:64]) != diffs[i][7:39] {
			return fmt.Errorf("EROFS layer block identity mismatch: layer=%d diff=%s", i, diffs[i])
		}
		var slot [128]byte
		if _, err = f.ReadAt(slot[:], offset+int64(i)*128); err != nil {
			return err
		}
		wantTag := make([]byte, 64)
		wantMapped := mapped
		if shared {
			// go-erofs emits explicit device IDs, zero UUID/tags and no
			// concatenated-address mapping. The catalog binds device identity.
			wantMapped = 0
			if !bytes.Equal(sb[48:64], make([]byte, 16)) {
				return bad()
			}
		} else {
			copy(wantTag, diffs[i][7:39])
		}
		if !bytes.Equal(slot[:64], wantTag) ||
			uint64(binary.LittleEndian.Uint32(slot[64:])) != uint64(layerSize/4096) ||
			uint64(binary.LittleEndian.Uint32(slot[68:])) != wantMapped ||
			!bytes.Equal(slot[72:], make([]byte, 56)) {
			return fmt.Errorf("EROFS device_table slot mismatch: slot=%d blocks=%d mapped=%d", i,
				layerSize/4096,
				mapped,
			)
		}
		mapped += uint64(layerSize / 4096)
	}
	if uint64(size/4096) != uint64(binary.LittleEndian.Uint32(sb[36:])) || mapped > 1<<32-1 {
		return bad()
	}
	return nil
}

func supportedLayerXattr(name string) bool {
	return strings.HasPrefix(name, "user.") && len(name) > len("user.") && !strings.HasPrefix(name, "user.overlay.") ||
		name == "security.capability" ||
		name == "system.posix_acl_access" ||
		name == "system.posix_acl_default"
}
