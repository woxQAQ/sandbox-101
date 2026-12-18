package storage

import (
	"archive/tar"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/erofs/go-erofs"
)

func buildEROFS(dest string, populate func(*erofs.Writer) error) error {
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	w := erofs.Create(out, erofs.WithBlockSize(layerBlockSize), erofs.WithBuildTime(0, 0),
		erofs.WithNoInlineData(), erofs.WithTempDir(filepath.Dir(dest)))
	if err = populate(w); err != nil {
		// Close releases the unlinked spool. Disable output before finalizing a rejected layer.
		_ = out.Close()
		_ = w.Close()
	} else {
		err = errors.Join(w.Close(), out.Close())
	}
	if err != nil {
		_ = os.Remove(dest)
	}
	return err
}

func writeLayer(r io.Reader, dest string, entries *int) error {
	return buildEROFS(dest, func(w *erofs.Writer) error {
		tr := tar.NewReader(r)
		paths := layerPaths{
			".": 0,
		}
		for {
			h, err := tr.Next()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			if *entries <= 0 {
				return errors.New("layer entry budget exhausted")
			}
			*entries--
			if err := paths.add(w, h, tr, entries); err != nil {
				return fmt.Errorf("layer entry %q: %w", h.Name, err)
			}
		}
	})
}

// Zero marks an implicit parent. Its directory header may follow its children.
type layerPaths map[string]byte

func layerPath(name string) (string, error) {
	if name == "" || path.IsAbs(name) || len(name) >= 4096 || strings.ContainsAny(name, "\x00\\") {
		return "", fs.ErrInvalid
	}
	for part := range strings.SplitSeq(name, "/") {
		if part == ".." || len(part) > 255 {
			return "", fs.ErrInvalid
		}
	}
	return path.Clean(name), nil
}

func validateLayerHeader(h *tar.Header) error {
	// archive/tar expands holes on Read without consuming the caller's byte budget.
	for key := range h.PAXRecords {
		if strings.HasPrefix(key, "GNU.sparse.") || key == "SCHILY.realsize" {
			return errors.New("sparse layer entry")
		}
	}
	name, err := layerPath(h.Name)
	if err != nil {
		return err
	}
	if h.Uid < 0 || h.Uid > math.MaxUint32 || h.Gid < 0 || h.Gid > math.MaxUint32 {
		return errors.New("invalid layer ownership")
	}
	if h.Typeflag != tar.TypeDir && strings.HasSuffix(h.Name, "/") {
		return fs.ErrInvalid
	}
	if h.Typeflag != tar.TypeReg && h.Size != 0 {
		return errors.New("unexpected data on non-regular entry")
	}
	if target, ok := strings.CutPrefix(path.Base(name), ".wh."); ok {
		if target == "" || target == "." || target == ".." {
			return errors.New("invalid whiteout target")
		}
		if h.Typeflag != tar.TypeReg || h.Size != 0 {
			return errors.New("whiteout must be an empty file")
		}
	}
	h.Name = name
	return nil
}

func (paths layerPaths) add(w *erofs.Writer, h *tar.Header, tr io.Reader, entries *int) error {
	if err := validateLayerHeader(h); err != nil {
		return err
	}
	name := h.Name
	kind, exists := paths[name]
	if exists && (kind != 0 || h.Typeflag != tar.TypeDir) {
		return fs.ErrExist
	}
	for dir := path.Dir(name); dir != "."; dir = path.Dir(dir) {
		if parent, ok := paths[dir]; ok {
			if parent != 0 && parent != tar.TypeDir {
				return errors.New("non-directory layer parent")
			}
			break
		}
		if strings.HasPrefix(path.Base(dir), ".wh.") {
			return errors.New("whiteout used as directory")
		}
		// Parent directories synthesized by the writer also consume inodes.
		if *entries <= 0 {
			return errors.New("implicit directory budget exhausted")
		}
		*entries--
		paths[dir] = 0
	}
	if h.Typeflag == tar.TypeLink {
		target, err := layerPath(h.Linkname)
		if err != nil || paths[target] != tar.TypeReg || strings.HasSuffix(h.Linkname, "/") {
			return errors.New("invalid hard link target")
		}
		paths[name] = tar.TypeReg
		return w.Link(target, name)
	}
	paths[name] = h.Typeflag
	return writeLayerEntry(w, h, tr, exists)
}

func writeLayerEntry(w *erofs.Writer, h *tar.Header, tr io.Reader, implicit bool) error {
	name := h.Name
	mode := h.FileInfo().Mode()
	switch h.Typeflag {
	case tar.TypeReg:
		f, err := w.Create(name)
		if err != nil {
			return err
		}
		_, err = f.ReadFrom(tr)
		if err := errors.Join(err, f.Close()); err != nil {
			return err
		}
	case tar.TypeDir:
		if !implicit {
			if err := w.Mkdir(name, mode); err != nil {
				return err
			}
		}
	case tar.TypeSymlink:
		// OCI absolute targets (such as /etc/machine-id) name the guest
		// root. Encode them as bounded relative links even for offline readers.
		if path.IsAbs(h.Linkname) {
			target, err := layerPath(strings.TrimLeft(h.Linkname, "/"))
			if err != nil {
				return err
			}
			h.Linkname = strings.Repeat("../", strings.Count(name, "/")) + target
		}
		if !validLayerSymlink(name, h.Linkname) {
			return errors.New("invalid symlink target")
		}
		if err := w.Symlink(h.Linkname, name); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported tar type %q", h.Typeflag)
	}
	if err := w.Chmod(name, mode); err != nil {
		return err
	}
	if err := w.Chown(name, h.Uid, h.Gid); err != nil {
		return err
	}
	for key, value := range h.PAXRecords {
		attr, ok := strings.CutPrefix(key, "SCHILY.xattr.")
		if !ok {
			continue
		}
		if err := w.Setxattr(name, attr, value); err != nil {
			return err
		}
	}
	return w.Chtimes(name, h.AccessTime, h.ModTime)
}

func validLayerSymlink(name, target string) bool {
	if target == "" || path.IsAbs(target) || len(target) >= 4096 || strings.ContainsAny(target, "\x00\\") {
		return false
	}
	// Only leading parent steps have a known depth. A later component may itself be a symlink.
	depth := strings.Count(name, "/")
	for part := range strings.SplitSeq(target, "/") {
		switch part {
		case "", ".":
		case "..":
			if depth == 0 {
				return false
			}
			depth--
		default:
			if len(part) > 255 {
				return false
			}
			depth = 0
		}
	}
	return true
}

const layerBlockSize = 4096

// CopyFrom's native image path only registers pre-existing extra devices.
// A standalone layer is itself the device backing its regular file ranges.
type layerDevice struct {
	fs.FS

	blocks uint64
}

func (d layerDevice) DeviceBlocks() uint64 {
	return d.blocks
}

func (d layerDevice) ReadLink(name string) (string, error) {
	return fs.ReadLink(d.FS, name)
}

// CopyFrom applies whiteouts as encountered. Process them before siblings
// so opaque directories retain same-layer entries such as .config.
func (d layerDevice) ReadDir(name string) ([]fs.DirEntry, error) {
	entries, err := fs.ReadDir(d.FS, name)
	if err != nil {
		return nil, err
	}
	n := 0
	for i, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".wh.") {
			entries[n], entries[i] = entry, entries[n]
			n++
		}
	}
	return entries, nil
}

func mergeLayers(dir string, layers []UnpackLayerOutput) error {
	if len(layers) == 0 || len(layers) > MaxDataLayerDevices {
		return errors.New("invalid EROFS device count")
	}
	// CopyFrom allocates device IDs in layer order. Keep those same files open for boot reads.
	devices := make([]io.ReaderAt, 0, len(layers))
	sources := make([]layerDevice, 0, len(layers))
	for _, layer := range layers {
		name := layer.TempPath
		if !filepath.IsLocal(name) || filepath.Base(name) != name || name == "." {
			return errors.New("invalid layer basename")
		}
		f, err := regular(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		defer func() {
			_ = f.Close()
		}()
		info, err := f.Stat()
		if err != nil {
			return err
		}
		image, err := erofs.Open(f)
		if err != nil {
			return err
		}
		devices = append(devices, f)
		sources = append(sources, layerDevice{
			FS:     image,
			blocks: uint64(info.Size() / layerBlockSize),
		})
	}
	root := filepath.Join(dir, "root.erofs")
	err := buildEROFS(root, func(w *erofs.Writer) error {
		for _, src := range sources {
			if err := w.CopyFrom(src, erofs.MetadataOnly(), erofs.Merge()); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	return extractBoot(dir, root, devices)
}

func extractBoot(dir, root string, devices []io.ReaderAt) error {
	f, err := regular(root)
	if err != nil {
		return err
	}
	defer func() {
		_ = f.Close()
	}()
	image, err := erofs.Open(f, erofs.WithExtraDevices(devices...))
	if err != nil {
		return err
	}
	boot, err := fs.Lstat(image, "boot")
	if err != nil {
		return err
	}
	if !boot.IsDir() {
		return errors.New("boot must be a directory")
	}
	for _, name := range []string{"vmlinux", "initramfs"} {
		if err := copyBootFile(image, "boot/"+name, filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	return nil
}

func copyBootFile(image fs.FS, name, dest string) error {
	info, err := fs.Lstat(image, name)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s must be a regular file", name)
	}
	src, err := image.Open(name)
	if err != nil {
		return err
	}
	defer func() {
		_ = src.Close()
	}()
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = io.CopyN(out, src, info.Size())
	return errors.Join(err, out.Close())
}
