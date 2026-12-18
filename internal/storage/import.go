package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/woxQAQ/silo/types"
)

func (m *HostManager) ImportImage(ctx context.Context, req ImportImageRequest) (image ImageArtifact, err error) {
	if err := req.Validate(); err != nil {
		return image, types.NewError(types.ErrCodeInvalidInput, "import.source", "", err)
	}
	scratch, err := m.layout.NewStagingDir("unpack-")
	if err != nil {
		return image, err
	}
	defer func() {
		err = errors.Join(err, removeTree(scratch))
	}()
	src := unpackSource{
		Kind:           req.Kind,
		SourcePath:     req.SourcePath,
		TargetArch:     m.cfg.HostArch,
		ExpectedDigest: req.ExpectedDigest,
	}
	if req.Kind == ImageSourceRegistry {
		staged, err := m.stageRegistryImage(ctx, req, scratch)
		if err != nil {
			return image, err
		}
		src.Kind = ImageSourceLayout
		src.staged = true
		src.SourcePath = staged.LayoutDir
		src.ExpectedDigest = staged.ManifestDigest
		src.PreseededLayers = staged.PreseededLayers
	}
	out, err := m.cfg.Unpack.run(ctx, src, scratch)
	if err != nil {
		return image, err
	}
	if out.Arch != m.cfg.HostArch {
		return image, types.NewError(types.ErrCodeIncompatible, "import", "incompatible image architecture", nil)
	}
	if req.ExpectedDigest != "" && out.Digest != req.ExpectedDigest {
		return image, errors.New("image digest mismatch")
	}
	if len(out.Layers) == 0 || len(out.Layers) > MaxDataLayerDevices {
		return image, errors.New("invalid layer count")
	}
	if err := out.DefaultGuest.Validate(); err != nil {
		return image, err
	}
	dest, err := m.layout.ImageDir(out.Digest)
	if err != nil {
		return image, err
	}
	image = ImageArtifact{
		Digest:       out.Digest,
		Arch:         out.Arch,
		DefaultGuest: out.DefaultGuest,
	}
	stage, err := os.MkdirTemp(filepath.Dir(dest), ".image-")
	if err != nil {
		return image, err
	}
	defer func() {
		err = errors.Join(err, removeTree(stage))
	}()
	if err := image.stage(ctx, scratch, stage, relative(m.layout.DataDir, dest)); err != nil {
		return image, err
	}
	m.images.Lock()
	defer m.images.Unlock()
	commit := imageCommit{
		manager: m,
		scratch: scratch,
		stage:   stage,
		dest:    dest,
	}
	err = commit.publish(ctx, &image, out.Layers)
	return image, err
}

// Promote only fixed regular files, never a worker-owned directory. Each
// destination is a fresh inode owned by the daemon, even on a reflink mount.
func (image *ImageArtifact) stage(ctx context.Context, scratch, stage, rel string) error {
	image.Meta.RootEROFS = filepath.Join(rel, "root.erofs")
	image.Meta.KernelPath = filepath.Join(rel, "boot/vmlinux")
	image.Meta.InitramfsPath = filepath.Join(rel, "boot/initramfs")
	boot := filepath.Join(stage, "boot")
	if err := os.Mkdir(boot, 0o700); err != nil {
		return err
	}
	for _, name := range []string{"root.erofs", "boot/vmlinux", "boot/initramfs"} {
		dest := filepath.Join(stage, name)
		if _, err := cloneFile(ctx, filepath.Join(scratch, filepath.Base(name)), dest); err != nil {
			return err
		}
		size, err := sealRegular(dest)
		if err != nil {
			return err
		}
		image.SizeBytes += size
	}
	if err := syncDir(boot); err != nil {
		return err
	}
	return os.Chmod(stage, 0o500)
}

type imageCommit struct {
	manager *HostManager
	scratch string
	stage   string
	dest    string
}

func (c imageCommit) publish(ctx context.Context, image *ImageArtifact, layers []UnpackLayerOutput) (err error) {
	var added []string
	defer func() {
		// A failed directory sync may leave a visible, complete image. Never
		// unlink its devices, or devices shared with a previous import.
		if _, e := os.Lstat(c.dest); err != nil && errors.Is(e, os.ErrNotExist) {
			for _, p := range added {
				err = errors.Join(err, os.Remove(p))
			}
		}
	}()
	for _, layer := range layers {
		path, err := c.manager.layout.LayerPath(layer.DiffID)
		if err != nil {
			return err
		}
		src := filepath.Join(c.scratch, filepath.Base(path))
		created, err := installLayer(ctx, src, path)
		if err != nil {
			return err
		}
		if created {
			added = append(added, path)
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		meta := LayerMeta{
			Path:      relative(c.manager.layout.DataDir, path),
			DiffID:    layer.DiffID,
			SizeBytes: uint64(info.Size()),
		}
		image.Meta.Layers = append(image.Meta.Layers, meta)
		image.SizeBytes += meta.SizeBytes
	}
	if err := syncDir(c.manager.layout.LayersDir()); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := os.Lstat(c.dest); errors.Is(err, os.ErrNotExist) {
		return publish(c.stage, c.dest)
	} else if err != nil {
		return err
	}
	for _, name := range []string{"root.erofs", "boot/vmlinux", "boot/initramfs"} {
		path, err := c.manager.layout.ResolveSafe(filepath.Join("images", image.Digest, name))
		if err != nil {
			return err
		}
		if err := sameContent(ctx, filepath.Join(c.stage, name), path); err != nil {
			return err
		}
	}
	return nil
}

func installLayer(ctx context.Context, src, dest string) (bool, error) {
	if _, err := os.Lstat(dest); err == nil {
		return false, sameContent(ctx, src, dest)
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	temp := filepath.Join(filepath.Dir(src), "publish-"+filepath.Base(src))
	if _, err := cloneFile(ctx, src, temp); err != nil {
		return false, err
	}
	if _, err := sealRegular(temp); err != nil {
		return false, err
	}
	if err := os.Link(temp, dest); err != nil {
		return false, err
	}
	return true, nil
}

func sameContent(ctx context.Context, a, b string) error {
	first, err := fileHash(ctx, a)
	if err != nil {
		return err
	}
	second, err := fileHash(ctx, b)
	if err != nil {
		return err
	}
	if first != second {
		return errors.New("conflicting immutable storage content")
	}
	return nil
}
