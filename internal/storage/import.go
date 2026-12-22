package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

var imageFiles = [...]string{"root.erofs", "boot/vmlinux", "boot/initramfs"}

type fileContent struct {
	dest string
	hash string
}

// A receipt lives only while imports of the same content overlap. A newly
// appeared file is trusted only if a sibling published that exact inode.
type publication struct {
	users     int       // guarded by pendingMu
	installed fileStamp // guarded by images
}

type fileStamp struct {
	dev     uint64
	ino     uint64
	changed unix.Timespec
}

func stamp(path string) (fileStamp, error) {
	if err := noLinks(path); err != nil {
		return fileStamp{}, err
	}
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return fileStamp{}, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&0o777 != 0o400 {
		return fileStamp{}, errors.New("expected sealed regular file")
	}
	return fileStamp{
		dev:     uint64(st.Dev),
		ino:     st.Ino,
		changed: st.Ctim,
	}, nil
}

type stagedFile struct {
	src      string
	content  fileContent
	private  fileStamp
	existing fileStamp
	pending  *publication
}

func (s *stagedImage) prepare(ctx context.Context, layers []unpackLayerOutput) error {
	layout := s.manager.layout
	meta := &s.artifact.Meta
	rel := relative(layout.DataDir, s.dest)
	meta.RootEROFS = filepath.Join(rel, "root.erofs")
	meta.KernelPath = filepath.Join(rel, "boot/vmlinux")
	meta.InitramfsPath = filepath.Join(rel, "boot/initramfs")
	boot := filepath.Join(s.stage, "boot")
	if err := os.Mkdir(boot, 0o700); err != nil {
		return err
	}
	for _, name := range imageFiles {
		if _, err := s.prepareFile(ctx, filepath.Join(s.stage, name), filepath.Join(s.dest, name)); err != nil {
			return err
		}
	}
	if err := syncDir(boot); err != nil {
		return err
	}
	if err := os.Chmod(s.stage, 0o500); err != nil {
		return err
	}
	if err := syncDir(s.stage); err != nil {
		return err
	}
	for _, layer := range layers {
		path, err := layout.LayerPath(layer.DiffID)
		if err != nil {
			return err
		}
		temp := filepath.Join(s.scratch, "publish-"+filepath.Base(path))
		size, err := s.prepareFile(ctx, temp, path)
		if err != nil {
			return err
		}
		meta.Layers = append(meta.Layers, LayerMeta{
			Path:      relative(layout.DataDir, path),
			DiffID:    layer.DiffID,
			SizeBytes: size,
		})
	}
	return ctx.Err()
}

// Clone even cache hits. Collection can remove the original before Commit.
func (s *stagedImage) prepareFile(ctx context.Context, temp, dest string) (uint64, error) {
	if _, err := cloneFile(ctx, filepath.Join(s.scratch, filepath.Base(dest)), temp); err != nil {
		return 0, err
	}
	size, err := sealRegular(temp)
	if err != nil {
		return 0, err
	}
	private, err := stamp(temp)
	if err != nil {
		return 0, err
	}
	hash, err := fileHash(ctx, temp)
	if err != nil {
		return 0, err
	}
	content := fileContent{
		dest: dest,
		hash: hash,
	}
	m := s.manager
	m.pendingMu.Lock()
	p := m.pending[content]
	if p == nil {
		p = &publication{}
		m.pending[content] = p
	}
	p.users++
	m.pendingMu.Unlock()

	s.files = append(s.files, stagedFile{
		src:     temp,
		content: content,
		private: private,
		pending: p,
	})
	s.artifact.SizeBytes += size
	existing, err := stamp(dest)
	if errors.Is(err, os.ErrNotExist) {
		return size, nil
	}
	if err != nil {
		return 0, err
	}
	got, err := fileHash(ctx, dest)
	if errors.Is(err, os.ErrNotExist) {
		return size, nil
	}
	if err != nil {
		return 0, err
	}
	if got != hash {
		return 0, errors.New("conflicting immutable storage content")
	}
	s.files[len(s.files)-1].existing = existing
	return size, nil
}

func (f stagedFile) present() (bool, error) {
	private, err := stamp(f.src)
	if err != nil || private != f.private {
		return false, errors.New("staged file changed")
	}
	current, err := stamp(f.content.dest)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if current != f.existing && current != f.pending.installed {
		return false, errors.New("unverified catalog file")
	}
	return true, nil
}

func (f stagedFile) record() error {
	info, err := stamp(f.content.dest)
	if err == nil {
		f.pending.installed = info
	}
	return err
}

func (s *stagedImage) publish(ctx context.Context) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := noLinks(s.dest); err != nil {
		return err
	}
	_, err = os.Lstat(s.dest)
	exists := err == nil
	if !exists && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	split := len(imageFiles)
	var missing []stagedFile
	for i, f := range s.files {
		present, err := f.present()
		if err != nil {
			return err
		}
		if i < split {
			if present != exists {
				return errors.New("incomplete image directory")
			}
		} else if !present {
			missing = append(missing, f)
		}
	}
	var added []stagedFile
	defer func() {
		// Never unlink devices after the directory becomes visible, even if
		// the parent fsync failed. Private scratch is reclaimed by Close.
		if err != nil && !exists {
			for _, f := range added {
				err = errors.Join(err, renameNew(f.content.dest, f.src))
			}
		}
	}()
	for _, f := range missing {
		if err := renameNew(f.src, f.content.dest); err != nil {
			return err
		}
		added = append(added, f)
		if err := f.record(); err != nil {
			return err
		}
	}
	if err := syncDir(s.manager.layout.LayersDir()); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil || exists {
		return err
	}
	if err := renameNew(s.stage, s.dest); err != nil {
		return err
	}
	exists = true
	for _, f := range s.files[:split] {
		if err := f.record(); err != nil {
			return err
		}
	}
	return syncDir(filepath.Dir(s.dest))
}

func renameNew(src, dest string) error {
	return unix.Renameat2(unix.AT_FDCWD, src, unix.AT_FDCWD, dest, unix.RENAME_NOREPLACE)
}
