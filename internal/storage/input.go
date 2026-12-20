package storage

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func openBeneath(root *os.File, name string, flags uint64) (*os.File, error) {
	fd, err := unix.Openat2(int(root.Fd()), name, &unix.OpenHow{
		Flags:   flags | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

// A directory descriptor does not confer read access to root-owned 0600
// blobs. Copy opaque bytes into a private tree for the dropped identity.
// The parent never decodes an index, manifest, config or layer.
func (c UnpackConfig) copyLayout(ctx context.Context, source *os.File, dir string) error {
	for _, sub := range []string{"blobs", "blobs/sha256"} {
		if err := os.Mkdir(filepath.Join(dir, sub), 0o700); err != nil {
			return err
		}
	}
	for _, name := range []string{"oci-layout", "index.json"} {
		if err := c.copyInput(ctx, source, dir, name); err != nil {
			return err
		}
	}
	blobs, err := openBeneath(source, "blobs/sha256", unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		return err
	}
	defer func() {
		_ = blobs.Close()
	}()
	for {
		names, err := blobs.Readdirnames(128)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		for _, name := range names {
			if !digestOK("sha256:" + name) {
				return errors.New("unexpected OCI blob name")
			}
			if err := c.copyInput(ctx, source, dir, "blobs/sha256/"+name); err != nil {
				return err
			}
		}
	}
	return c.sealLayout(dir)
}

func (c UnpackConfig) sealLayout(dir string) error {
	return filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return c.readOnlyInput(path, 0o750)
		}
		return c.readOnlyInput(path, 0o440)
	})
}

func (c *UnpackConfig) copyInput(ctx context.Context, source *os.File, dir, name string) error {
	c.MaxEntries--
	if c.MaxEntries < 0 {
		return errors.New("too many input files")
	}
	f, err := openBeneath(source, name, unix.O_RDONLY|unix.O_NONBLOCK)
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
	if !info.Mode().IsRegular() || info.Size() > c.MaxArchiveBytes {
		return errors.New("invalid layout input")
	}
	c.MaxArchiveBytes -= info.Size()
	dest := filepath.Join(dir, name)
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = io.CopyN(out, contextReader{ctx, f}, info.Size())
	return errors.Join(err, out.Close())
}

func (c UnpackConfig) readOnlyInput(path string, mode os.FileMode) error {
	if c.GID != nil {
		if err := os.Chown(path, -1, int(*c.GID)); err != nil {
			return err
		}
	}
	return os.Chmod(path, mode)
}
