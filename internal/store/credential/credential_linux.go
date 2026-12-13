//go:build linux

package credential

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/fsx"
)

func (s *Store) readFileLocked(namespace, name string) ([]byte, error) {
	if err := verifyExistingPrivateDir(s.root, "credentials"); err != nil {
		return nil, err
	}
	nsDir := filepath.Join(s.root, namespace)
	if err := verifyExistingPrivateDir(nsDir, namespace); err != nil {
		return nil, err
	}
	target := filepath.Join(nsDir, name)
	fd, err := unix.Open(target, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil, os.ErrNotExist
		}
		if errors.Is(err, unix.ELOOP) {
			return nil, fmt.Errorf("%w: credential file %s/%s must not be a symlink", ErrRecovery, namespace, name)
		}
		return nil, err
	}
	file := os.NewFile(uintptr(fd), target)
	defer func() {
		_ = file.Close()
	}()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, err
	}
	if err := verifyPrivateRegularStat(st, namespace, name); err != nil {
		return nil, err
	}
	body, err := io.ReadAll(io.LimitReader(file, maxCredentialFileBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxCredentialFileBytes {
		return nil, fmt.Errorf("%w: credential file %s/%s exceeds the bounded size", ErrRecovery, namespace, name)
	}
	return body, nil
}

func (s *Store) writeFileLocked(namespace, name string, body []byte) error {
	nsDir, err := s.ensurePrivateDirLocked(namespace)
	if err != nil {
		return err
	}
	if err := fsx.AtomicWrite(filepath.Join(nsDir, name), body, 0o600); err != nil {
		return err
	}
	return fsx.SyncDir(s.root)
}

func (s *Store) createFileLocked(namespace, name string, body []byte) error {
	nsDir, err := s.ensurePrivateDirLocked(namespace)
	if err != nil {
		return err
	}
	target := filepath.Join(nsDir, name)
	fd, err := unix.Open(target, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		if errors.Is(err, unix.EEXIST) {
			return os.ErrExist
		}
		return err
	}
	file := os.NewFile(uintptr(fd), target)
	_, err = file.Write(body)
	err = errors.Join(err, file.Sync(), file.Close())
	return errors.Join(err, fsx.SyncDir(nsDir), fsx.SyncDir(s.root))
}

func (s *Store) deleteFileLocked(namespace, name string) error {
	if err := verifyExistingPrivateDir(s.root, "credentials"); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	nsDir := filepath.Join(s.root, namespace)
	dir, err := fsx.OpenDir(nsDir)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("%w: credential directory %s unavailable: %v", ErrRecovery, namespace, err)
	}
	defer func() {
		_ = dir.Close()
	}()
	if err := verifyDirFile(dir, namespace); err != nil {
		return err
	}
	var st unix.Stat_t
	if err = unix.Fstatat(int(dir.Fd()), name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return err
	}
	if err := verifyPrivateRegularStat(st, namespace, name); err != nil {
		return err
	}
	if err = unix.Unlinkat(int(dir.Fd()), name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return err
	}
	return dir.Sync()
}

func (s *Store) listFilesLocked(namespace string) ([]string, error) {
	if err := verifyExistingPrivateDir(s.root, "credentials"); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	nsDir := filepath.Join(s.root, namespace)
	if err := verifyExistingPrivateDir(nsDir, namespace); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	entries, err := os.ReadDir(nsDir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []string
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: unexpected entry %s in credential directory %s", ErrRecovery, entry.Name(), namespace)
		}
		out = append(out, entry.Name())
	}
	return out, nil
}

func (s *Store) ensurePrivateDirLocked(namespace string) (string, error) {
	if err := os.MkdirAll(s.root, 0o700); err != nil {
		return "", err
	}
	if err := verifyExistingPrivateDir(s.root, "credentials"); err != nil {
		return "", err
	}
	nsDir := filepath.Join(s.root, namespace)
	if err := os.MkdirAll(nsDir, 0o700); err != nil {
		return "", err
	}
	if err := verifyExistingPrivateDir(nsDir, namespace); err != nil {
		return "", err
	}
	return nsDir, nil
}

func verifyPrivateRegularStat(st unix.Stat_t, namespace, name string) error {
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&0o7777 != 0o600 || st.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("%w: private regular file required: %s/%s", ErrRecovery, namespace, name)
	}
	return nil
}

func verifyExistingPrivateDir(path, label string) error {
	dir, err := fsx.OpenDir(path)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) {
		return os.ErrNotExist
	}
	if err != nil {
		return fmt.Errorf("%w: credential directory %s unavailable: %v", ErrRecovery, label, err)
	}
	err = verifyDirFile(dir, label)
	return errors.Join(err, dir.Close())
}

func verifyDirFile(dir *os.File, label string) error {
	info, err := dir.Stat()
	if err != nil {
		return err
	}
	if info.Mode().Perm() != 0o700 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("%w: credential directory %s must be owned by this writer and mode 0700", ErrRecovery, label)
	}
	return nil
}
