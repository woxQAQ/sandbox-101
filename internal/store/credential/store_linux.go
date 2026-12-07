// Package credential owns the node-private <StateDir>/credentials/ directory
// tree and its fail-closed file I/O primitives (0700 subdirs, 0600 regular
// files, O_NOFOLLOW, owner checks, atomic writes, and fsync).
//
// Only the sandboxes/ namespace is exported into offline metadata backups by
// internal/application; all other namespaces (secrets/, pki/, preview/, ...)
// stay strictly local to the node.
package credential

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsutil"
)

const maxCredentialFileBytes = 1 << 20

// Sentinel errors returned by credential store operations.
var (
	ErrRecovery      = errors.New("credential store requires recovery")
	ErrInvalid       = errors.New("invalid credential input")
	ErrLimitExceeded = errors.New("credential limit exceeded")
)

// Store owns the private credentials/ root below one Silo state directory.
// All reads, writes, listings, and deletions verify directory and file identity,
// permissions, and ownership before touching data.
type Store struct {
	mu   sync.Mutex
	root string
}

// New binds a credential store rooted at <stateDirectory>/credentials.
func New(stateDirectory string) *Store {
	return &Store{
		root: filepath.Join(stateDirectory, "credentials"),
	}
}

// Directory exposes the credential root path.
func (s *Store) Directory() string {
	return s.root
}

// ReadFile reads one bounded mode-0600 regular file inside a verified mode-0700
// namespace directory. Missing directories or files return os.ErrNotExist;
// permission, ownership, symlink, or size violations fail closed with ErrRecovery.
func (s *Store) ReadFile(namespace, name string) ([]byte, error) {
	if !validPathSegment(namespace) || !validPathSegment(name) {
		return nil, errs.Fail(ErrInvalid, "credential.read_file",
			slog.String("namespace", namespace),
			slog.String("name", name),
		)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readFileLocked(namespace, name)
}

// WriteFile atomically writes and fsyncs one mode-0600 regular file inside a
// verified mode-0700 namespace directory.
func (s *Store) WriteFile(namespace, name string, body []byte) error {
	if !validPathSegment(namespace) || !validPathSegment(name) {
		return errs.Fail(ErrInvalid, "credential.write_file",
			slog.String("namespace", namespace),
			slog.String("name", name),
		)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writeFileLocked(namespace, name, body)
}

// CreateFile exclusively creates (O_CREAT|O_EXCL|O_NOFOLLOW) and fsyncs one
// mode-0600 regular file inside a verified mode-0700 namespace directory.
func (s *Store) CreateFile(namespace, name string, body []byte) error {
	if !validPathSegment(namespace) || !validPathSegment(name) {
		return errs.Fail(ErrInvalid, "credential.create_file",
			slog.String("namespace", namespace),
			slog.String("name", name),
		)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.createFileLocked(namespace, name, body)
}

// DeleteFile removes one regular mode-0600 file inside a verified mode-0700
// namespace directory via an anchored directory fd. Missing directories or
// files are treated as already deleted.
func (s *Store) DeleteFile(namespace, name string) error {
	if !validPathSegment(namespace) || !validPathSegment(name) {
		return errs.Fail(ErrInvalid, "credential.delete_file",
			slog.String("namespace", namespace),
			slog.String("name", name),
		)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deleteFileLocked(namespace, name)
}

// ListFiles lists regular file names inside a verified mode-0700 namespace
// directory. A missing namespace directory returns nil, nil.
func (s *Store) ListFiles(namespace string) ([]string, error) {
	if !validPathSegment(namespace) {
		return nil, errs.Fail(ErrInvalid, "credential.list_files", slog.String("namespace", namespace))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listFilesLocked(namespace)
}

func (s *Store) readFileLocked(namespace, name string) ([]byte, error) {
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
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&0o7777 != 0o600 || st.Uid != uint32(os.Geteuid()) {
		return nil, fmt.Errorf("%w: private regular file required: %s/%s", ErrRecovery, namespace, name)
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
	if err := fsutil.AtomicWrite(filepath.Join(nsDir, name), body, 0o600); err != nil {
		return err
	}
	return fsutil.SyncDir(s.root)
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
	return errors.Join(err, fsutil.SyncDir(nsDir), fsutil.SyncDir(s.root))
}

func (s *Store) deleteFileLocked(namespace, name string) error {
	nsDir := filepath.Join(s.root, namespace)
	dir, err := fsutil.OpenDir(nsDir)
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
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&0o7777 != 0o600 || st.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("%w: credential file %s/%s is not a private regular file", ErrRecovery, namespace, name)
	}
	if err = unix.Unlinkat(int(dir.Fd()), name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return err
	}
	return dir.Sync()
}

func (s *Store) listFilesLocked(namespace string) ([]string, error) {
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
	nsDir := filepath.Join(s.root, namespace)
	if err := os.MkdirAll(nsDir, 0o700); err != nil {
		return "", err
	}
	if err := verifyExistingPrivateDir(nsDir, namespace); err != nil {
		return "", err
	}
	return nsDir, nil
}

func verifyExistingPrivateDir(path, label string) error {
	dir, err := fsutil.OpenDir(path)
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

func validPathSegment(segment string) bool {
	if segment == "" || len(segment) > 128 || segment == "." || segment == ".." {
		return false
	}
	for i := range len(segment) {
		c := segment[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' {
			continue
		}
		return false
	}
	return true
}
