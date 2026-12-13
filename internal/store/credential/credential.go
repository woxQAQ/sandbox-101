// Package credential owns the node-private <StateDir>/credentials/ directory
// tree and its fail-closed file I/O primitives (0700 subdirs, 0600 regular
// files, O_NOFOLLOW, owner checks, atomic writes, and fsync).
//
// Only the sandboxes/ namespace is exported into offline metadata backups by
// internal/store/backup; all other namespaces (secrets/, pki/, preview/, ...)
// stay strictly local to the node.
package credential

import (
	"errors"
	"log/slog"
	"path/filepath"
	"sync"

	"github.com/woxQAQ/silo/internal/errs"
)

const maxCredentialFileBytes = 1 << 20

// Sentinel errors returned by credential store operations.
var (
	ErrRecovery      = errors.New("credential store requires recovery")
	ErrInvalid       = errors.New("invalid credential input")
	ErrLimitExceeded = errors.New("credential limit exceeded")
	ErrUnsupported   = errors.New("credential store unsupported on this platform")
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
	var data []byte
	err := s.WithLock(func(l *LockedStore) error {
		var readErr error
		data, readErr = l.ReadFile(namespace, name)
		return readErr
	})
	return data, err
}

// WriteFile atomically writes and fsyncs one mode-0600 regular file inside a
// verified mode-0700 namespace directory.
func (s *Store) WriteFile(namespace, name string, body []byte) error {
	return s.WithLock(func(l *LockedStore) error {
		return l.WriteFile(namespace, name, body)
	})
}

// CreateFile exclusively creates (O_CREAT|O_EXCL|O_NOFOLLOW) and fsyncs one
// mode-0600 regular file inside a verified mode-0700 namespace directory.
func (s *Store) CreateFile(namespace, name string, body []byte) error {
	return s.WithLock(func(l *LockedStore) error {
		return l.CreateFile(namespace, name, body)
	})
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

// LockedStore provides serialized access to credential files while Store.mu is held.
type LockedStore struct {
	store *Store
}

// WithLock executes fn while holding Store.mu so multi-step read-modify-write
// sequences (such as key generation and rotation) cannot race within one process.
func (s *Store) WithLock(fn func(*LockedStore) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return fn(&LockedStore{
		store: s,
	})
}

// ReadFile reads one bounded mode-0600 regular file while Store.mu is held.
func (l *LockedStore) ReadFile(namespace, name string) ([]byte, error) {
	if !validPathSegment(namespace) || !validPathSegment(name) {
		return nil, errs.Fail(ErrInvalid, "credential.read_file",
			slog.String("namespace", namespace),
			slog.String("name", name),
		)
	}
	return l.store.readFileLocked(namespace, name)
}

// WriteFile atomically writes one mode-0600 regular file while Store.mu is held.
func (l *LockedStore) WriteFile(namespace, name string, body []byte) error {
	if !validPathSegment(namespace) || !validPathSegment(name) {
		return errs.Fail(ErrInvalid, "credential.write_file",
			slog.String("namespace", namespace),
			slog.String("name", name),
		)
	}
	return l.store.writeFileLocked(namespace, name, body)
}

// CreateFile exclusively creates one mode-0600 regular file while Store.mu is held.
func (l *LockedStore) CreateFile(namespace, name string, body []byte) error {
	if !validPathSegment(namespace) || !validPathSegment(name) {
		return errs.Fail(ErrInvalid, "credential.create_file",
			slog.String("namespace", namespace),
			slog.String("name", name),
		)
	}
	return l.store.createFileLocked(namespace, name, body)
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
