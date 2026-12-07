package store

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsutil"
)

const previewKeyBytes = 32

var secretVersionPattern = regexp.MustCompile(`^cred-[0-9a-f]{24}$`)

// SecretEntry freezes one host-only credential truth value together with its
// authorized egress injection descriptor.
type SecretEntry struct {
	Value       string   `json:"value"`
	Hosts       []string `json:"hosts"`
	Header      string   `json:"header"`
	Placeholder string   `json:"placeholder,omitempty"`
}

// SecretVersion freezes one immutable set of host-only egress credentials owned
// by a single tenant. It is local to the running node's state directory and is
// never exported into offline metadata backups.
type SecretVersion struct {
	Tenant    string                 `json:"tenant"`
	CreatedAt time.Time              `json:"created_at"`
	Entries   map[string]SecretEntry `json:"entries"`
}

// PKIMaterial holds node-private egress MITM Root and Intermediate CA PEM files
// stored under <stateDir>/credentials/pki/. Private keys stay local to the node
// and are never stored in SQLite, offline backups, or guests.
type PKIMaterial struct {
	RootCert         []byte
	RootKey          []byte
	IntermediateCert []byte
	IntermediateKey  []byte
}

// PreviewKeySet holds node-private HMAC signing keys for preview capability
// URLs stored under <stateDir>/credentials/preview/. Current signs newly minted
// URLs; Previous (optional) stays valid for verification across one rotation
// window. Keys stay local to the node and are never stored in SQLite, offline
// backups, or guests.
type PreviewKeySet struct {
	Current   []byte
	Previous  []byte
	RotatedAt time.Time
}

type persistedPreviewKeys struct {
	Current   string    `json:"current"`
	Previous  string    `json:"previous,omitempty"`
	RotatedAt time.Time `json:"rotated_at"`
}

// CredentialStore owns the node-private credentials/ subdirectory below a State
// root. All reads fail closed on unexpected file identity, permissions or owner.
type CredentialStore struct {
	mu   sync.Mutex
	root string
}

// NewCredentialStore binds a credential directory below stateDirectory.
func NewCredentialStore(stateDirectory string) *CredentialStore {
	return &CredentialStore{
		root: filepath.Join(stateDirectory, "credentials"),
	}
}

// Directory exposes the credential root path.
func (s *CredentialStore) Directory() string {
	return s.root
}

func validSandboxTokenID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for i := range len(id) {
		c := id[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			continue
		}
		return false
	}
	return true
}

func validateSecretEntries(entries map[string]SecretEntry) (map[string]SecretEntry, error) {
	if len(entries) == 0 {
		return nil, errs.Fail(ErrInvalid, "store.validate_secret_entries", slog.String("reason", "empty entries"))
	}
	cloned := make(map[string]SecretEntry, len(entries))
	for name, entry := range entries {
		if name == "" || len(name) > 256 || strings.ContainsAny(name, "=\x00\n") {
			return nil, errs.Fail(ErrInvalid, "store.validate_secret_entries", slog.String("name", name))
		}
		if entry.Value == "" || entry.Header == "" || len(entry.Hosts) == 0 ||
			strings.ContainsRune(entry.Value, 0) || strings.ContainsAny(entry.Header, "\r\n\x00") ||
			strings.ContainsRune(entry.Placeholder, 0) {
			return nil, errs.Fail(ErrInvalid, "store.validate_secret_entries", slog.String("name", name), slog.String("reason", "missing value, header, or hosts"))
		}
		for _, host := range entry.Hosts {
			if host == "" || strings.ContainsRune(host, 0) {
				return nil, errs.Fail(ErrInvalid, "store.validate_secret_entries", slog.String("name", name), slog.String("reason", "empty host"))
			}
		}
		entry.Hosts = slices.Clone(entry.Hosts)
		cloned[name] = entry
	}
	return cloned, nil
}

// WriteSecretVersion exclusively creates one immutable secret version owned by tenant.
func (s *CredentialStore) WriteSecretVersion(tenant string, entries map[string]SecretEntry) (string, error) {
	return s.CreateTenantSecretVersion(tenant, entries, 0)
}

// CreateTenantSecretVersion enforces an optional per-tenant version ceiling under
// the store mutex before exclusively creating a new secret version file.
func (s *CredentialStore) CreateTenantSecretVersion(tenant string, entries map[string]SecretEntry, maxPerTenant int) (string, error) {
	if tenant == "" {
		return "", errs.Fail(ErrInvalid, "store.create_secret_version", slog.String("reason", "empty tenant"))
	}
	cloned, err := validateSecretEntries(entries)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if maxPerTenant > 0 {
		ids, err := s.SecretVersionIDs()
		if err != nil {
			return "", err
		}
		owned := 0
		for _, id := range ids {
			ver, err := s.ReadSecretVersion(id)
			if err != nil {
				return "", err
			}
			if ver.Tenant == tenant {
				owned++
				if owned >= maxPerTenant {
					return "", errs.Fail(ErrLimitExceeded, "store.create_secret_version",
						slog.String("tenant", tenant),
						slog.Int("limit", maxPerTenant),
					)
				}
			}
		}
	}
	var entropy [12]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return "", err
	}
	id := "cred-" + hex.EncodeToString(entropy[:])
	payload, err := json.Marshal(SecretVersion{
		Tenant:    tenant,
		CreatedAt: time.Now().UTC(),
		Entries:   cloned,
	})
	if err != nil {
		return "", err
	}
	if err := s.writePrivate(filepath.Join("secrets", id), payload); err != nil {
		return "", err
	}
	return id, nil
}

// ReadSecretVersion resolves one version's frozen entries and truth values.
func (s *CredentialStore) ReadSecretVersion(version string) (SecretVersion, error) {
	var out SecretVersion
	if !secretVersionPattern.MatchString(version) {
		return out, errs.Fail(ErrInvalid, "store.read_secret_version", slog.String("version", version))
	}
	body, err := s.readPrivate(filepath.Join("secrets", version))
	if err != nil {
		return out, err
	}
	if err = json.Unmarshal(body, &out); err != nil {
		return out, fmt.Errorf("%w: credential version %s content", ErrRecovery, version)
	}
	if out.Tenant == "" || len(out.Entries) == 0 {
		return out, fmt.Errorf("%w: credential version %s is incomplete", ErrRecovery, version)
	}
	if _, err = validateSecretEntries(out.Entries); err != nil {
		return out, fmt.Errorf("%w: credential version %s entries invalid", ErrRecovery, version)
	}
	return out, nil
}

// DeleteSecretVersion removes one unreferenced secret version file after verifying
// its private regular-file identity on an anchored directory descriptor.
func (s *CredentialStore) DeleteSecretVersion(version string) error {
	if !secretVersionPattern.MatchString(version) {
		return errs.Fail(ErrInvalid, "store.delete_secret_version", slog.String("version", version))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	secretsDir := filepath.Join(s.root, "secrets")
	dir, err := fsutil.OpenDir(secretsDir)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() {
		_ = dir.Close()
	}()
	var st unix.Stat_t
	if err = unix.Fstatat(int(dir.Fd()), version, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&0o7777 != 0o600 || st.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("%w: secret version %s is not a private regular file", ErrRecovery, version)
	}
	if err = unix.Unlinkat(int(dir.Fd()), version, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return err
	}
	return dir.Sync()
}

// EnsureSandboxToken returns the stored token for one sandbox, exclusively
// creating a high-entropy token when none exists and committedDigest is empty.
func (s *CredentialStore) EnsureSandboxToken(sandboxID, committedDigest string) (string, error) {
	token, err := s.ReadSandboxToken(sandboxID)
	if err == nil {
		if committedDigest != "" && auth.TokenDigest(token) != committedDigest {
			return "", fmt.Errorf("%w: sandbox %s credential file disagrees with its committed digest", ErrRecovery, sandboxID)
		}
		return token, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if committedDigest != "" {
		return "", fmt.Errorf("%w: committed token for sandbox %s is missing; refusing a different value", ErrRecovery, sandboxID)
	}
	var entropy [32]byte
	if _, err = rand.Read(entropy[:]); err != nil {
		return "", err
	}
	token = hex.EncodeToString(entropy[:])
	if err = s.writePrivate(filepath.Join("sandboxes", sandboxID), []byte(token)); err != nil {
		if errors.Is(err, os.ErrExist) {
			return s.ReadSandboxToken(sandboxID)
		}
		return "", err
	}
	return token, nil
}

// ReadSandboxToken verifies the stored file identity before returning the token truth.
func (s *CredentialStore) ReadSandboxToken(sandboxID string) (string, error) {
	if !validSandboxTokenID(sandboxID) {
		return "", errs.Fail(ErrInvalid, "store.read_sandbox_token")
	}
	body, err := s.readPrivate(filepath.Join("sandboxes", sandboxID))
	if err != nil {
		return "", err
	}
	token := strings.TrimRight(string(body), "\n")
	if token == "" {
		return "", fmt.Errorf("%w: sandbox %s token file is empty", ErrRecovery, sandboxID)
	}
	return token, nil
}

// SandboxTokenIDs lists stored sandbox token identities for backup inventory.
func (s *CredentialStore) SandboxTokenIDs() ([]string, error) {
	return s.listRegularEntries("sandboxes")
}

// SecretVersionIDs lists stored secret version identities for GC and tenant caps.
func (s *CredentialStore) SecretVersionIDs() ([]string, error) {
	return s.listRegularEntries("secrets")
}

// ReadPKI loads any persisted node-private egress MITM Root and Intermediate CA
// PEM files from credentials/pki/. Missing files return nil slices; unexpected
// directory or file permissions, ownership, or symlinks fail closed.
func (s *CredentialStore) ReadPKI() (PKIMaterial, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pkiDir := filepath.Join(s.root, "pki")
	dir, err := fsutil.OpenDir(pkiDir)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) {
		return PKIMaterial{}, nil
	}
	if err != nil {
		return PKIMaterial{}, fmt.Errorf("%w: pki directory unavailable: %v", ErrRecovery, err)
	}
	info, err := dir.Stat()
	err = errors.Join(err, dir.Close())
	if err != nil {
		return PKIMaterial{}, err
	}
	if info.Mode().Perm() != 0o700 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return PKIMaterial{}, fmt.Errorf("%w: pki directory must be owned by this writer and mode 0700", ErrRecovery)
	}
	readOptional := func(name string) ([]byte, error) {
		body, err := s.readPrivate(filepath.Join("pki", name))
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) {
			return nil, nil
		}
		return body, err
	}
	var out PKIMaterial
	if out.RootCert, err = readOptional("root.crt"); err != nil {
		return PKIMaterial{}, err
	}
	if out.RootKey, err = readOptional("root.key"); err != nil {
		return PKIMaterial{}, err
	}
	if out.IntermediateCert, err = readOptional("intermediate.crt"); err != nil {
		return PKIMaterial{}, err
	}
	if out.IntermediateKey, err = readOptional("intermediate.key"); err != nil {
		return PKIMaterial{}, err
	}
	return out, nil
}

// WritePKI atomically writes and fsyncs every non-empty field of material into
// credentials/pki/ with mode 0600 under a verified mode-0700 directory.
func (s *CredentialStore) WritePKI(material PKIMaterial) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	pkiDir := filepath.Join(s.root, "pki")
	if err := os.MkdirAll(pkiDir, 0o700); err != nil {
		return err
	}
	dir, err := fsutil.OpenDir(pkiDir)
	if err != nil {
		return fmt.Errorf("%w: pki directory unavailable: %v", ErrRecovery, err)
	}
	info, err := dir.Stat()
	err = errors.Join(err, dir.Close())
	if err != nil {
		return err
	}
	if info.Mode().Perm() != 0o700 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("%w: pki directory must be owned by this writer and mode 0700", ErrRecovery)
	}
	files := []struct {
		name string
		data []byte
	}{
		{"root.crt", material.RootCert},
		{"root.key", material.RootKey},
		{"intermediate.crt", material.IntermediateCert},
		{"intermediate.key", material.IntermediateKey},
	}
	for _, f := range files {
		if len(f.data) == 0 {
			continue
		}
		if err := fsutil.AtomicWrite(filepath.Join(pkiDir, f.name), f.data, 0o600); err != nil {
			return err
		}
	}
	return fsutil.SyncDir(s.root)
}

// ReadPreviewKeys loads the persisted node-private preview HMAC key set from
// credentials/preview/keys.json. A missing directory or key file returns an
// empty PreviewKeySet; unexpected permissions, ownership, symlinks, or
// malformed key material fail closed with ErrRecovery.
func (s *CredentialStore) ReadPreviewKeys() (PreviewKeySet, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readPreviewKeysLocked()
}

// EnsurePreviewKeys returns the persisted preview key set, atomically creating
// and persisting a fresh 32-byte Current key on first use.
func (s *CredentialStore) EnsurePreviewKeys() (PreviewKeySet, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys, err := s.readPreviewKeysLocked()
	if err != nil {
		return PreviewKeySet{}, err
	}
	if len(keys.Current) > 0 {
		return keys, nil
	}
	current, err := newPreviewKeyBytes()
	if err != nil {
		return PreviewKeySet{}, err
	}
	created := PreviewKeySet{
		Current:   current,
		RotatedAt: time.Now().UTC(),
	}
	if err := s.writePreviewKeysLocked(created); err != nil {
		return PreviewKeySet{}, err
	}
	return clonePreviewKeySet(created), nil
}

// RotatePreviewKeys generates a fresh 32-byte Current key and demotes the prior
// Current key (if any) to Previous for one overlap window. Calling Rotate twice
// evicts the original key from both slots.
func (s *CredentialStore) RotatePreviewKeys() (PreviewKeySet, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, err := s.readPreviewKeysLocked()
	if err != nil {
		return PreviewKeySet{}, err
	}
	nextCurrent, err := newPreviewKeyBytes()
	if err != nil {
		return PreviewKeySet{}, err
	}
	if bytes.Equal(nextCurrent, existing.Current) {
		if nextCurrent, err = newPreviewKeyBytes(); err != nil {
			return PreviewKeySet{}, err
		}
	}
	rotated := PreviewKeySet{
		Current:   nextCurrent,
		Previous:  slices.Clone(existing.Current),
		RotatedAt: time.Now().UTC(),
	}
	if err := s.writePreviewKeysLocked(rotated); err != nil {
		return PreviewKeySet{}, err
	}
	return clonePreviewKeySet(rotated), nil
}

func (s *CredentialStore) readPreviewKeysLocked() (PreviewKeySet, error) {
	previewDir := filepath.Join(s.root, "preview")
	dir, err := fsutil.OpenDir(previewDir)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) {
		return PreviewKeySet{}, nil
	}
	if err != nil {
		return PreviewKeySet{}, fmt.Errorf("%w: preview directory unavailable: %v", ErrRecovery, err)
	}
	info, err := dir.Stat()
	err = errors.Join(err, dir.Close())
	if err != nil {
		return PreviewKeySet{}, err
	}
	if info.Mode().Perm() != 0o700 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return PreviewKeySet{}, fmt.Errorf("%w: preview directory must be owned by this writer and mode 0700", ErrRecovery)
	}
	body, err := s.readPrivate(filepath.Join("preview", "keys.json"))
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) {
		return PreviewKeySet{}, nil
	}
	if err != nil {
		return PreviewKeySet{}, err
	}
	var doc persistedPreviewKeys
	if err := json.Unmarshal(body, &doc); err != nil {
		return PreviewKeySet{}, fmt.Errorf("%w: preview keys JSON invalid: %v", ErrRecovery, err)
	}
	current, err := decodePreviewKeyHex(doc.Current, "current")
	if err != nil {
		return PreviewKeySet{}, err
	}
	var previous []byte
	if doc.Previous != "" {
		previous, err = decodePreviewKeyHex(doc.Previous, "previous")
		if err != nil {
			return PreviewKeySet{}, err
		}
		if bytes.Equal(current, previous) {
			return PreviewKeySet{}, fmt.Errorf("%w: preview current and previous keys must differ", ErrRecovery)
		}
	}
	return PreviewKeySet{
		Current:   current,
		Previous:  previous,
		RotatedAt: doc.RotatedAt,
	}, nil
}

func (s *CredentialStore) writePreviewKeysLocked(keys PreviewKeySet) error {
	if len(keys.Current) != previewKeyBytes {
		return errs.Fail(ErrInvalid, "store.write_preview_keys", slog.String("reason", "current key length"))
	}
	if len(keys.Previous) != 0 && (len(keys.Previous) != previewKeyBytes || bytes.Equal(keys.Current, keys.Previous)) {
		return errs.Fail(ErrInvalid, "store.write_preview_keys", slog.String("reason", "previous key invalid"))
	}
	previewDir := filepath.Join(s.root, "preview")
	if err := os.MkdirAll(previewDir, 0o700); err != nil {
		return err
	}
	dir, err := fsutil.OpenDir(previewDir)
	if err != nil {
		return fmt.Errorf("%w: preview directory unavailable: %v", ErrRecovery, err)
	}
	info, err := dir.Stat()
	err = errors.Join(err, dir.Close())
	if err != nil {
		return err
	}
	if info.Mode().Perm() != 0o700 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("%w: preview directory must be owned by this writer and mode 0700", ErrRecovery)
	}
	doc := persistedPreviewKeys{
		Current:   hex.EncodeToString(keys.Current),
		RotatedAt: keys.RotatedAt.UTC(),
	}
	if len(keys.Previous) > 0 {
		doc.Previous = hex.EncodeToString(keys.Previous)
	}
	payload, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	if err := fsutil.AtomicWrite(filepath.Join(previewDir, "keys.json"), payload, 0o600); err != nil {
		return err
	}
	return fsutil.SyncDir(s.root)
}

func newPreviewKeyBytes() ([]byte, error) {
	key := make([]byte, previewKeyBytes)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	return key, nil
}

func decodePreviewKeyHex(raw, field string) ([]byte, error) {
	decoded, err := hex.DecodeString(raw)
	if err != nil || len(decoded) != previewKeyBytes {
		return nil, fmt.Errorf("%w: preview %s key must be %d hex-encoded bytes", ErrRecovery, field, previewKeyBytes)
	}
	return decoded, nil
}

func clonePreviewKeySet(keys PreviewKeySet) PreviewKeySet {
	return PreviewKeySet{
		Current:   slices.Clone(keys.Current),
		Previous:  slices.Clone(keys.Previous),
		RotatedAt: keys.RotatedAt,
	}
}

func (s *CredentialStore) listRegularEntries(sub string) ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(s.root, sub))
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
			return nil, fmt.Errorf("%w: unexpected entry %s in credential directory", ErrRecovery, entry.Name())
		}
		out = append(out, entry.Name())
	}
	return out, nil
}

func (s *CredentialStore) writePrivate(relative string, body []byte) error {
	target := filepath.Join(s.root, relative)
	parent := filepath.Dir(target)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return err
	}
	fd, err := unix.Open(target, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), target)
	_, err = file.Write(body)
	err = errors.Join(err, file.Sync(), file.Close())
	return errors.Join(err, fsutil.SyncDir(parent))
}

func (s *CredentialStore) readPrivate(relative string) ([]byte, error) {
	target := filepath.Join(s.root, relative)
	fd, err := unix.Open(target, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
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
		return nil, fmt.Errorf("%w: private regular file required: %s", ErrRecovery, target)
	}
	body, err := io.ReadAll(io.LimitReader(file, 1<<20+1))
	if err != nil {
		return nil, err
	}
	if len(body) > 1<<20 {
		return nil, fmt.Errorf("%w: credential file %s exceeds the bounded size", ErrRecovery, target)
	}
	return body, nil
}
