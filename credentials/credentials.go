// Package credentials owns the node-private credential directory. Sandbox
// tokens and egress secret truth values are stored as regular files with
// 0600 permissions inside the store's private state directory. The directory
// is independent of VM disks and workflow state: only the committed identity
// recorded elsewhere (for example a token digest in the database) authorizes
// reading or re-delivering its content. It carries no database reference.
package credentials

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/haven/internal/errs"
)

// TokenDigest is the stable digest formula for sandbox tokens. Authorization
// stores only this digest; the token truth stays in the credential file.
func TokenDigest(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// Store is rooted at one credential directory. All methods fail closed on
// unexpected file identity: replaced, linked, or foreign-owned material stops
// delivery instead of returning truth.
type Store struct {
	root string
}

// NewStore binds a credential directory below the given private state directory.
func NewStore(stateDirectory string) *Store {
	return &Store{
		root: filepath.Join(stateDirectory, "credentials"),
	}
}

// Directory exposes the credential root for backup enumeration.
func (s *Store) Directory() string {
	return s.root
}

var versionPattern = regexp.MustCompile(`^cred-[0-9a-f]{24}$`)

// SecretVersion freezes one immutable set of egress secret values. The values
// never change after creation; callers reference the version by its identifier.
type SecretVersion struct {
	Tenant string            `json:"tenant"`
	Values map[string]string `json:"values"`
}

// WriteSecretVersion exclusively creates one secret version owned by the
// tenant. The returned identifier is the durable immutable reference.
func (s *Store) WriteSecretVersion(tenant string, values map[string]string) (string, error) {
	if tenant == "" || len(values) == 0 {
		return "", fmt.Errorf("%w: secret version requires tenant and values", errs.ErrInvalid)
	}
	var entropy [12]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return "", err
	}
	id := "cred-" + hex.EncodeToString(entropy[:])
	if err := s.writePrivate(filepath.Join("secrets", id), mustJSON(SecretVersion{
		Tenant: tenant,
		Values: values,
	})); err != nil {
		return "", err
	}
	return id, nil
}

// ReadSecretVersion resolves one version's truth values. An unknown or
// unreadable version is reported to the caller; workflows keep their
// responsibility and retry.
func (s *Store) ReadSecretVersion(version string) (SecretVersion, error) {
	var out SecretVersion
	if !versionPattern.MatchString(version) {
		return out, fmt.Errorf("%w: credential version identity %q", errs.ErrInvalid, version)
	}
	body, err := s.readPrivate(filepath.Join("secrets", version))
	if err != nil {
		return out, err
	}
	if err = json.Unmarshal(body, &out); err != nil {
		return out, fmt.Errorf("%w: credential version %s content", errs.ErrManualRecovery, version)
	}
	if out.Tenant == "" || len(out.Values) == 0 {
		return out, fmt.Errorf("%w: credential version %s is incomplete", errs.ErrManualRecovery, version)
	}
	return out, nil
}

// EnsureSandboxToken returns the stored token for one sandbox, exclusively
// creating a high-entropy token when none exists. committedDigest is the
// digest frozen for this sandbox (empty before the first committed delivery).
// A missing token under a committed digest refuses to invent a different one;
// a stored token that disagrees with the committed digest stops delivery.
func (s *Store) EnsureSandboxToken(sandboxID, committedDigest string) (string, error) {
	token, err := s.ReadSandboxToken(sandboxID)
	if err == nil {
		if committedDigest != "" && TokenDigest(token) != committedDigest {
			return "", fmt.Errorf("%w: sandbox %s credential file disagrees with its committed digest", errs.ErrManualRecovery, sandboxID)
		}
		return token, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if committedDigest != "" {
		return "", fmt.Errorf("%w: committed token for sandbox %s is missing; refusing a different value", errs.ErrManualRecovery, sandboxID)
	}
	var entropy [32]byte
	if _, err = rand.Read(entropy[:]); err != nil {
		return "", err
	}
	token = hex.EncodeToString(entropy[:])
	if err = s.writePrivate(filepath.Join("sandboxes", sandboxID), []byte(token)); err != nil {
		if errors.Is(err, os.ErrExist) {
			// A concurrent delivery created the identity first; use it.
			return s.ReadSandboxToken(sandboxID)
		}
		return "", err
	}
	return token, nil
}

// ReadSandboxToken verifies the stored file identity before returning the
// token truth.
func (s *Store) ReadSandboxToken(sandboxID string) (string, error) {
	if sandboxID == "" {
		return "", fmt.Errorf("%w: sandbox identity required", errs.ErrInvalid)
	}
	body, err := s.readPrivate(filepath.Join("sandboxes", sandboxID))
	if err != nil {
		return "", err
	}
	token := strings.TrimRight(string(body), "\n")
	if token == "" {
		return "", fmt.Errorf("%w: sandbox %s token file is empty", errs.ErrManualRecovery, sandboxID)
	}
	return token, nil
}

// SandboxTokenIDs lists stored sandbox token identities for backup inventory.
func (s *Store) SandboxTokenIDs() ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(s.root, "sandboxes"))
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
			return nil, fmt.Errorf("%w: unexpected entry %s in credential directory", errs.ErrManualRecovery, entry.Name())
		}
		out = append(out, entry.Name())
	}
	return out, nil
}

// SecretVersionIDs lists stored secret versions for backup inventory.
func (s *Store) SecretVersionIDs() ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(s.root, "secrets"))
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
			return nil, fmt.Errorf("%w: unexpected entry %s in credential directory", errs.ErrManualRecovery, entry.Name())
		}
		out = append(out, entry.Name())
	}
	return out, nil
}

// writePrivate exclusively creates a 0600 regular file below the credential
// root and synchronizes the file and its parent directory.
func (s *Store) writePrivate(relative string, body []byte) error {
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
	return errors.Join(err, syncDir(parent))
}

// readPrivate verifies the private regular-file identity on the opened descriptor before reading.
func (s *Store) readPrivate(relative string) ([]byte, error) {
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
		return nil, fmt.Errorf("%w: private regular file required: %s", errs.ErrManualRecovery, target)
	}
	// Credential material is bounded; reject oversized files instead of reading them.
	body, err := io.ReadAll(io.LimitReader(file, 1<<20+1))
	if err != nil {
		return nil, err
	}
	if len(body) > 1<<20 {
		return nil, fmt.Errorf("%w: credential file %s exceeds the bounded size", errs.ErrManualRecovery, target)
	}
	return body, nil
}

// PrivateFile reports whether the path is a 0600 regular file owned by this
// writer. Backup and restore paths use it to keep foreign material out.
func PrivateFile(path string) bool {
	info, err := os.Lstat(path)
	if err != nil {
		return false
	}
	return info.Mode().IsRegular() && info.Mode().Perm() == 0o600 && info.Sys().(*syscall.Stat_t).Uid == uint32(os.Geteuid())
}

func syncDir(path string) error {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), path)
	return errors.Join(file.Sync(), file.Close())
}

func mustJSON(value any) []byte {
	body, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return body
}
