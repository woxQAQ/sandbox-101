package credential

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
)

const secretsNamespace = "secrets"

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

func validateSecretEntries(entries map[string]SecretEntry) (map[string]SecretEntry, error) {
	if len(entries) == 0 {
		return nil, errs.Fail(ErrInvalid, "credential.validate_secret_entries", slog.String("reason", "empty entries"))
	}
	cloned := make(map[string]SecretEntry, len(entries))
	for name, entry := range entries {
		if name == "" || len(name) > 256 || strings.ContainsAny(name, "=\x00\n") {
			return nil, errs.Fail(ErrInvalid, "credential.validate_secret_entries", slog.String("name", name))
		}
		if entry.Value == "" || entry.Header == "" || len(entry.Hosts) == 0 ||
			strings.ContainsRune(entry.Value, 0) || strings.ContainsAny(entry.Header, "\r\n\x00") ||
			strings.ContainsRune(entry.Placeholder, 0) {
			return nil, errs.Fail(ErrInvalid, "credential.validate_secret_entries", slog.String("name", name), slog.String("reason", "missing value, header, or hosts"))
		}
		for _, host := range entry.Hosts {
			if host == "" || strings.ContainsRune(host, 0) {
				return nil, errs.Fail(ErrInvalid, "credential.validate_secret_entries", slog.String("name", name), slog.String("reason", "empty host"))
			}
		}
		entry.Hosts = slices.Clone(entry.Hosts)
		cloned[name] = entry
	}
	return cloned, nil
}

// WriteSecretVersion exclusively creates one immutable secret version owned by tenant.
func (s *Store) WriteSecretVersion(tenant string, entries map[string]SecretEntry) (string, error) {
	return s.CreateTenantSecretVersion(tenant, entries, 0)
}

// CreateTenantSecretVersion enforces an optional per-tenant version ceiling under
// the store mutex before exclusively creating a new secret version file.
func (s *Store) CreateTenantSecretVersion(tenant string, entries map[string]SecretEntry, maxPerTenant int) (string, error) {
	if tenant == "" {
		return "", errs.Fail(ErrInvalid, "credential.create_secret_version", slog.String("reason", "empty tenant"))
	}
	cloned, err := validateSecretEntries(entries)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if maxPerTenant > 0 {
		ids, err := s.listFilesLocked(secretsNamespace)
		if err != nil {
			return "", err
		}
		owned := 0
		for _, id := range ids {
			ver, err := s.readSecretVersionLocked(id)
			if err != nil {
				return "", err
			}
			if ver.Tenant == tenant {
				owned++
				if owned >= maxPerTenant {
					return "", errs.Fail(ErrLimitExceeded, "credential.create_secret_version",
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
	if err := s.createFileLocked(secretsNamespace, id, payload); err != nil {
		return "", err
	}
	return id, nil
}

// ReadSecretVersion resolves one version's frozen entries and truth values.
func (s *Store) ReadSecretVersion(version string) (SecretVersion, error) {
	if !secretVersionPattern.MatchString(version) {
		return SecretVersion{}, errs.Fail(ErrInvalid, "credential.read_secret_version", slog.String("version", version))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readSecretVersionLocked(version)
}

func (s *Store) readSecretVersionLocked(version string) (SecretVersion, error) {
	var out SecretVersion
	if !secretVersionPattern.MatchString(version) {
		return out, errs.Fail(ErrInvalid, "credential.read_secret_version", slog.String("version", version))
	}
	body, err := s.readFileLocked(secretsNamespace, version)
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
func (s *Store) DeleteSecretVersion(version string) error {
	if !secretVersionPattern.MatchString(version) {
		return errs.Fail(ErrInvalid, "credential.delete_secret_version", slog.String("version", version))
	}
	return s.DeleteFile(secretsNamespace, version)
}

// SecretVersionIDs lists stored secret version identities for GC and tenant caps.
func (s *Store) SecretVersionIDs() ([]string, error) {
	return s.ListFiles(secretsNamespace)
}
