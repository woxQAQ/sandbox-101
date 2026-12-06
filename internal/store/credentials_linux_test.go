package store_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/store"
)

func TestEnsureSandboxTokenCreatesOnceVerifiesDigestAndRejectsTraversal(t *testing.T) {
	creds := store.NewCredentialStore(t.TempDir())
	for _, bad := range []string{"", "../escape", "a/b", "."} {
		if _, err := creds.ReadSandboxToken(bad); !errors.Is(err, errs.ErrInvalid) {
			t.Fatalf("ReadSandboxToken(%q) = %v, want ErrInvalid", bad, err)
		}
		if _, err := creds.EnsureSandboxToken(bad, ""); !errors.Is(err, errs.ErrInvalid) {
			t.Fatalf("EnsureSandboxToken(%q) = %v, want ErrInvalid", bad, err)
		}
	}
	first, err := creds.EnsureSandboxToken("sandbox_1", "")
	if err != nil || len(first) < 32 {
		t.Fatalf("first delivery returned a weak token: %q, %v", first, err)
	}
	second, err := creds.EnsureSandboxToken("sandbox_1", "")
	if err != nil || second != first {
		t.Fatalf("second delivery reissued a different token: %q vs %q, %v", second, first, err)
	}
	if auth.TokenDigest(first) == "" || auth.TokenDigest(first) == auth.TokenDigest("other") {
		t.Fatal("token digest is not stable per token")
	}
	if _, err = creds.EnsureSandboxToken("sandbox_1", auth.TokenDigest(first)); err != nil {
		t.Fatal(err)
	}
	if _, err = creds.EnsureSandboxToken("sandbox_1", auth.TokenDigest("foreign")); !errors.Is(err, store.ErrRecovery) {
		t.Fatalf("replaced credential file accepted: %v", err)
	}
	if err = os.Remove(filepath.Join(creds.Directory(), "sandboxes", "sandbox_1")); err != nil {
		t.Fatal(err)
	}
	if _, err = creds.EnsureSandboxToken("sandbox_1", auth.TokenDigest(first)); !errors.Is(err, store.ErrRecovery) {
		t.Fatalf("missing committed token reissued: %v", err)
	}
	if _, err = creds.EnsureSandboxToken("sandbox_2", ""); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(creds.Directory(), "sandboxes", "sandbox_2"))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("credential file is not private: %+v, %v", info, err)
	}
}

func TestSecretVersionsFreezeDescriptorsCapPerTenantAndDeleteSafely(t *testing.T) {
	creds := store.NewCredentialStore(t.TempDir())
	entry := map[string]store.SecretEntry{
		"TOKEN": {
			Value:       "fixture-value-never-a-real-credential",
			Hosts:       []string{"api.example.com"},
			Header:      "Authorization",
			Placeholder: "placeholder",
		},
	}
	version, err := creds.CreateTenantSecretVersion("tenant", entry, 2)
	if err != nil || !strings.HasPrefix(version, "cred-") {
		t.Fatalf("version identity missing: %q, %v", version, err)
	}
	resolved, err := creds.ReadSecretVersion(version)
	if err != nil || resolved.Tenant != "tenant" || resolved.CreatedAt.IsZero() || resolved.Entries["TOKEN"].Header != "Authorization" || len(resolved.Entries["TOKEN"].Hosts) != 1 {
		t.Fatalf("version resolution failed: %+v, %v", resolved, err)
	}
	if _, err = creds.CreateTenantSecretVersion("tenant", entry, 2); err != nil {
		t.Fatal(err)
	}
	if _, err = creds.CreateTenantSecretVersion("tenant", entry, 2); !errors.Is(err, errs.ErrExhausted) {
		t.Fatalf("expected ErrExhausted above cap, got %v", err)
	}
	// Another tenant has its own independent cap.
	if _, err = creds.CreateTenantSecretVersion("other", entry, 2); err != nil {
		t.Fatalf("other tenant blocked by tenant cap: %v", err)
	}
	if _, err = creds.ReadSecretVersion("cred-not-a-version"); err == nil {
		t.Fatal("malformed version identity accepted")
	}
	if _, err = creds.ReadSecretVersion("cred-ffffffffffffffffffffffff"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unknown version returned %v", err)
	}
	// Foreign or permissive files fail closed for both Read and Delete.
	path := filepath.Join(creds.Directory(), "secrets", version)
	if err = os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err = creds.ReadSecretVersion(version); err == nil {
		t.Fatal("public credential file accepted")
	}
	if err = creds.DeleteSecretVersion(version); !errors.Is(err, store.ErrRecovery) {
		t.Fatalf("delete accepted non-private file: %v", err)
	}
	if err = os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	if err = creds.DeleteSecretVersion(version); err != nil {
		t.Fatal(err)
	}
	if _, err = creds.ReadSecretVersion(version); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("deleted secret version still readable: %v", err)
	}
}

func TestPKIPersistencePermissionsAndBackupExclusion(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	state, err := store.Open(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	creds := state.Credentials()

	empty, err := creds.ReadPKI()
	if err != nil {
		t.Fatalf("ReadPKI on empty dir failed: %v", err)
	}
	if len(empty.RootCert) != 0 || len(empty.RootKey) != 0 || len(empty.IntermediateCert) != 0 || len(empty.IntermediateKey) != 0 {
		t.Fatalf("expected empty PKIMaterial, got %+v", empty)
	}

	initial := store.PKIMaterial{
		RootCert:         []byte("fixture-root-cert"),
		RootKey:          []byte("fixture-root-key"),
		IntermediateCert: []byte("fixture-inter-cert-1"),
		IntermediateKey:  []byte("fixture-inter-key-1"),
	}
	if err := creds.WritePKI(initial); err != nil {
		t.Fatalf("WritePKI failed: %v", err)
	}
	got, err := creds.ReadPKI()
	if err != nil {
		t.Fatalf("ReadPKI failed: %v", err)
	}
	if !bytes.Equal(got.RootCert, initial.RootCert) ||
		!bytes.Equal(got.RootKey, initial.RootKey) ||
		!bytes.Equal(got.IntermediateCert, initial.IntermediateCert) ||
		!bytes.Equal(got.IntermediateKey, initial.IntermediateKey) {
		t.Fatalf("ReadPKI mismatch: got %+v", got)
	}
	pkiDir := filepath.Join(creds.Directory(), "pki")
	if info, err := os.Stat(pkiDir); err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("pki dir mode = %v, %v; want 0700", info, err)
	}
	for _, name := range []string{"root.crt", "root.key", "intermediate.crt", "intermediate.key"} {
		info, err := os.Stat(filepath.Join(pkiDir, name))
		if err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("pki file %s mode = %v, %v; want 0600", name, info, err)
		}
	}

	// Partial write rotates only intermediate files while preserving root CA files.
	if err := creds.WritePKI(store.PKIMaterial{
		IntermediateCert: []byte("fixture-inter-cert-2"),
		IntermediateKey:  []byte("fixture-inter-key-2"),
	}); err != nil {
		t.Fatalf("partial WritePKI failed: %v", err)
	}
	rotated, err := creds.ReadPKI()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rotated.RootCert, initial.RootCert) ||
		!bytes.Equal(rotated.RootKey, initial.RootKey) ||
		!bytes.Equal(rotated.IntermediateCert, []byte("fixture-inter-cert-2")) ||
		!bytes.Equal(rotated.IntermediateKey, []byte("fixture-inter-key-2")) {
		t.Fatalf("rotated PKI mismatch: %+v", rotated)
	}

	// Offline backups must never export node-private PKI keys or certs.
	if err := state.Close(); err != nil {
		t.Fatal(err)
	}
	backupDir := filepath.Join(t.TempDir(), "backup")
	point, err := store.BackupState(context.Background(), dir, backupDir)
	if err != nil {
		t.Fatalf("BackupState failed: %v", err)
	}
	for rel := range point.Files {
		if strings.Contains(rel, "pki") {
			t.Fatalf("offline backup exported private PKI file: %s", rel)
		}
	}
	if _, err := os.Stat(filepath.Join(backupDir, "credentials", "pki")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("offline backup created credentials/pki directory: %v", err)
	}

	// Overly permissive PKI key file or directory must fail closed.
	interKeyPath := filepath.Join(pkiDir, "intermediate.key")
	if err := os.Chmod(interKeyPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := creds.ReadPKI(); !errors.Is(err, store.ErrRecovery) {
		t.Fatalf("ReadPKI accepted mode 0644 file: %v", err)
	}
	if err := os.Chmod(interKeyPath, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(pkiDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := creds.ReadPKI(); !errors.Is(err, store.ErrRecovery) {
		t.Fatalf("ReadPKI accepted mode 0755 directory: %v", err)
	}
}
