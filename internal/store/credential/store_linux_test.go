package credential_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/store/credential"
)

func TestPrivateFilePrimitivesEnforceModesSymlinksAndTraversal(t *testing.T) {
	creds := credential.New(t.TempDir())

	for _, bad := range []string{"", ".", "..", "../escape", "a/b"} {
		if _, err := creds.ReadFile(bad, "file"); !errors.Is(err, credential.ErrInvalid) {
			t.Fatalf("ReadFile(ns=%q) = %v, want ErrInvalid", bad, err)
		}
		if _, err := creds.ReadFile("pki", bad); !errors.Is(err, credential.ErrInvalid) {
			t.Fatalf("ReadFile(name=%q) = %v, want ErrInvalid", bad, err)
		}
		if err := creds.WriteFile(bad, "file", []byte("x")); !errors.Is(err, credential.ErrInvalid) {
			t.Fatalf("WriteFile(ns=%q) = %v, want ErrInvalid", bad, err)
		}
		if err := creds.CreateFile("pki", bad, []byte("x")); !errors.Is(err, credential.ErrInvalid) {
			t.Fatalf("CreateFile(name=%q) = %v, want ErrInvalid", bad, err)
		}
		if err := creds.DeleteFile("pki", bad); !errors.Is(err, credential.ErrInvalid) {
			t.Fatalf("DeleteFile(name=%q) = %v, want ErrInvalid", bad, err)
		}
		if _, err := creds.ListFiles(bad); !errors.Is(err, credential.ErrInvalid) {
			t.Fatalf("ListFiles(ns=%q) = %v, want ErrInvalid", bad, err)
		}
	}

	if _, err := creds.ReadFile("pki", "root.crt"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ReadFile missing namespace = %v, want os.ErrNotExist", err)
	}

	if err := creds.WriteFile("pki", "root.crt", []byte("cert-v1")); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
	if err := creds.WriteFile("pki", "root.crt", []byte("cert-v2")); err != nil {
		t.Fatalf("WriteFile overwrite failed: %v", err)
	}
	got, err := creds.ReadFile("pki", "root.crt")
	if err != nil || !bytes.Equal(got, []byte("cert-v2")) {
		t.Fatalf("ReadFile = %q, %v; want cert-v2", got, err)
	}

	pkiDir := filepath.Join(creds.Directory(), "pki")
	certPath := filepath.Join(pkiDir, "root.crt")
	if info, err := os.Stat(pkiDir); err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("pki dir mode = %v, %v; want 0700", info, err)
	}
	if info, err := os.Stat(certPath); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("root.crt mode = %v, %v; want 0600", info, err)
	}

	// Exclusive create rejects existing files.
	if err := creds.CreateFile("pki", "root.crt", []byte("dup")); !errors.Is(err, os.ErrExist) {
		t.Fatalf("CreateFile on existing = %v, want os.ErrExist", err)
	}

	// Permissive file or directory fails closed.
	if err := os.Chmod(certPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := creds.ReadFile("pki", "root.crt"); !errors.Is(err, credential.ErrRecovery) {
		t.Fatalf("ReadFile accepted mode 0644 file: %v", err)
	}
	if err := creds.DeleteFile("pki", "root.crt"); !errors.Is(err, credential.ErrRecovery) {
		t.Fatalf("DeleteFile accepted mode 0644 file: %v", err)
	}
	if err := os.Chmod(certPath, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(pkiDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := creds.ReadFile("pki", "root.crt"); !errors.Is(err, credential.ErrRecovery) {
		t.Fatalf("ReadFile accepted mode 0755 dir: %v", err)
	}
	if err := creds.WriteFile("pki", "other.key", []byte("x")); !errors.Is(err, credential.ErrRecovery) {
		t.Fatalf("WriteFile accepted mode 0755 dir: %v", err)
	}
	if err := os.Chmod(pkiDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// Permissive credentials/ root directory also fails closed across all primitives.
	if err := os.Chmod(creds.Directory(), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := creds.ReadFile("pki", "root.crt"); !errors.Is(err, credential.ErrRecovery) {
		t.Fatalf("ReadFile accepted mode 0755 credentials root: %v", err)
	}
	if err := creds.WriteFile("pki", "other.key", []byte("x")); !errors.Is(err, credential.ErrRecovery) {
		t.Fatalf("WriteFile accepted mode 0755 credentials root: %v", err)
	}
	if _, err := creds.ListFiles("pki"); !errors.Is(err, credential.ErrRecovery) {
		t.Fatalf("ListFiles accepted mode 0755 credentials root: %v", err)
	}
	if err := creds.DeleteFile("pki", "root.crt"); !errors.Is(err, credential.ErrRecovery) {
		t.Fatalf("DeleteFile accepted mode 0755 credentials root: %v", err)
	}
	if err := os.Chmod(creds.Directory(), 0o700); err != nil {
		t.Fatal(err)
	}

	// Symlinked file fails closed.
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	linkPath := filepath.Join(pkiDir, "link.key")
	if err := os.Symlink(outside, linkPath); err != nil {
		t.Fatal(err)
	}
	if _, err := creds.ReadFile("pki", "link.key"); !errors.Is(err, credential.ErrRecovery) {
		t.Fatalf("ReadFile accepted symlink: %v", err)
	}
	if err := os.Remove(linkPath); err != nil {
		t.Fatal(err)
	}

	// Idempotent delete removes file and ignores subsequent deletes.
	if err := creds.DeleteFile("pki", "root.crt"); err != nil {
		t.Fatalf("DeleteFile failed: %v", err)
	}
	if err := creds.DeleteFile("pki", "root.crt"); err != nil {
		t.Fatalf("second DeleteFile failed: %v", err)
	}
	if _, err := creds.ReadFile("pki", "root.crt"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("deleted file still readable: %v", err)
	}
}

func TestEnsureSandboxTokenCreatesOnceVerifiesDigestAndRejectsTraversal(t *testing.T) {
	creds := credential.New(t.TempDir())
	for _, bad := range []string{"", "../escape", "a/b", "."} {
		if _, err := creds.ReadSandboxToken(bad); !errors.Is(err, credential.ErrInvalid) {
			t.Fatalf("ReadSandboxToken(%q) = %v, want ErrInvalid", bad, err)
		}
		if _, err := creds.EnsureSandboxToken(bad, ""); !errors.Is(err, credential.ErrInvalid) {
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
	if _, err = creds.EnsureSandboxToken("sandbox_1", auth.TokenDigest("foreign")); !errors.Is(err, credential.ErrRecovery) {
		t.Fatalf("replaced credential file accepted: %v", err)
	}
	if err = os.Remove(filepath.Join(creds.Directory(), "sandboxes", "sandbox_1")); err != nil {
		t.Fatal(err)
	}
	if _, err = creds.EnsureSandboxToken("sandbox_1", auth.TokenDigest(first)); !errors.Is(err, credential.ErrRecovery) {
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
	creds := credential.New(t.TempDir())
	entry := map[string]credential.SecretEntry{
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
	if _, err = creds.CreateTenantSecretVersion("tenant", entry, 2); !errors.Is(err, credential.ErrLimitExceeded) {
		t.Fatalf("expected ErrLimitExceeded above cap, got %v", err)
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
	if err = creds.DeleteSecretVersion(version); !errors.Is(err, credential.ErrRecovery) {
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
