package store_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/store"
)

func TestEnsureSandboxTokenCreatesOnceVerifiesDigestAndRejectsTraversal(t *testing.T) {
	creds := store.NewCredentialStore(t.TempDir())
	for _, bad := range []string{
		"",
		"../escape",
		"a/b",
		".",
	} {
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
	if _, err = creds.EnsureSandboxToken("sandbox_1", auth.TokenDigest("foreign")); !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatalf("replaced credential file accepted: %v", err)
	}
	if err = os.Remove(filepath.Join(creds.Directory(), "sandboxes", "sandbox_1")); err != nil {
		t.Fatal(err)
	}
	if _, err = creds.EnsureSandboxToken("sandbox_1", auth.TokenDigest(first)); !errors.Is(err, errs.ErrManualRecovery) {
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
			Value: "fixture-value-never-a-real-credential",
			Hosts: []string{
				"api.example.com",
			},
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
	if err = creds.DeleteSecretVersion(version); !errors.Is(err, errs.ErrManualRecovery) {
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
