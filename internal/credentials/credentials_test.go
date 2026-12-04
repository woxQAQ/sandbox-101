package credentials_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/woxQAQ/haven/internal/credentials"
	"github.com/woxQAQ/haven/internal/errs"
)

func TestEnsureSandboxTokenCreatesOnceAndVerifiesCommittedDigest(t *testing.T) {
	store := credentials.NewStore(t.TempDir())
	first, err := store.EnsureSandboxToken("sandbox_1", "")
	if err != nil || len(first) < 32 {
		t.Fatalf("first delivery returned a weak token: %q, %v", first, err)
	}
	// The exclusive file wins over regeneration attempts.
	second, err := store.EnsureSandboxToken("sandbox_1", "")
	if err != nil || second != first {
		t.Fatalf("second delivery reissued a different token: %q vs %q, %v", second, first, err)
	}
	if credentials.TokenDigest(first) == "" || credentials.TokenDigest(first) == credentials.TokenDigest("other") {
		t.Fatal("token digest is not stable per token")
	}
	// A committed digest requires the exact stored token.
	if _, err = store.EnsureSandboxToken("sandbox_1", credentials.TokenDigest(first)); err != nil {
		t.Fatal(err)
	}
	if _, err = store.EnsureSandboxToken("sandbox_1", credentials.TokenDigest("foreign")); !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatalf("replaced credential file accepted: %v", err)
	}
	// A committed digest without a file refuses to invent a different value.
	if err = os.Remove(filepath.Join(store.Directory(), "sandboxes", "sandbox_1")); err != nil {
		t.Fatal(err)
	}
	if _, err = store.EnsureSandboxToken("sandbox_1", credentials.TokenDigest(first)); !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatalf("missing committed token reissued: %v", err)
	}
	// Uncommitted material may be reused by the resuming delivery.
	if _, err = store.EnsureSandboxToken("sandbox_2", ""); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(store.Directory(), "sandboxes", "sandbox_2"))
	if err != nil || len(body) < 32 {
		t.Fatalf("credential file missing or weak: %v", err)
	}
	info, err := os.Stat(filepath.Join(store.Directory(), "sandboxes", "sandbox_2"))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("credential file is not private: %+v, %v", info, err)
	}
}

func TestSecretVersionsAreImmutableAndTenantScoped(t *testing.T) {
	store := credentials.NewStore(t.TempDir())
	version, err := store.WriteSecretVersion("tenant", map[string]string{
		"TOKEN": "fixture-value-never-a-real-credential",
	})
	if err != nil || !strings.HasPrefix(version, "cred-") {
		t.Fatalf("version identity missing: %q, %v", version, err)
	}
	resolved, err := store.ReadSecretVersion(version)
	if err != nil || resolved.Tenant != "tenant" || resolved.Values["TOKEN"] == "" {
		t.Fatalf("version resolution failed: %+v, %v", resolved, err)
	}
	if _, err = store.ReadSecretVersion("cred-not-a-version"); err == nil {
		t.Fatal("malformed version identity accepted")
	}
	if _, err = store.ReadSecretVersion("cred-ffffffffffffffffffffffff"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unknown version returned %v", err)
	}
	// Foreign or permissive files fail closed.
	path := filepath.Join(store.Directory(), "secrets", version)
	if err = os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err = store.ReadSecretVersion(version); err == nil {
		t.Fatal("public credential file accepted")
	}
}
