package application

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/internal/store/credential"
)

func TestEnsureManagedEgressAuthorityLifecycleAndFailClosed(t *testing.T) {
	t.Parallel()
	creds := credential.New(t.TempDir())
	t0 := time.Now().UTC().Truncate(time.Second)

	first, err := ensureManagedEgressAuthority(creds, t0)
	if err != nil {
		t.Fatalf("initial ensureManagedEgressAuthority = %v", err)
	}
	reloaded, err := ensureManagedEgressAuthority(creds, t0.Add(time.Hour))
	if err != nil {
		t.Fatalf("reload ensureManagedEgressAuthority = %v", err)
	}
	if !bytes.Equal(first.RootCertPEM(), reloaded.RootCertPEM()) {
		t.Fatal("root CA changed across reload")
	}

	// Legitimately expired Intermediate CA signed by our local Root CA rotates automatically.
	expiredAt := first.IntermediateNotAfter().Add(time.Hour)
	rotated, err := ensureManagedEgressAuthority(creds, expiredAt)
	if err != nil {
		t.Fatalf("auto-rotate expired intermediate CA = %v", err)
	}
	if !bytes.Equal(first.RootCertPEM(), rotated.RootCertPEM()) {
		t.Fatal("root CA changed during expired intermediate auto-rotation")
	}
	if !rotated.IntermediateNotAfter().After(first.IntermediateNotAfter()) {
		t.Fatalf("expected rotated intermediate expiry > %v, got %v", first.IntermediateNotAfter(), rotated.IntermediateNotAfter())
	}

	// Corrupted or tampered intermediate material MUST fail closed with credential.ErrRecovery
	// rather than being silently overwritten.
	if err := creds.WriteFile(pkiCredentialNamespace, "intermediate.crt", []byte("corrupted-pem")); err != nil {
		t.Fatal(err)
	}
	if _, err := ensureManagedEgressAuthority(creds, expiredAt); !errors.Is(err, credential.ErrRecovery) {
		t.Fatalf("corrupted intermediate.crt = %v, want credential.ErrRecovery", err)
	}

	// Foreign intermediate CA signed by an unrelated Root CA must also fail closed.
	otherRootCert, otherRootKey, err := egress.GenerateRootCA(expiredAt)
	if err != nil {
		t.Fatal(err)
	}
	foreignInterCert, foreignInterKey, err := egress.IssueIntermediateCA(otherRootCert, otherRootKey, expiredAt)
	if err != nil {
		t.Fatal(err)
	}
	if err := creds.WriteFile(pkiCredentialNamespace, "intermediate.crt", foreignInterCert); err != nil {
		t.Fatal(err)
	}
	if err := creds.WriteFile(pkiCredentialNamespace, "intermediate.key", foreignInterKey); err != nil {
		t.Fatal(err)
	}
	if _, err := ensureManagedEgressAuthority(creds, expiredAt); !errors.Is(err, credential.ErrRecovery) {
		t.Fatalf("foreign intermediate CA = %v, want credential.ErrRecovery", err)
	}
}

func TestReadBoundedRegularFileEnforcesPrivateAndNoFollow(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	priv := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(priv, []byte("secret-key"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := readBoundedRegularFile(priv, true)
	if err != nil || string(got) != "secret-key" {
		t.Fatalf("readBoundedRegularFile(0600) = %q, %v", got, err)
	}

	if err := os.Chmod(priv, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := readBoundedRegularFile(priv, true); err == nil {
		t.Fatal("expected mode-0644 private file to fail closed")
	}
	if _, err := readBoundedRegularFile(priv, false); err != nil {
		t.Fatalf("public file with mode 0644 should succeed, got %v", err)
	}

	link := filepath.Join(dir, "key.link")
	if err := os.Symlink(priv, link); err != nil {
		t.Fatal(err)
	}
	if _, err := readBoundedRegularFile(link, false); err == nil {
		t.Fatal("expected symlink to fail closed with O_NOFOLLOW")
	}
}
