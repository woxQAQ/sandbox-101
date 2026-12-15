package proxy

import (
	"bytes"
	"errors"
	"testing"
	"time"

	credstore "github.com/woxQAQ/silo/internal/store/credential"
)

func TestEnsureManagedAuthorityLifecycleAndFailClosed(t *testing.T) {
	t.Parallel()
	creds := credstore.New(t.TempDir())
	t0 := time.Now().UTC().Truncate(time.Second)

	first, err := EnsureManagedAuthority(creds, t0)
	if err != nil {
		t.Fatalf("initial EnsureManagedAuthority = %v", err)
	}
	reloaded, err := EnsureManagedAuthority(creds, t0.Add(time.Hour))
	if err != nil {
		t.Fatalf("reload EnsureManagedAuthority = %v", err)
	}
	if !bytes.Equal(first.RootCertPEM(), reloaded.RootCertPEM()) {
		t.Fatal("root CA changed across reload")
	}

	// Legitimately expired Intermediate CA signed by our local Root CA rotates automatically.
	expiredAt := first.IntermediateNotAfter().Add(time.Hour)
	rotated, err := EnsureManagedAuthority(creds, expiredAt)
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
	if _, err := EnsureManagedAuthority(creds, expiredAt); !errors.Is(err, credstore.ErrRecovery) {
		t.Fatalf("corrupted intermediate.crt = %v, want credential.ErrRecovery", err)
	}

	// Foreign intermediate CA signed by an unrelated Root CA must also fail closed.
	otherRootCert, otherRootKey, err := GenerateRootCA(expiredAt)
	if err != nil {
		t.Fatal(err)
	}
	foreignInterCert, foreignInterKey, err := IssueIntermediateCA(otherRootCert, otherRootKey, expiredAt)
	if err != nil {
		t.Fatal(err)
	}
	if err := creds.WriteFile(pkiCredentialNamespace, "intermediate.crt", foreignInterCert); err != nil {
		t.Fatal(err)
	}
	if err := creds.WriteFile(pkiCredentialNamespace, "intermediate.key", foreignInterKey); err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureManagedAuthority(creds, expiredAt); !errors.Is(err, credstore.ErrRecovery) {
		t.Fatalf("foreign intermediate CA = %v, want credential.ErrRecovery", err)
	}
}
