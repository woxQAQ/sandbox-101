package types_test

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/silo/types"
)

type trustedKeys map[string]ed25519.PublicKey

func (keys trustedKeys) PublicKey(id string) (ed25519.PublicKey, bool) {
	key, ok := keys[id]
	return key, ok
}

func TestCapabilityScopeAndExpiry(t *testing.T) {
	pub, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	keys := trustedKeys{
		"issuer": pub,
	}
	now := time.Now().UTC()
	grant := types.Capability{
		KeyID:        "issuer",
		Namespace:    "team",
		SandboxID:    "sb1",
		ExpiresAt:    now.Add(time.Hour),
		Actions:      []types.Action{types.ActionPortOpen},
		AllowedPorts: []uint16{443},
	}
	token, err := types.SignCapability(private, grant)
	if err != nil {
		t.Fatal(err)
	}
	verified, err := types.VerifyCapability(token, keys, now)
	if err != nil {
		t.Fatal(err)
	}
	if !verified.Permits(types.ActionPortOpen, "sb1", 443) {
		t.Fatal("original scope denied")
	}
	if verified.Permits(types.ActionPortOpen, "sb2", 443) || verified.Permits(types.ActionPortOpen, "sb1", 80) || verified.Permits(types.ActionSessionOpen, "sb1", 0) {
		t.Fatal("scope broadened")
	}
	if _, err := types.VerifyCapability(token, keys, grant.ExpiresAt); err == nil {
		t.Fatal("accepted at expiration")
	}
	if _, err := types.VerifyCapability(token, trustedKeys{}, now); err == nil {
		t.Fatal("unknown issuer accepted")
	}
	// Preserve the signature and substitute a well-formed, less restrictive grant.
	parts := strings.Split(token, ".")
	grant.AllowedPorts = nil
	raw, err := json.Marshal(grant)
	if err != nil {
		t.Fatal(err)
	}
	parts[1] = base64.RawURLEncoding.EncodeToString(raw)
	if _, err := types.VerifyCapability(strings.Join(parts, "."), keys, now); err == nil {
		t.Fatal("modified grant accepted")
	}
}

func TestCredentialEnvelopeBindsRecipientContextAndContents(t *testing.T) {
	pub, key, err := types.GenerateEgressKeyPair("key-1")
	if err != nil {
		t.Fatal(err)
	}
	bundle := types.SecretBundle{
		Rules: []types.SecretRule{
			{
				Host:   "api.example.org",
				Kind:   types.SecretInjectionHeader,
				Header: "Authorization",
				Value:  "private fixture value",
			},
			{
				Host:        "api.example.org",
				Kind:        types.SecretInjectionPlaceholder,
				Placeholder: "$TOKEN",
				Value:       "replacement",
			},
		},
	}
	aad := []byte("ns-A")
	blob, err := types.SealSecretBundle(pub, bundle, aad)
	if err != nil {
		t.Fatal(err)
	}
	got, err := types.OpenSecretBundle(key, blob, aad)
	if err != nil || !reflect.DeepEqual(got, bundle) {
		t.Fatal("credential round trip failed", err)
	}
	_, other, err := types.GenerateEgressKeyPair(pub.KeyID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := types.OpenSecretBundle(other, blob, aad); err == nil {
		t.Fatal("wrong key accepted")
	}
	if _, err := types.OpenSecretBundle(key, blob, []byte("ns-B")); err == nil {
		t.Fatal("wrong context accepted")
	}
	for i := range blob {
		changed := bytes.Clone(blob)
		changed[i] ^= 1
		if _, err := types.OpenSecretBundle(key, changed, aad); err == nil {
			t.Fatalf("accepted modified byte %d", i)
		}
		if _, err := types.OpenSecretBundle(key, blob[:i], aad); err == nil {
			t.Fatalf("accepted truncated blob at %d", i)
		}
	}
}

func TestUnsafeCredentialRulesCannotBeSealed(t *testing.T) {
	pub, _, err := types.GenerateEgressKeyPair("key")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		host   string
		header string
		value  string
	}{
		{"*.example.org", "Authorization", "secret"},
		{"api.example.org:443", "Authorization", "secret"},
		{"api.example.org", "TrAnSfEr-EnCoDiNg", "chunked"},
		{"api.example.org", "Host", "other.example.org"},
		{"api.example.org", "X-Key\r\nOther", "secret"},
		{"api.example.org", "X-Key", "secret\r\nOther: value"},
	} {
		rule := types.SecretRule{
			Kind:   types.SecretInjectionHeader,
			Host:   tc.host,
			Header: tc.header,
			Value:  tc.value,
		}
		if _, err := types.SealSecretBundle(pub, types.SecretBundle{
			Rules: []types.SecretRule{rule},
		}, nil); err == nil {
			t.Fatal("unsafe rule accepted")
		}
	}
}

func TestPublicFailurePreservesReconciliationWithoutDiagnostics(t *testing.T) {
	private := "Authorization: Bearer sensitive\nCookie: sensitive\nhttps://host/path?q=sensitive /srv/private SELECT * FROM secret\ngoroutine 2"
	cause := errors.New(private)
	failure := types.NewError(types.ErrCodeOutcomeUnknown, "capture", private, cause)
	failure.InstanceID = "hidden-instance"
	failure.TargetID = "snap-7"
	failure.Revision = 11
	wrapped := fmt.Errorf("%s: %w", private, failure)
	if !errors.Is(wrapped, cause) {
		t.Fatal("lost internal cause")
	}
	public := types.ToAPIError(wrapped, "req-1")
	if public.Recovery != types.RecoveryOutcomeUnknown || public.TargetID != "snap-7" || public.RequestID != "req-1" {
		t.Fatal("missing reconciliation fields")
	}
	failure.TargetID = "/srv/private"
	for _, out := range []types.APIError{
		public,
		types.ToAPIError(wrapped, private),
		types.ToAPIError(cause, private),
	} {
		raw, err := json.Marshal(out)
		if err != nil {
			t.Fatal(err)
		}
		for _, value := range []string{
			"sensitive",
			"Authorization",
			"Cookie",
			"https://",
			"/srv",
			"SELECT",
			"goroutine",
			"hidden-instance",
		} {
			if bytes.Contains(raw, []byte(value)) {
				t.Fatalf("leaked %s", value)
			}
		}
	}
}
