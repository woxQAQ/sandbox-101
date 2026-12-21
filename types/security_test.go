package types_test

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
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
		{"api.example.org", "Forwarded", "for=1.2.3.4"},
		{"api.example.org", "X-Forwarded-Host", "evil.example.org"},
		{"api.example.org", "X-Original-Url", "/admin"},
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
