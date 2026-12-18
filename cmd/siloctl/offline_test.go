package main

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/silo/types"
)

func TestSealBindsNamespaceWithoutEchoingInput(t *testing.T) {
	pub, key, err := types.GenerateEgressKeyPair("test")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "public.json")
	encoded, err := json.Marshal(pub)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	const secret = "sensitive-test-value"
	bundle := `{"rules":[{"host":"example.com","kind":"header","header":"Authorization","value":"` + secret + `"}]}`
	args := []string{"secret", "seal", "--namespace", "team", "--public-key", path}
	var out, diag bytes.Buffer
	cli := CLI{
		Stdin:  strings.NewReader(bundle),
		Stdout: &out,
		Stderr: &diag,
	}
	if cli.Run(t.Context(), args) != 0 || diag.Len() != 0 || strings.Contains(out.String(), secret) {
		t.Fatal("seal failed or exposed plaintext")
	}
	blob, err := base64.StdEncoding.DecodeString(strings.TrimSpace(out.String()))
	if err != nil {
		t.Fatal(err)
	}
	opened, err := types.OpenSecretBundle(key, blob, []byte("team"))
	if err != nil || len(opened.Rules) != 1 || opened.Rules[0].Value != secret {
		t.Fatal("sealed credentials did not round trip")
	}
	if _, err := types.OpenSecretBundle(key, blob, []byte("other")); err == nil {
		t.Fatal("ciphertext accepted in another namespace")
	}
	out.Reset()
	cli.Stdin = strings.NewReader(bundle + `{"` + secret + `":true}`)
	if cli.Run(t.Context(), args) == 0 || out.Len() != 0 || strings.Contains(diag.String(), secret) {
		t.Fatal("trailing input accepted or exposed")
	}
}

func TestTokenRequiresPrivateInputAndTrustedSignature(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "signing-key")
	encoded := base64.StdEncoding.EncodeToString(key)
	if err := os.WriteFile(path, []byte(encoded), 0o600); err != nil {
		t.Fatal(err)
	}
	claims := types.Capability{
		KeyID:        "issuer",
		Namespace:    "team",
		ExpiresAt:    time.Now().Add(time.Hour),
		Actions:      []types.Action{types.ActionPortOpen},
		AllowedPorts: []uint16{443},
	}
	data, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	var out, diag bytes.Buffer
	cli := CLI{
		Stdin:  bytes.NewReader(data),
		Stdout: &out,
		Stderr: &diag,
	}
	mint := []string{"token", "mint", "--private-key", path}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if cli.Run(t.Context(), mint) == 0 || out.Len() != 0 || strings.Contains(diag.String(), encoded) {
		t.Fatal("insecure signing key accepted or exposed")
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	cli.Stdin = bytes.NewReader(data)
	diag.Reset()
	if cli.Run(t.Context(), mint) != 0 || diag.Len() != 0 {
		t.Fatal("mint failed or wrote diagnostics")
	}
	token := strings.TrimSpace(out.String())
	inspect := []string{"token", "inspect", "--public-key", path}
	for _, trusted := range []bool{false, true} {
		key := make([]byte, ed25519.PublicKeySize)
		if trusted {
			copy(key, pub)
		}
		if err := os.WriteFile(path, base64.StdEncoding.AppendEncode(nil, key), 0o600); err != nil {
			t.Fatal(err)
		}
		cli.Stdin = strings.NewReader(token)
		out.Reset()
		diag.Reset()
		code := cli.Run(t.Context(), inspect)
		if (code == 0) != trusted || strings.Contains(diag.String(), token) {
			t.Fatal("signature trust mismatch or token disclosure")
		}
		if !trusted && out.Len() != 0 {
			t.Fatal("unverified claims exposed")
		}
		if trusted && !bytes.Equal(bytes.TrimSpace(out.Bytes()), data) {
			t.Fatal("verified claims changed")
		}
	}
}
