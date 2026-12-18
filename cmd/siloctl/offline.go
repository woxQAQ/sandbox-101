package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"fmt"
	"time"

	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/types"
)

// RunToken signs capabilities or verifies them against a pinned public key.
func (c *CLI) RunToken(_ context.Context, args []string) error {
	op, args := split(args)
	f := flags()
	var key, file string
	switch op {
	case "mint":
		f.StringVar(&key, "private-key", "", "Ed25519 signing key file")
		f.StringVar(&file, "file", "-", "capability claims")
	case "inspect":
		f.StringVar(&key, "public-key", "", "trusted Ed25519 verification key file")
		f.StringVar(&file, "token-file", "-", "signed capability")
	default:
		return badUsage
	}
	if err := parse(f, args, 0); err != nil {
		return err
	}
	if key == "" || (key == "-" && file == "-") {
		return badUsage
	}
	encoded, err := c.input(key, op == "mint")
	if err != nil {
		return err
	}
	defer clear(encoded)
	raw, err := base64.StdEncoding.Strict().AppendDecode(nil, bytes.TrimSpace(encoded))
	defer clear(raw)
	if err != nil {
		return inputError("expected a base64 Ed25519 key")
	}
	if op == "mint" {
		return c.mint(raw, file)
	}
	if len(raw) != ed25519.PublicKeySize {
		return inputError("invalid Ed25519 public key")
	}
	token, err := c.input(file, true)
	if err != nil {
		return err
	}
	defer clear(token)
	claims, err := types.VerifyCapability(string(bytes.TrimSpace(token)), pinnedKey(raw), time.Now())
	if err != nil {
		return inputError("invalid or expired capability")
	}
	return c.output(claims, nil)
}

type pinnedKey ed25519.PublicKey

func (key pinnedKey) PublicKey(string) (ed25519.PublicKey, bool) {
	return ed25519.PublicKey(key), true
}

func (c *CLI) mint(raw []byte, file string) error {
	if len(raw) != ed25519.SeedSize && len(raw) != ed25519.PrivateKeySize {
		return inputError("invalid Ed25519 private key length")
	}
	key := ed25519.NewKeyFromSeed(raw[:ed25519.SeedSize])
	defer clear(key)
	if len(raw) == ed25519.PrivateKeySize && !key.Equal(ed25519.PrivateKey(raw)) {
		return inputError("inconsistent Ed25519 private key")
	}
	var claims types.Capability
	if err := c.readJSON(file, &claims, false); err != nil {
		return err
	}
	token, err := sdk.MintCapability(key, claims)
	if err != nil {
		return inputError("invalid or expired capability claims")
	}
	_, err = fmt.Fprintln(c.Stdout, token)
	return err
}

// RunSecret seals plaintext locally with namespace-bound additional data.
func (c *CLI) RunSecret(_ context.Context, args []string) error {
	op, args := split(args)
	if op != "seal" {
		return badUsage
	}
	f := flags()
	namespace := f.String("namespace", "", "capability namespace")
	key := f.String("public-key", "", "egress public key JSON")
	file := f.String("file", "-", "private secret bundle JSON")
	if err := parse(f, args, 0); err != nil {
		return err
	}
	if *namespace == "" || *key == "" || (*key == "-" && *file == "-") {
		return badUsage
	}
	var pub types.EgressPublicKey
	if err := c.readJSON(*key, &pub, false); err != nil {
		return err
	}
	var bundle types.SecretBundle
	if err := c.readJSON(*file, &bundle, true); err != nil {
		return err
	}
	blob, err := sdk.SealSecretBundleForNamespace(pub, *namespace, bundle)
	if err != nil {
		return inputError("cannot seal bundle, check namespace, egress key and bundle size")
	}
	_, err = fmt.Fprintln(c.Stdout, base64.StdEncoding.EncodeToString(blob))
	return err
}
