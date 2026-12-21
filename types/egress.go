package types

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/netip"
	"strings"
	"unicode"
)

// Envelope format and policy limits for declarative host-side egress sealing.
const (
	SealedBlobVersion  uint8 = 1
	MaxAllowedHosts          = 256
	MaxSecretRules           = 128
	MaxSealedBlobBytes       = 256 << 10
)

// SecretInjectionKind selects how silo-egress injects an authorized credential
// into outbound requests targeting an exact host.
type SecretInjectionKind string

const (
	SecretInjectionHeader      SecretInjectionKind = "header"
	SecretInjectionPlaceholder SecretInjectionKind = "placeholder"
)

// Valid reports whether k is a defined SecretInjectionKind.
func (k SecretInjectionKind) Valid() bool {
	return k == SecretInjectionHeader || k == SecretInjectionPlaceholder
}

// SecretRule binds one credential value to an exact destination hostname.
// Wildcard host patterns are forbidden.
type SecretRule struct {
	Host        string              `json:"host"`
	Kind        SecretInjectionKind `json:"kind"`
	Header      string              `json:"header,omitempty"`
	Placeholder string              `json:"placeholder,omitempty"`
	Value       string              `json:"value"`
}

// Validate checks host exactness, injection kind invariants, header safety, and
// non-empty secret values.
func (r SecretRule) Validate() error {
	if err := ValidateExactHost(r.Host); err != nil {
		return err
	}
	if !r.Kind.Valid() || !safeValue(r.Value) {
		return errRule
	}
	if r.Kind == SecretInjectionHeader {
		if r.Placeholder != "" {
			return errRule
		}
		return ValidateInjectionHeader(r.Header)
	}
	if r.Header != "" || !safeValue(r.Placeholder) {
		return errRule
	}
	return nil
}

// SecretBundle is the plaintext credential payload sealed offline by callers
// and decrypted exclusively in silo-egress memory.
type SecretBundle struct {
	Rules []SecretRule `json:"rules"`
}

// Validate checks rule count limits and every SecretRule invariant.
func (b SecretBundle) Validate() error {
	if len(b.Rules) == 0 || len(b.Rules) > MaxSecretRules {
		return errRule
	}
	for _, rule := range b.Rules {
		if err := rule.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// EgressSpec declares host-side outbound access and encrypted credentials.
// An empty AllowedHosts slice enforces complete network isolation without any
// separate network-mode enum.
type EgressSpec struct {
	AllowedHosts []string `json:"allowed_hosts"`
	SealedBlob   []byte   `json:"sealed_blob,omitempty"`
}

// Validate verifies that every allowed host is an exact hostname without
// wildcards and that SealedBlob obeys size and envelope version bounds.
func (s EgressSpec) Validate() error {
	if len(s.AllowedHosts) > MaxAllowedHosts {
		return errors.New("too many allowed hosts")
	}
	for _, host := range s.AllowedHosts {
		if err := ValidateExactHost(host); err != nil {
			return err
		}
	}
	if len(s.SealedBlob) > 0 {
		_, err := envelopeHeader(s.SealedBlob)
		return err
	}
	return nil
}

// EgressPublicKey identifies an X25519 public key exposed by silo-egress so
// callers can seal SecretBundle payloads offline.
type EgressPublicKey struct {
	KeyID string `json:"key_id"`
	Key   []byte `json:"key"`
}

// ECDH validates and returns the underlying X25519 public key.
func (k EgressPublicKey) ECDH() (*ecdh.PublicKey, error) {
	if !validKeyID(k.KeyID) {
		return nil, errEnvelope
	}
	return ecdh.X25519().NewPublicKey(k.Key)
}

// EgressPrivateKey pairs a key identifier with an X25519 private key retained
// solely in silo-egress memory.
type EgressPrivateKey struct {
	KeyID string
	Key   *ecdh.PrivateKey
}

// GenerateEgressKeyPair creates a fresh X25519 key pair for SealedBlob sealing.
func GenerateEgressKeyPair(keyID string) (EgressPublicKey, EgressPrivateKey, error) {
	if !validKeyID(keyID) {
		return EgressPublicKey{}, EgressPrivateKey{}, errEnvelope
	}
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return EgressPublicKey{}, EgressPrivateKey{}, err
	}
	return EgressPublicKey{
		KeyID: keyID,
		Key:   key.PublicKey().Bytes(),
	}, EgressPrivateKey{
		KeyID: keyID,
		Key:   key,
	}, nil
}

// SealSecretBundle validates bundle and seals it for recipient using ephemeral
// X25519 + HKDF-SHA256 + AES-256-GCM bound to aad.
// HKDF uses an empty salt and the info string "silo/egress/sealed-blob/v1".
// Wire layout: [1B version=1][1B key_id_len][key_id][32B ephemeral X25519 pub]
// [12B GCM nonce][AES-256-GCM ciphertext+tag], with the header prefix and aad
// authenticated as GCM associated data.
func SealSecretBundle(recipient EgressPublicKey, bundle SecretBundle, aad []byte) ([]byte, error) {
	if err := bundle.Validate(); err != nil {
		return nil, err
	}
	public, err := recipient.ECDH()
	if err != nil {
		return nil, err
	}
	plain, err := json.Marshal(bundle)
	if err != nil {
		return nil, errEnvelope
	}
	defer clear(plain)
	ephemeral, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	gcm, err := envelopeCipher(ephemeral, public)
	if err != nil {
		return nil, err
	}
	header := []byte{SealedBlobVersion, byte(len(recipient.KeyID))}
	header = append(header, recipient.KeyID...)
	header = append(header, ephemeral.PublicKey().Bytes()...)
	if len(header)+gcm.Overhead()+len(plain) > MaxSealedBlobBytes {
		return nil, errEnvelope
	}
	return gcm.Seal(header, nil, plain, bytes.Join([][]byte{header, aad}, nil)), nil
}

// OpenSecretBundle verifies envelope framing and key identity, decrypts blob
// with privateKey and aad, and validates the decoded SecretBundle.
func OpenSecretBundle(privateKey EgressPrivateKey, blob, aad []byte) (SecretBundle, error) {
	header, err := envelopeHeader(blob)
	if err != nil || privateKey.Key == nil {
		return SecretBundle{}, errEnvelope
	}
	keyEnd := len(header) - x25519Bytes
	if string(header[2:keyEnd]) != privateKey.KeyID {
		return SecretBundle{}, errEnvelope
	}
	peer, err := ecdh.X25519().NewPublicKey(header[keyEnd:])
	if err != nil {
		return SecretBundle{}, errEnvelope
	}
	gcm, err := envelopeCipher(privateKey.Key, peer)
	if err != nil {
		return SecretBundle{}, errEnvelope
	}
	plain, err := gcm.Open(nil, nil, blob[len(header):], bytes.Join([][]byte{header, aad}, nil))
	if err != nil {
		return SecretBundle{}, errEnvelope
	}
	defer clear(plain)
	var bundle SecretBundle
	if json.Unmarshal(plain, &bundle) != nil || bundle.Validate() != nil {
		return SecretBundle{}, errEnvelope
	}
	return bundle, nil
}

// ValidateExactHost validates a lowercase exact hostname and rejects wildcards,
// schemes, ports, paths, whitespace, and control characters.
func ValidateExactHost(host string) error {
	if len(host) > 253 {
		return errHost
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return errHost
	}
	for label := range strings.SplitSeq(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return errHost
		}
		for _, r := range label {
			if !isLowerOrDigit(r) && r != '-' {
				return errHost
			}
		}
	}
	return nil
}

// ValidateInjectionHeader validates an HTTP header name for credential
// injection and rejects framing or hop-by-hop headers.
func ValidateInjectionHeader(name string) error {
	if name == "" {
		return errHeader
	}
	for _, r := range name {
		if r > 127 || !isToken(r) {
			return errHeader
		}
	}
	switch strings.ToLower(name) {
	case "host",
		"content-length",
		"transfer-encoding",
		"connection",
		"keep-alive",
		"proxy-authenticate",
		"proxy-authorization",
		"proxy-connection",
		"te",
		"trailer",
		"upgrade",
		"forwarded",
		"x-forwarded-host",
		"x-forwarded-port",
		"x-forwarded-proto",
		"x-original-url",
		"x-rewrite-url":
		return errHeader
	}
	return nil
}

var (
	errRule     = errors.New("invalid credential injection rule")
	errHeader   = errors.New("invalid credential injection header")
	errHost     = errors.New("invalid exact hostname")
	errEnvelope = errors.New("invalid sealed credential envelope")
)

func isLowerOrDigit(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= '0' && r <= '9'
}

func isToken(r rune) bool {
	return isLowerOrDigit(r) || r >= 'A' && r <= 'Z' || strings.ContainsRune("!#$%&'*+-.^_\x60|~", r)
}

func safeValue(v string) bool {
	return strings.TrimSpace(v) != "" && validText(v) && strings.IndexFunc(v, unicode.IsControl) < 0
}

func validKeyID(id string) bool {
	return len(id) <= 255 && requireID(id) == nil
}

const x25519Bytes = 32

// NewGCMWithRandomNonce prepends its 12-byte nonce and appends a 16-byte tag.
func envelopeHeader(blob []byte) ([]byte, error) {
	if len(blob) < 2 || len(blob) > MaxSealedBlobBytes || blob[0] != SealedBlobVersion {
		return nil, errEnvelope
	}
	end := 2 + int(blob[1])
	size := end + x25519Bytes
	if len(blob) <= size+12+16 || !validKeyID(string(blob[2:end])) {
		return nil, errEnvelope
	}
	return blob[:size], nil
}

func envelopeCipher(private *ecdh.PrivateKey, peer *ecdh.PublicKey) (cipher.AEAD, error) {
	secret, err := private.ECDH(peer)
	if err != nil {
		return nil, errEnvelope
	}
	defer clear(secret)
	key, err := hkdf.Key(sha256.New, secret, nil, "silo/egress/sealed-blob/v1", 32)
	if err != nil {
		return nil, err
	}
	defer clear(key)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}
