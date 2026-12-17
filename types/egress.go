package types

import "crypto/ecdh"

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
	panic("unimplemented")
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
	panic("unimplemented")
}

// SecretBundle is the plaintext credential payload sealed offline by callers
// and decrypted exclusively in silo-egress memory.
type SecretBundle struct {
	Rules []SecretRule `json:"rules"`
}

// Validate checks rule count limits and every SecretRule invariant.
func (b SecretBundle) Validate() error {
	panic("unimplemented")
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
	panic("unimplemented")
}

// EgressPublicKey identifies an X25519 public key exposed by silo-egress so
// callers can seal SecretBundle payloads offline.
type EgressPublicKey struct {
	KeyID string `json:"key_id"`
	Key   []byte `json:"key"`
}

// ECDH validates and returns the underlying X25519 public key.
func (k EgressPublicKey) ECDH() (*ecdh.PublicKey, error) {
	panic("unimplemented")
}

// EgressPrivateKey pairs a key identifier with an X25519 private key retained
// solely in silo-egress memory.
type EgressPrivateKey struct {
	KeyID string
	Key   *ecdh.PrivateKey
}

// GenerateEgressKeyPair creates a fresh X25519 key pair for SealedBlob sealing.
func GenerateEgressKeyPair(keyID string) (EgressPublicKey, EgressPrivateKey, error) {
	panic("unimplemented")
}

// SealSecretBundle validates bundle and seals it for recipient using ephemeral
// X25519 + HKDF-SHA256 + AES-256-GCM bound to aad.
// Wire layout: [1B version=1][1B key_id_len][key_id][32B ephemeral X25519 pub]
// [12B GCM nonce][AES-256-GCM ciphertext+tag], with the header prefix and aad
// authenticated as GCM associated data.
func SealSecretBundle(recipient EgressPublicKey, bundle SecretBundle, aad []byte) ([]byte, error) {
	panic("unimplemented")
}

// OpenSecretBundle verifies envelope framing and key identity, decrypts blob
// with privateKey and aad, and validates the decoded SecretBundle.
func OpenSecretBundle(privateKey EgressPrivateKey, blob, aad []byte) (SecretBundle, error) {
	panic("unimplemented")
}

// ValidateExactHost validates a lowercase exact hostname and rejects wildcards,
// schemes, ports, paths, whitespace, and control characters.
func ValidateExactHost(host string) error {
	panic("unimplemented")
}

// ValidateInjectionHeader validates an HTTP header name for credential
// injection and rejects framing or hop-by-hop headers.
func ValidateInjectionHeader(name string) error {
	panic("unimplemented")
}
