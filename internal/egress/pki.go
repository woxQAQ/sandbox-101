package egress

import (
	"crypto/tls"
	"time"

	"github.com/woxQAQ/silo/types"
)

// KeyMaterial holds silo-egress's exclusive X25519 SealedBlob key pair and
// ECDSA P-256 MITM Root CA loaded from or created inside a 0700 KeyDir so
// KeyID and CAPEM remain stable across process restarts for hot adoption.
type KeyMaterial struct {
	SealPublic  types.EgressPublicKey
	SealPrivate types.EgressPrivateKey
	CA          *CA
}

// CA manages the in-memory ECDSA P-256 MITM Root CA private key and a bounded
// cache of short-lived leaf certificates signed per exact hostname.
type CA struct{}

// LoadOrCreateKeyMaterial loads existing sealing and MITM CA keys from keyDir
// (enforcing 0700 directory and 0600 private key permissions) or generates and
// persists them atomically on first startup.
func LoadOrCreateKeyMaterial(keyDir string, leafCap int, leafTTL time.Duration) (*KeyMaterial, error) {
	panic("unimplemented")
}

// CAPEM returns the public PEM-encoded MITM Root CA certificate exposed via
// EgressPingResponse.CAPEM for guest trust injection.
func (c *CA) CAPEM() string {
	panic("unimplemented")
}

// CertForHost returns a cached or freshly signed short-lived TLS leaf
// certificate scoped exclusively to exactHost.
func (c *CA) CertForHost(exactHost string) (*tls.Certificate, error) {
	panic("unimplemented")
}

// ZeroBytes overwrites plaintext secret bytes in place before release.
func ZeroBytes(b []byte) {
	panic("unimplemented")
}
