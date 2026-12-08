package egress

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/netip"
	"sync"
	"time"
)

const (
	maxCachedLeafCerts = 256

	rootCAValidity         = 10 * 365 * 24 * time.Hour
	intermediateCAValidity = 365 * 24 * time.Hour
	leafCertValidity       = 24 * time.Hour
	leafCertRenewMargin    = time.Hour

	// DefaultIntermediateRenewWindow is the lead time before Intermediate CA
	// expiration during which startup reconciliation automatically rotates it.
	DefaultIntermediateRenewWindow = 30 * 24 * time.Hour
)

// ErrIntermediateExpired reports that an Intermediate CA certificate has valid
// structure and chains cryptographically to the Root CA, but is expired at the
// requested validation time.
var ErrIntermediateExpired = errors.New("egress: intermediate CA expired")

// SigningAuthority holds a validated public Root CA certificate and a node-level
// Intermediate CA keypair used to mint per-host MITM leaf certificates. Only the
// public Root CA certificate is distributed to guests.
type SigningAuthority struct {
	rootCertPEM  []byte
	rootCert     *x509.Certificate
	intermediate tls.Certificate
}

func (a *SigningAuthority) valid() bool {
	return a != nil && a.rootCert != nil && a.intermediate.Leaf != nil && a.intermediate.PrivateKey != nil
}

// RootCertPEM returns a copy of the public Root CA certificate PEM.
func (a *SigningAuthority) RootCertPEM() []byte {
	if a == nil {
		return nil
	}
	return append([]byte(nil), a.rootCertPEM...)
}

// SameRoot reports whether a and other share the exact same Root CA certificate.
func (a *SigningAuthority) SameRoot(other *SigningAuthority) bool {
	if a == nil || other == nil || a.rootCert == nil || other.rootCert == nil {
		return false
	}
	return bytes.Equal(a.rootCert.Raw, other.rootCert.Raw)
}

// IntermediateNotAfter returns the node Intermediate CA expiration timestamp.
func (a *SigningAuthority) IntermediateNotAfter() time.Time {
	if a == nil || a.intermediate.Leaf == nil {
		return time.Time{}
	}
	return a.intermediate.Leaf.NotAfter
}

// NeedsIntermediateRenewal reports whether the node Intermediate CA is expired
// or within window of expiration at now.
func (a *SigningAuthority) NeedsIntermediateRenewal(now time.Time, window time.Duration) bool {
	if a == nil || a.intermediate.Leaf == nil {
		return true
	}
	if now.IsZero() {
		now = time.Now()
	}
	return !now.Add(window).Before(a.intermediate.Leaf.NotAfter)
}

// GenerateRootCA creates a new ECDSA P-256 Root CA certificate and private key
// capable of signing node-level Intermediate CAs (MaxPathLen=1).
func GenerateRootCA(now time.Time) (certPEM, keyPEM []byte, err error) {
	if now.IsZero() {
		now = time.Now()
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, errors.New("egress: root CA key generation failed")
	}
	serial, err := randSerial()
	if err != nil {
		return nil, nil, errors.New("egress: root CA serial generation failed")
	}
	ski, err := subjectKeyID(&key.PublicKey)
	if err != nil {
		return nil, nil, errors.New("egress: root CA subject key id failed")
	}
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   "silo egress root CA",
			Organization: []string{"silo"},
		},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(rootCAValidity),
		IsCA:                  true,
		BasicConstraintsValid: true,
		MaxPathLen:            1,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		SubjectKeyId:          ski,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return nil, nil, errors.New("egress: root CA certificate creation failed")
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, errors.New("egress: root CA key encoding failed")
	}
	certPEM = pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: der,
	})
	keyPEM = pem.EncodeToMemory(&pem.Block{
		Type:  "EC PRIVATE KEY",
		Bytes: keyDER,
	})
	return certPEM, keyPEM, nil
}

// IssueIntermediateCA signs a fresh node-level Intermediate CA (MaxPathLen=0)
// using the supplied Root CA certificate and private key PEMs.
func IssueIntermediateCA(rootCertPEM, rootKeyPEM []byte, now time.Time) (certPEM, keyPEM []byte, err error) {
	if now.IsZero() {
		now = time.Now()
	}
	rootPair, err := tls.X509KeyPair(rootCertPEM, rootKeyPEM)
	if err != nil || len(rootPair.Certificate) != 1 {
		return nil, nil, errors.New("egress: invalid root CA keypair")
	}
	rootCert, err := x509.ParseCertificate(rootPair.Certificate[0])
	if err != nil {
		return nil, nil, errors.New("egress: invalid root CA certificate")
	}
	if err := validateRootCA(rootCert, now); err != nil {
		return nil, nil, err
	}
	if rootCert.MaxPathLenZero && rootCert.MaxPathLen == 0 {
		return nil, nil, errors.New("egress: root CA path length forbids intermediate CA")
	}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, errors.New("egress: intermediate CA key generation failed")
	}
	serial, err := randSerial()
	if err != nil {
		return nil, nil, errors.New("egress: intermediate CA serial generation failed")
	}
	ski, err := subjectKeyID(&key.PublicKey)
	if err != nil {
		return nil, nil, errors.New("egress: intermediate CA subject key id failed")
	}
	notAfter := now.Add(intermediateCAValidity)
	if rootCert.NotAfter.Before(notAfter) {
		notAfter = rootCert.NotAfter
	}
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   "silo egress intermediate CA",
			Organization: []string{"silo"},
		},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              notAfter,
		IsCA:                  true,
		BasicConstraintsValid: true,
		MaxPathLen:            0,
		MaxPathLenZero:        true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		SubjectKeyId:          ski,
		AuthorityKeyId:        rootCert.SubjectKeyId,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, rootCert, &key.PublicKey, rootPair.PrivateKey)
	if err != nil {
		return nil, nil, errors.New("egress: intermediate CA signing failed")
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, errors.New("egress: intermediate CA key encoding failed")
	}
	certPEM = pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: der,
	})
	keyPEM = pem.EncodeToMemory(&pem.Block{
		Type:  "EC PRIVATE KEY",
		Bytes: keyDER,
	})
	return certPEM, keyPEM, nil
}

// ParseSigningAuthority validates a Root CA certificate and an Intermediate CA
// certificate/key pair at now, ensuring the Intermediate CA chains cryptographically
// to the Root CA and is restricted to signing leaf certificates (MaxPathLen=0).
func ParseSigningAuthority(rootCertPEM, intermediateCertPEM, intermediateKeyPEM []byte, now time.Time) (*SigningAuthority, error) {
	if now.IsZero() {
		now = time.Now()
	}
	rootCert, err := parseSingleCertificatePEM(rootCertPEM)
	if err != nil {
		return nil, errors.New("egress: invalid root CA certificate PEM")
	}
	if err := validateRootCA(rootCert, now); err != nil {
		return nil, err
	}
	pair, err := tls.X509KeyPair(intermediateCertPEM, intermediateKeyPEM)
	if err != nil || len(pair.Certificate) != 1 {
		return nil, errors.New("egress: invalid intermediate CA keypair")
	}
	intermediateLeaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return nil, errors.New("egress: invalid intermediate CA certificate")
	}
	if !intermediateLeaf.BasicConstraintsValid || !intermediateLeaf.IsCA || intermediateLeaf.KeyUsage&x509.KeyUsageCertSign == 0 {
		return nil, errors.New("egress: intermediate certificate is not a signing CA")
	}
	if !intermediateLeaf.MaxPathLenZero || intermediateLeaf.MaxPathLen != 0 {
		return nil, errors.New("egress: intermediate CA must enforce max path length 0")
	}
	if bytes.Equal(intermediateLeaf.Raw, rootCert.Raw) {
		return nil, errors.New("egress: intermediate CA must be distinct from root CA")
	}
	roots := x509.NewCertPool()
	roots.AddCert(rootCert)
	if _, err := intermediateLeaf.Verify(x509.VerifyOptions{
		Roots:       roots,
		CurrentTime: now,
		KeyUsages:   []x509.ExtKeyUsage{x509.ExtKeyUsageAny},
	}); err != nil {
		var certErr x509.CertificateInvalidError
		if errors.As(err, &certErr) && certErr.Reason == x509.Expired && now.After(intermediateLeaf.NotAfter) && intermediateLeaf.CheckSignatureFrom(rootCert) == nil {
			return nil, ErrIntermediateExpired
		}
		return nil, errors.New("egress: intermediate CA does not verify against root CA")
	}
	pair.Leaf = intermediateLeaf
	canonicalRoot := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: rootCert.Raw,
	})
	return &SigningAuthority{
		rootCertPEM:  canonicalRoot,
		rootCert:     rootCert,
		intermediate: pair,
	}, nil
}

func newEphemeralAuthority() (*SigningAuthority, error) {
	now := time.Now()
	rootCert, rootKey, err := GenerateRootCA(now)
	if err != nil {
		return nil, err
	}
	interCert, interKey, err := IssueIntermediateCA(rootCert, rootKey, now)
	if err != nil {
		return nil, err
	}
	return ParseSigningAuthority(rootCert, interCert, interKey, now)
}

func parseSingleCertificatePEM(data []byte) (*x509.Certificate, error) {
	block, rest := pem.Decode(data)
	if block == nil || block.Type != "CERTIFICATE" {
		return nil, errors.New("missing certificate PEM block")
	}
	if len(bytes.TrimSpace(rest)) != 0 {
		return nil, errors.New("unexpected trailing PEM data")
	}
	return x509.ParseCertificate(block.Bytes)
}

func validateRootCA(cert *x509.Certificate, now time.Time) error {
	if !cert.BasicConstraintsValid || !cert.IsCA || cert.KeyUsage&x509.KeyUsageCertSign == 0 {
		return errors.New("egress: root certificate is not a signing CA")
	}
	if now.Before(cert.NotBefore) || now.After(cert.NotAfter) {
		return errors.New("egress: root CA certificate is outside validity window")
	}
	return nil
}

func randSerial() (*big.Int, error) {
	return rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
}

func subjectKeyID(pub any) ([]byte, error) {
	spki, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(spki)
	return sum[:20], nil
}

type leafCertCache struct {
	mu    sync.Mutex
	ca    tls.Certificate
	certs map[string]*tls.Certificate
	order []string
}

func newLeafCertCache(ca tls.Certificate) *leafCertCache {
	return &leafCertCache{
		ca:    ca,
		certs: make(map[string]*tls.Certificate),
	}
}

func (c *leafCertCache) setCA(ca tls.Certificate) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ca = ca
	c.certs = make(map[string]*tls.Certificate)
	c.order = nil
}

func (c *leafCertCache) get(host string) (*tls.Certificate, error) {
	now := time.Now()
	c.mu.Lock()
	ca := c.ca
	if cert, ok := c.certs[host]; ok && cert.Leaf != nil && now.Add(leafCertRenewMargin).Before(cert.Leaf.NotAfter) {
		c.mu.Unlock()
		return cert, nil
	}
	c.mu.Unlock()

	cert, err := signLeafCert(ca, host)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	// Discard stale signature if the signing intermediate CA rotated concurrently.
	if c.ca.Leaf != ca.Leaf {
		return cert, nil
	}
	if existing, ok := c.certs[host]; ok && existing.Leaf != nil && now.Add(leafCertRenewMargin).Before(existing.Leaf.NotAfter) {
		return existing, nil
	}
	if _, replaced := c.certs[host]; !replaced {
		if len(c.order) >= maxCachedLeafCerts {
			oldest := c.order[0]
			c.order = c.order[1:]
			delete(c.certs, oldest)
		}
		c.order = append(c.order, host)
	}
	c.certs[host] = cert
	return cert, nil
}

func signLeafCert(ca tls.Certificate, host string) (*tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, errors.New("egress: leaf key generation failed")
	}
	serial, err := randSerial()
	if err != nil {
		return nil, errors.New("egress: leaf serial generation failed")
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName: host,
		},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(leafCertValidity),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		AuthorityKeyId:        ca.Leaf.SubjectKeyId,
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		template.IPAddresses = []net.IP{ip.Unmap().AsSlice()}
	} else {
		template.DNSNames = []string{host}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.Leaf, &key.PublicKey, ca.PrivateKey)
	if err != nil {
		return nil, errors.New("egress: leaf certificate signing failed")
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, errors.New("egress: leaf certificate parse failed")
	}
	chain := make([][]byte, 0, 1+len(ca.Certificate))
	chain = append(chain, der)
	chain = append(chain, ca.Certificate...)
	return &tls.Certificate{
		Certificate: chain,
		PrivateKey:  key,
		Leaf:        leaf,
	}, nil
}
