package egress

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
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

const maxCachedLeafCerts = 256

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

func (c *leafCertCache) get(host string) (*tls.Certificate, error) {
	c.mu.Lock()
	if cert, ok := c.certs[host]; ok {
		c.mu.Unlock()
		return cert, nil
	}
	c.mu.Unlock()

	cert, err := signLeafCert(c.ca, host)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.certs[host]; ok {
		return existing, nil
	}
	if len(c.order) >= maxCachedLeafCerts {
		oldest := c.order[0]
		c.order = c.order[1:]
		delete(c.certs, oldest)
	}
	c.certs[host] = cert
	c.order = append(c.order, host)
	return cert, nil
}

func signLeafCert(ca tls.Certificate, host string) (*tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, errors.New("egress: leaf key generation failed")
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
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
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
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
	return &tls.Certificate{
		Certificate: [][]byte{der, ca.Certificate[0]},
		PrivateKey:  key,
		Leaf:        leaf,
	}, nil
}

func newCA() (tls.Certificate, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, nil, errors.New("egress: CA generation failed")
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return tls.Certificate{}, nil, errors.New("egress: CA generation failed")
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName: "haven egress ephemeral CA",
		},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.AddDate(1, 0, 0),
		IsCA:                  true,
		BasicConstraintsValid: true,
		MaxPathLen:            0,
		MaxPathLenZero:        true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, nil, errors.New("egress: CA generation failed")
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return tls.Certificate{}, nil, errors.New("egress: CA generation failed")
	}
	return tls.Certificate{
		Certificate: [][]byte{
			der,
		},
		PrivateKey: key,
		Leaf:       leaf,
	}, pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: der,
	}), nil
}
