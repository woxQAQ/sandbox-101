package egress

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/types"
)

func TestSigningAuthorityChainAndIntermediateRotation(t *testing.T) {
	t.Parallel()
	now := time.Now()
	rootCert, rootKey, err := GenerateRootCA(now)
	if err != nil {
		t.Fatal(err)
	}
	inter1Cert, inter1Key, err := IssueIntermediateCA(rootCert, rootKey, now)
	if err != nil {
		t.Fatal(err)
	}
	auth1, err := ParseSigningAuthority(rootCert, inter1Cert, inter1Key, now)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(auth1.RootCertPEM(), rootCert) {
		t.Fatal("SigningAuthority.RootCertPEM did not return the exact root certificate")
	}

	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "mitm-ok")
	}))
	defer upstream.Close()
	upPool := x509.NewCertPool()
	upPool.AddCert(upstream.Certificate())

	vsock := filepath.Join(t.TempDir(), "vsock")
	m1, err := New(Options{
		Authority:   auth1,
		Resolver:    publicResolver(),
		DialContext: targetDialer(upstream.Listener.Addr().String(), nil),
		RootCAs:     upPool,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m1.Close()
	if !bytes.Equal(m1.CACertPEM(), rootCert) {
		t.Fatal("Manager.CACertPEM did not return the Root CA PEM")
	}
	if err := m1.Bind(context.Background(), BindingTarget{
		SandboxID: "sb-1",
		TenantID:  "tenant-1",
		VSockPath: vsock,
	}, types.Policy{
		Mode:         "proxy",
		AllowedHosts: []string{"example.com"},
	}, nil); err != nil {
		t.Fatal(err)
	}
	b1, _ := m1.Binding("sb-1")

	// Guest trusts ONLY the persistent Root CA certificate.
	guestPool := x509.NewCertPool()
	if !guestPool.AppendCertsFromPEM(rootCert) {
		t.Fatal("failed to parse root CA PEM")
	}
	verifyHandshake := func(httpSocket string) *x509.Certificate {
		t.Helper()
		tlsConn := tls.Client(
			connectTunnel(t, httpSocket, "example.com:443"),
			&tls.Config{
				ServerName: "example.com",
				RootCAs:    guestPool,
				MinVersion: tls.VersionTLS12,
			},
		)
		defer tlsConn.Close()
		if err := tlsConn.Handshake(); err != nil {
			t.Fatalf("TLS handshake with Root CA pool failed: %v", err)
		}
		state := tlsConn.ConnectionState()
		if len(state.PeerCertificates) != 2 {
			t.Fatalf("presented chain length = %d, want 2 [leaf, intermediate]", len(state.PeerCertificates))
		}
		if !state.PeerCertificates[1].IsCA || !state.PeerCertificates[1].MaxPathLenZero {
			t.Fatalf("second cert in chain is not a pathlen=0 intermediate CA: %+v", state.PeerCertificates[1].Subject)
		}
		return state.PeerCertificates[1]
	}

	seenInter1 := verifyHandshake(b1.HTTPPath)
	if !bytes.Equal(seenInter1.Raw, auth1.intermediate.Leaf.Raw) {
		t.Fatal("first handshake did not present intermediate CA #1")
	}

	// Issue Intermediate CA #2 under the SAME Root CA and rotate in-place.
	inter2Cert, inter2Key, err := IssueIntermediateCA(rootCert, rootKey, now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	auth2, err := ParseSigningAuthority(rootCert, inter2Cert, inter2Key, now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if !auth1.SameRoot(auth2) {
		t.Fatal("rotated intermediate authority reported mismatched root")
	}
	if err := m1.RotateAuthority(auth2); err != nil {
		t.Fatalf("RotateAuthority failed: %v", err)
	}
	seenInter2 := verifyHandshake(b1.HTTPPath)
	if !bytes.Equal(seenInter2.Raw, auth2.intermediate.Leaf.Raw) {
		t.Fatal("post-rotation handshake did not present intermediate CA #2")
	}

	// Rotating to an authority from a different Root CA must fail closed.
	otherRoot, otherRootKey, err := GenerateRootCA(now)
	if err != nil {
		t.Fatal(err)
	}
	otherInter, otherInterKey, err := IssueIntermediateCA(otherRoot, otherRootKey, now)
	if err != nil {
		t.Fatal(err)
	}
	otherAuth, err := ParseSigningAuthority(otherRoot, otherInter, otherInterKey, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := m1.RotateAuthority(otherAuth); err == nil {
		t.Fatal("RotateAuthority accepted an intermediate from a different root CA")
	}

	// Simulate daemon restart: close Manager #1, open Manager #2 with auth2, and
	// reuse the SAME guest client trusting ONLY the original Root CA.
	if err := m1.Close(); err != nil {
		t.Fatal(err)
	}
	m2, err := New(Options{
		Authority:   auth2,
		Resolver:    publicResolver(),
		DialContext: targetDialer(upstream.Listener.Addr().String(), nil),
		RootCAs:     upPool,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close()
	if err := m2.Bind(context.Background(), BindingTarget{
		SandboxID: "sb-1",
		TenantID:  "tenant-1",
		VSockPath: vsock,
	}, types.Policy{
		Mode:         "proxy",
		AllowedHosts: []string{"example.com"},
	}, nil); err != nil {
		t.Fatal(err)
	}
	b2, _ := m2.Binding("sb-1")

	proxyURL, _ := url.Parse("http://proxy.invalid")
	client := &http.Client{
		Transport: &http.Transport{
			Proxy: http.ProxyURL(proxyURL),
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", b2.HTTPPath)
			},
			TLSClientConfig: &tls.Config{
				RootCAs:    guestPool,
				MinVersion: tls.VersionTLS12,
			},
			DisableKeepAlives: true,
		},
		Timeout: 5 * time.Second,
	}
	resp, body := get(t, client, "https://example.com/after-restart")
	if resp.StatusCode != http.StatusOK || body != "mitm-ok" {
		t.Fatalf("after restart HTTPS MITM = (%d, %q), want (200, mitm-ok)", resp.StatusCode, body)
	}
}

func TestParseSigningAuthorityRejectsInvalidChains(t *testing.T) {
	t.Parallel()
	now := time.Now()
	rootCert, rootKey, err := GenerateRootCA(now)
	if err != nil {
		t.Fatal(err)
	}
	interCert, interKey, err := IssueIntermediateCA(rootCert, rootKey, now)
	if err != nil {
		t.Fatal(err)
	}
	otherRoot, _, err := GenerateRootCA(now)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := ParseSigningAuthority(otherRoot, interCert, interKey, now); err == nil {
		t.Fatal("accepted intermediate signed by a different root CA")
	}
	if _, err := ParseSigningAuthority(rootCert, rootCert, rootKey, now); err == nil {
		t.Fatal("accepted root CA reused directly as intermediate CA")
	}
	if _, err := ParseSigningAuthority(rootCert, interCert, interKey, now.Add(2*intermediateCAValidity)); err == nil {
		t.Fatal("accepted expired intermediate CA")
	}
	if _, err := ParseSigningAuthority(rootCert, interCert, rootKey, now.Add(2*rootCAValidity)); err == nil {
		t.Fatal("accepted expired root CA")
	}

	// An intermediate with MaxPathLen=1 (unrestricted sub-CA) must be rejected.
	badInterCert, badInterKey := signCustomCert(t, rootCert, rootKey, func(tmpl *x509.Certificate) {
		tmpl.IsCA = true
		tmpl.BasicConstraintsValid = true
		tmpl.MaxPathLen = 1
		tmpl.MaxPathLenZero = false
		tmpl.KeyUsage = x509.KeyUsageCertSign
	})
	if _, err := ParseSigningAuthority(rootCert, badInterCert, badInterKey, now); err == nil {
		t.Fatal("accepted intermediate CA with MaxPathLen > 0")
	}

	// A non-CA leaf cert supplied as intermediate must be rejected.
	leafCert, leafKey := signCustomCert(t, rootCert, rootKey, func(tmpl *x509.Certificate) {
		tmpl.IsCA = false
		tmpl.BasicConstraintsValid = true
		tmpl.KeyUsage = x509.KeyUsageDigitalSignature
	})
	if _, err := ParseSigningAuthority(rootCert, leafCert, leafKey, now); err == nil {
		t.Fatal("accepted non-CA certificate as intermediate CA")
	}
}

func signCustomCert(t *testing.T, rootCertPEM, rootKeyPEM []byte, mutate func(*x509.Certificate)) ([]byte, []byte) {
	t.Helper()
	rootPair, err := tls.X509KeyPair(rootCertPEM, rootKeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	rootCert, err := x509.ParseCertificate(rootPair.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(42),
		Subject: pkix.Name{
			CommonName: "custom",
		},
		NotBefore: now.Add(-time.Hour),
		NotAfter:  now.Add(24 * time.Hour),
	}
	mutate(tmpl)
	der, err := x509.CreateCertificate(rand.Reader, tmpl, rootCert, &key.PublicKey, rootPair.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{
			Type:  "CERTIFICATE",
			Bytes: der,
		}),
		pem.EncodeToMemory(&pem.Block{
			Type:  "EC PRIVATE KEY",
			Bytes: keyDER,
		})
}
