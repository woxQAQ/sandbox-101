package egress

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/woxQAQ/silo/types"
)

func requirePKI(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentIdentityBootstrapAndRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private", "keys")
	var startup [12]*KeyMaterial
	var wg sync.WaitGroup
	for i := range startup {
		wg.Go(func() {
			keys, err := LoadOrCreateKeyMaterial(dir, 2, time.Hour)
			if err != nil {
				t.Error(err)
				return
			}
			startup[i] = keys
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	entries, err := os.ReadDir(dir)
	requirePKI(t, err)
	if len(entries) != 1 {
		t.Fatal("boot left extra key material on disk")
	}
	for path, mode := range map[string]os.FileMode{
		dir:                                   0o700,
		filepath.Join(dir, entries[0].Name()): 0o600,
	} {
		info, err := os.Lstat(path)
		requirePKI(t, err)
		if info.Mode().Perm() != mode {
			t.Fatalf("unexpected identity permissions %v", info.Mode())
		}
	}
	bundle := types.SecretBundle{
		Rules: []types.SecretRule{
			{
				Host:   "api.example",
				Kind:   types.SecretInjectionHeader,
				Header: "Authorization",
				Value:  "token",
			},
		},
	}
	aad := []byte("tenant")
	blob, err := types.SealSecretBundle(startup[0].SealPublic, bundle, aad)
	requirePKI(t, err)
	restarted, err := LoadOrCreateKeyMaterial(dir, 2, time.Hour)
	requirePKI(t, err)
	for _, keys := range append(startup[:], restarted) {
		opened, err := types.OpenSecretBundle(keys.SealPrivate, blob, aad)
		requirePKI(t, err)
		if opened.Rules[0] != bundle.Rules[0] || keys.CA.CAPEM() != startup[0].CA.CAPEM() {
			t.Fatal("startup lost the sealing identity or guest trust anchor")
		}
	}
	verifyGuestTrust(t, startup[0].CA.CAPEM(), restarted.CA)
}

func verifyGuestTrust(t *testing.T, anchor string, ca *CA) {
	t.Helper()
	block, rest := pem.Decode([]byte(anchor))
	if block == nil || block.Type != "CERTIFICATE" || len(rest) != 0 {
		t.Fatal("guest received more than a public certificate")
	}
	root, err := x509.ParseCertificate(block.Bytes)
	requirePKI(t, err)
	pub, ok := root.PublicKey.(*ecdsa.PublicKey)
	if !ok || pub.Curve != elliptic.P256() || !root.IsCA {
		t.Fatal("invalid root signing authority")
	}
	requirePKI(t, root.CheckSignatureFrom(root))
	roots := x509.NewCertPool()
	roots.AddCert(root)
	cert, err := ca.CertForHost("api.example")
	requirePKI(t, err)
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	requirePKI(t, err)
	opts := x509.VerifyOptions{
		Roots:   roots,
		DNSName: "api.example",
	}
	_, err = leaf.Verify(opts)
	requirePKI(t, err)
	if leaf.IsCA || len(leaf.DNSNames) != 1 || leaf.NotAfter.Sub(leaf.NotBefore) > time.Hour {
		t.Fatal("overbroad leaf authority or validity")
	}
	if leaf.VerifyHostname("other.example") == nil || leaf.VerifyHostname("sub.api.example") == nil {
		t.Fatal("certificate authorizes another host")
	}
	opts.KeyUsages = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	if _, err := leaf.Verify(opts); err == nil {
		t.Fatal("server certificate accepted as a client identity")
	}
	key := cert.PrivateKey.(*ecdsa.PrivateKey)
	if !key.PublicKey.Equal(leaf.PublicKey) || key.PublicKey.Equal(pub) {
		t.Fatal("incorrect TLS private key")
	}
}

func TestInterruptedIdentityPublication(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "keys")
	requirePKI(t, os.Mkdir(dir, 0o700))
	stage := filepath.Join(dir, keyFile+".tmp")
	requirePKI(t, os.WriteFile(stage, []byte("partial"), 0o600))
	keys, err := LoadOrCreateKeyMaterial(dir, 1, time.Hour)
	requirePKI(t, err)
	if _, err := os.Lstat(stage); !os.IsNotExist(err) {
		t.Fatal("stale private staging file survived recovery")
	}
	restarted, err := LoadOrCreateKeyMaterial(dir, 1, time.Hour)
	requirePKI(t, err)
	if restarted.SealPublic.KeyID != keys.SealPublic.KeyID || restarted.CA.CAPEM() != keys.CA.CAPEM() {
		t.Fatal("recovery failed to publish a stable identity")
	}
}

func TestIdentityRejectsUnsafePaths(t *testing.T) {
	for _, scenario := range []string{
		"directory mode",
		"ancestor link",
		"directory link",
		"key mode",
		"key link",
		"hard link",
		"fifo",
		"corrupt",
		"truncated",
	} {
		t.Run(scenario, func(t *testing.T) {
			base := t.TempDir()
			dir := filepath.Join(base, "keys")
			_, err := LoadOrCreateKeyMaterial(dir, 1, time.Hour)
			requirePKI(t, err)
			file := filepath.Join(dir, keyFile)
			backup := filepath.Join(base, "original")
			switch scenario {
			case "directory mode":
				requirePKI(t, os.Chmod(dir, 0o750))
			case "ancestor link":
				requirePKI(t, os.Symlink(base, backup))
				dir = filepath.Join(backup, "keys")
			case "directory link":
				requirePKI(t, os.Symlink(dir, backup))
				dir = backup
			case "key mode":
				requirePKI(t, os.Chmod(file, 0o640))
			case "key link":
				requirePKI(t, os.Rename(file, backup))
				requirePKI(t, os.Symlink(backup, file))
			case "hard link":
				requirePKI(t, os.Link(file, backup))
			case "fifo":
				requirePKI(t, os.Remove(file))
				requirePKI(t, syscall.Mkfifo(file, 0o600))
			case "corrupt":
				data, err := os.ReadFile(file)
				requirePKI(t, err)
				data[0] ^= 1
				requirePKI(t, os.WriteFile(file, data, 0o600))
			case "truncated":
				requirePKI(t, os.Truncate(file, 0))
			}
			before, err := os.Lstat(file)
			requirePKI(t, err)
			if keys, err := LoadOrCreateKeyMaterial(dir, 1, time.Hour); err == nil || keys != nil {
				t.Fatal("accepted unsafe identity")
			}
			after, err := os.Lstat(file)
			requirePKI(t, err)
			if !os.SameFile(before, after) || before.Size() != after.Size() {
				t.Fatal("replaced an existing identity after failed validation")
			}
		})
	}
}

func TestLeafCacheIsolationAndRenewal(t *testing.T) {
	keys, err := LoadOrCreateKeyMaterial(filepath.Join(t.TempDir(), "keys"), 1, time.Hour)
	requirePKI(t, err)
	ca := keys.CA
	for _, host := range []string{
		"",
		"*.example",
		"127.0.0.1",
		"::1",
		"api.example:443",
		"api.example\x00.other",
	} {
		if cert, err := ca.CertForHost(host); err == nil || cert != nil {
			t.Fatalf("signed invalid name %q", host)
		}
	}
	var wg sync.WaitGroup
	var results [16]*tls.Certificate
	for i := range results {
		wg.Go(func() {
			cert, err := ca.CertForHost("api.example")
			if err != nil {
				t.Error(err)
				return
			}
			results[i] = cert
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	for _, cert := range results {
		if !bytes.Equal(cert.Certificate[0], results[0].Certificate[0]) {
			t.Fatal("concurrent requests minted duplicate leaves")
		}
	}
	other, err := ca.CertForHost("other.example")
	requirePKI(t, err)
	requirePKI(t, other.Leaf.VerifyHostname("other.example"))
	reissued, err := ca.CertForHost("api.example")
	requirePKI(t, err)
	if bytes.Equal(results[0].Certificate[0], reissued.Certificate[0]) {
		t.Fatal("cache retained both hosts beyond capacity")
	}
}

func TestLeafCacheHonorsSubsecondDeadline(t *testing.T) {
	keys, err := LoadOrCreateKeyMaterial(filepath.Join(t.TempDir(), "keys"), 1, time.Nanosecond)
	requirePKI(t, err)
	ca := keys.CA
	first, err := ca.CertForHost("short.example")
	requirePKI(t, err)
	time.Sleep(time.Millisecond)
	second, err := ca.CertForHost("short.example")
	requirePKI(t, err)
	if bytes.Equal(first.Certificate[0], second.Certificate[0]) {
		t.Fatal("cache reused a leaf beyond its deadline")
	}
}
