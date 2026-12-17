package egress

import (
	"bytes"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/woxQAQ/silo/types"
)

// KeyMaterial holds the sealing and signing identities needed for hot adoption.
type KeyMaterial struct {
	SealPublic  types.EgressPublicKey
	SealPrivate types.EgressPrivateKey
	CA          *CA
}

// CA signs exact-host certificates. Published leaves are immutable.
type CA struct {
	root     *x509.Certificate
	key      *ecdsa.PrivateKey
	mu       sync.Mutex
	leaves   map[string]cachedLeaf
	capacity int
	ttl      time.Duration
}

type cachedLeaf struct {
	cert    *tls.Certificate
	expires time.Time
}

const (
	keyFile     = "identity"
	keySize     = 32 // Both X25519 and P-256 use 32-byte private scalars.
	openPrivate = syscall.O_NOFOLLOW | syscall.O_CLOEXEC
)

var errIdentity = errors.New("unsafe or invalid egress identity")

// LoadOrCreateKeyMaterial serializes first boot across processes on the pinned
// directory. Only a missing identity permits generation.
func LoadOrCreateKeyMaterial(keyDir string, leafCap int, leafTTL time.Duration) (*KeyMaterial, error) {
	if !filepath.IsAbs(keyDir) || filepath.Clean(keyDir) != keyDir || leafCap <= 0 || leafTTL <= 0 {
		return nil, errors.New("invalid egress key directory or certificate limits")
	}
	dir, err := openKeyDir(keyDir)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = syscall.Close(dir)
	}()
	if err := syscall.Flock(dir, syscall.LOCK_EX); err != nil {
		return nil, err
	}
	data, err := readIdentity(dir)
	if errors.Is(err, syscall.ENOENT) {
		data, err = generateIdentity()
		if err == nil {
			err = publishIdentity(dir, data)
		}
	}
	defer ZeroBytes(data)
	if err != nil {
		return nil, err
	}
	// A previous writer may have exited between rename and directory sync.
	if err := syscall.Fsync(dir); err != nil {
		return nil, err
	}
	ca := &CA{
		capacity: leafCap,
		ttl:      leafTTL,
		leaves:   make(map[string]cachedLeaf),
	}
	return ca.decodeIdentity(data)
}

// Resolve each component relative to its open parent so ancestor symlinks and
// concurrent path replacements cannot redirect subsequent key operations.
func openKeyDir(path string) (int, error) {
	if path == "/" {
		return -1, errIdentity
	}
	flags := openPrivate | syscall.O_DIRECTORY
	dir, err := syscall.Open("/", flags, 0)
	if err != nil {
		return -1, err
	}
	for part := range strings.SplitSeq(path[1:], "/") {
		next, err := syscall.Openat(dir, part, flags, 0)
		if err == syscall.ENOENT {
			err = syscall.Mkdirat(dir, part, uint32(DefaultKeyDirMode))
			if err == nil || err == syscall.EEXIST {
				next, err = syscall.Openat(dir, part, flags, 0)
			}
		}
		// Another starter may have created this component without syncing
		// its parent yet. Persist the path before publishing any identity.
		if err == nil {
			if err = syscall.Fsync(dir); err != nil {
				_ = syscall.Close(next)
			}
		}
		_ = syscall.Close(dir)
		if err != nil {
			return -1, err
		}
		dir = next
	}
	var stat syscall.Stat_t
	err = syscall.Fstat(dir, &stat)
	if err != nil || int(stat.Uid) != os.Geteuid() || stat.Mode != syscall.S_IFDIR|uint32(DefaultKeyDirMode) {
		_ = syscall.Close(dir)
		return -1, errIdentity
	}
	return dir, nil
}

func readIdentity(dir int) ([]byte, error) {
	fd, err := syscall.Openat(dir, keyFile, openPrivate|syscall.O_NONBLOCK|syscall.O_NOCTTY, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), keyFile)
	defer func() {
		_ = f.Close()
	}()
	var stat syscall.Stat_t
	if err := syscall.Fstat(fd, &stat); err != nil {
		return nil, err
	}
	if stat.Mode != syscall.S_IFREG|0o600 || int(stat.Uid) != os.Geteuid() || stat.Nlink != 1 || stat.Size > 16<<10 {
		return nil, errIdentity
	}
	data := make([]byte, stat.Size)
	_, err = io.ReadFull(f, data)
	return data, err
}

func publishIdentity(dir int, data []byte) error {
	// Under the directory lock a leftover staging file can only be stale.
	const stage = keyFile + ".tmp"
	if err := syscall.Unlinkat(dir, stage); err != nil && err != syscall.ENOENT {
		return err
	}
	fd, err := syscall.Openat(dir, stage, openPrivate|syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		_ = syscall.Unlinkat(dir, stage)
	}()
	f := os.NewFile(uintptr(fd), stage)
	if err = f.Chmod(0o600); err == nil {
		_, err = f.Write(data)
	}
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	return syscall.Renameat(dir, stage, dir, keyFile)
}

// One rename publishes both private scalars and the original self-signed DER.
// A checksum detects corruption even in the otherwise unconstrained X25519 bytes.
func generateIdentity() ([]byte, error) {
	seal, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	root := &x509.Certificate{
		Subject: pkix.Name{
			CommonName: "Silo Egress Root CA",
		},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.AddDate(10, 0, 0),
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, root, root, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	raw, err := key.Bytes()
	if err != nil {
		return nil, err
	}
	defer ZeroBytes(raw)
	secret := seal.Bytes()
	defer ZeroBytes(secret)
	data := make([]byte, 2*keySize+len(der)+sha256.Size)
	copy(data, secret)
	copy(data[keySize:], raw)
	copy(data[2*keySize:], der)
	end := len(data) - sha256.Size
	digest := sha256.Sum256(data[:end])
	copy(data[end:], digest[:])
	return data, nil
}

func (c *CA) decodeIdentity(data []byte) (*KeyMaterial, error) {
	end := len(data) - sha256.Size
	if end <= 2*keySize {
		return nil, errIdentity
	}
	digest := sha256.Sum256(data[:end])
	if !bytes.Equal(digest[:], data[end:]) {
		return nil, errIdentity
	}
	seal, err := ecdh.X25519().NewPrivateKey(data[:keySize])
	if err != nil {
		return nil, errIdentity
	}
	c.key, err = ecdsa.ParseRawPrivateKey(elliptic.P256(), data[keySize:2*keySize])
	if err != nil {
		return nil, errIdentity
	}
	c.root, err = x509.ParseCertificate(bytes.Clone(data[2*keySize : end]))
	if err != nil || !c.key.PublicKey.Equal(c.root.PublicKey) || c.root.CheckSignatureFrom(c.root) != nil {
		return nil, errIdentity
	}
	now := time.Now()
	if now.Before(c.root.NotBefore) || !now.Before(c.root.NotAfter) {
		return nil, errIdentity
	}
	public := seal.PublicKey().Bytes()
	id := sha256.Sum256(public)
	keyID := hex.EncodeToString(id[:])
	return &KeyMaterial{
		SealPublic: types.EgressPublicKey{
			KeyID: keyID,
			Key:   public,
		},
		SealPrivate: types.EgressPrivateKey{
			KeyID: keyID,
			Key:   seal,
		},
		CA: c,
	}, nil
}

// CAPEM exposes only the public trust anchor for guest injection.
func (c *CA) CAPEM() string {
	return string(pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: c.root.Raw,
	}))
}

// CertForHost returns an immutable server certificate for one canonical DNS name.
func (c *CA) CertForHost(exactHost string) (*tls.Certificate, error) {
	if err := types.ValidateExactHost(exactHost); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	entry, ok := c.leaves[exactHost]
	if ok && now.Before(entry.expires) && !now.Before(entry.cert.Leaf.NotBefore) && now.Before(entry.cert.Leaf.NotAfter) {
		return entry.cert, nil
	}
	expires := now.Add(c.ttl)
	cert, err := c.issue(exactHost, now, expires)
	if err != nil {
		return nil, err
	}
	delete(c.leaves, exactHost)
	if len(c.leaves) >= c.capacity {
		var oldest string
		for host, leaf := range c.leaves {
			if oldest == "" || leaf.expires.Before(c.leaves[oldest].expires) {
				oldest = host
			}
		}
		delete(c.leaves, oldest)
	}
	c.leaves[exactHost] = cachedLeaf{
		cert:    cert,
		expires: expires,
	}
	return cert, nil
}

func (c *CA) issue(host string, now, expires time.Time) (*tls.Certificate, error) {
	if now.Before(c.root.NotBefore) || !now.Before(c.root.NotAfter) {
		return nil, errIdentity
	}
	// X.509 times have second precision. Keep sub-second cache deadlines
	// independent from the minimum representable certificate lifetime.
	if !expires.Truncate(time.Second).After(now) {
		expires = now.Add(time.Second)
	}
	if expires.After(c.root.NotAfter) {
		expires = c.root.NotAfter
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	leaf := &x509.Certificate{
		DNSNames:              []string{host},
		NotBefore:             now,
		NotAfter:              expires,
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, c.root, &key.PublicKey, c.key)
	if err != nil {
		return nil, err
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	return &tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
		Leaf:        parsed,
	}, nil
}

// ZeroBytes overwrites plaintext secret bytes in place before release.
func ZeroBytes(b []byte) {
	clear(b)
}
