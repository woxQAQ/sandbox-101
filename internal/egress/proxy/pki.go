package proxy

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsx"
	credstore "github.com/woxQAQ/silo/internal/store/credential"
)

const pkiCredentialNamespace = "pki"

// ErrInvalidPKI reports an incomplete or malformed egress PKI configuration.
var (
	ErrInvalidPKI      = errors.New("invalid egress PKI configuration")
	ErrIncompatiblePKI = errors.New("incompatible egress PKI material")
)

type pkiMaterial struct {
	rootCert         []byte
	rootKey          []byte
	intermediateCert []byte
	intermediateKey  []byte
}

// PKIOptions configures optional operator-supplied egress MITM PKI files
// (offline Root CA certificate + node Intermediate CA cert/key). When all fields
// are empty, Silo manages a persistent Root CA + node Intermediate CA under
// <StateDir>/credentials/pki/.
type PKIOptions struct {
	RootCertPath         string
	IntermediateCertPath string
	IntermediateKeyPath  string
}

// Configured reports whether external PKI file paths were supplied.
func (o PKIOptions) Configured() bool {
	return o.RootCertPath != "" || o.IntermediateCertPath != "" || o.IntermediateKeyPath != ""
}

// Validate checks that either all three external PKI paths or none are provided.
func (o PKIOptions) Validate() error {
	if !o.Configured() {
		return nil
	}
	if o.RootCertPath == "" || o.IntermediateCertPath == "" || o.IntermediateKeyPath == "" {
		return errs.Fail(ErrInvalidPKI, "egress.pki.incomplete")
	}
	return nil
}

// EnsureAuthority loads operator-supplied PKI files when configured, or
// initializes/loads/auto-rotates the managed Root + Intermediate CA in creds.
func EnsureAuthority(creds *credstore.Store, opts PKIOptions, now time.Time) (*SigningAuthority, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	if opts.Configured() {
		return LoadExternalAuthority(opts, now)
	}
	return EnsureManagedAuthority(creds, now)
}

// LoadExternalAuthority loads and validates operator-supplied Root CA and node
// Intermediate CA files without touching node credentials storage.
func LoadExternalAuthority(opts PKIOptions, now time.Time) (*SigningAuthority, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	rootCert, err := readBoundedRegularFile(opts.RootCertPath, false)
	if err != nil {
		return nil, fmt.Errorf("read egress root CA: %w", err)
	}
	interCert, err := readBoundedRegularFile(opts.IntermediateCertPath, false)
	if err != nil {
		return nil, fmt.Errorf("read egress intermediate CA cert: %w", err)
	}
	interKey, err := readBoundedRegularFile(opts.IntermediateKeyPath, true)
	if err != nil {
		return nil, fmt.Errorf("read egress intermediate CA key: %w", err)
	}
	authority, err := ParseSigningAuthority(rootCert, interCert, interKey, now)
	if err != nil {
		return nil, errs.Mark(err, ErrIncompatiblePKI, "egress.pki.parse_external")
	}
	if authority.NeedsIntermediateRenewal(now, DefaultIntermediateRenewWindow) {
		slog.Warn("egress intermediate CA is nearing expiration; provision a rotated intermediate certificate",
			"not_after", authority.IntermediateNotAfter().UTC().Format(time.RFC3339))
	}
	return authority, nil
}

// EnsureManagedAuthority initializes, loads, or rotates the node's managed
// Root + Intermediate CA stored under credentials/pki/.
func EnsureManagedAuthority(creds *credstore.Store, now time.Time) (*SigningAuthority, error) {
	if now.IsZero() {
		now = time.Now()
	}
	var authority *SigningAuthority
	err := creds.WithLock(func(tx *credstore.LockedStore) error {
		var innerErr error
		authority, innerErr = ensureManagedAuthorityLocked(tx, now)
		return innerErr
	})
	return authority, err
}

// RotateIntermediateCA issues a fresh node-level Intermediate CA under the
// existing persisted Root CA in creds without altering Root CA.
func RotateIntermediateCA(creds *credstore.Store, now time.Time) (time.Time, error) {
	if now.IsZero() {
		now = time.Now()
	}
	var notAfter time.Time
	err := creds.WithLock(func(tx *credstore.LockedStore) error {
		mat, readErr := readManagedPKILocked(tx)
		if readErr != nil {
			return readErr
		}
		if len(mat.rootCert) == 0 || len(mat.rootKey) == 0 {
			return errs.Fail(ErrIncompatiblePKI, "egress.pki.rotate_missing_root")
		}
		authority, issueErr := issueAndPersistIntermediateLocked(tx, mat.rootCert, mat.rootKey, now)
		if issueErr != nil {
			return issueErr
		}
		notAfter = authority.IntermediateNotAfter()
		return nil
	})
	return notAfter, err
}

func ensureManagedAuthorityLocked(tx *credstore.LockedStore, now time.Time) (*SigningAuthority, error) {
	mat, err := readManagedPKILocked(tx)
	if err != nil {
		return nil, err
	}
	hasRootCert := len(mat.rootCert) > 0
	hasRootKey := len(mat.rootKey) > 0
	hasInterCert := len(mat.intermediateCert) > 0
	hasInterKey := len(mat.intermediateKey) > 0

	// Fresh state directory: generate persistent Root CA + node Intermediate CA.
	if !hasRootCert && !hasRootKey && !hasInterCert && !hasInterKey {
		rootCert, rootKey, err := GenerateRootCA(now)
		if err != nil {
			return nil, err
		}
		interCert, interKey, err := IssueIntermediateCA(rootCert, rootKey, now)
		if err != nil {
			return nil, err
		}
		if err := writeManagedPKILocked(tx, pkiMaterial{
			rootCert:         rootCert,
			rootKey:          rootKey,
			intermediateCert: interCert,
			intermediateKey:  interKey,
		}); err != nil {
			return nil, err
		}
		return ParseSigningAuthority(rootCert, interCert, interKey, now)
	}

	if !hasRootCert {
		return nil, fmt.Errorf("%w: egress PKI missing root.crt", credstore.ErrRecovery)
	}

	if hasInterCert && hasInterKey {
		authority, parseErr := ParseSigningAuthority(mat.rootCert, mat.intermediateCert, mat.intermediateKey, now)
		if parseErr == nil && !authority.NeedsIntermediateRenewal(now, DefaultIntermediateRenewWindow) {
			return authority, nil
		}
		// Never silently overwrite corrupted, tampered, or mismatched PKI material.
		if parseErr != nil && !errors.Is(parseErr, ErrIntermediateExpired) {
			return nil, fmt.Errorf("%w: managed egress PKI invalid: %v", credstore.ErrRecovery, parseErr)
		}
		if !hasRootKey {
			if parseErr != nil {
				return nil, fmt.Errorf("%w: offline-root egress intermediate CA expired: %v", credstore.ErrRecovery, parseErr)
			}
			slog.Warn("egress intermediate CA is nearing expiration with offline root CA; provision a rotated intermediate certificate",
				"not_after", authority.IntermediateNotAfter().UTC().Format(time.RFC3339))
			return authority, nil
		}
		// Local Root CA key is present and intermediate CA is valid-but-expired or
		// nearing expiration: automatically rotate the node Intermediate CA.
		return issueAndPersistIntermediateLocked(tx, mat.rootCert, mat.rootKey, now)
	}

	// On-demand intermediate rotation: root.crt + root.key exist, intermediate files absent.
	if hasRootKey && !hasInterCert && !hasInterKey {
		return issueAndPersistIntermediateLocked(tx, mat.rootCert, mat.rootKey, now)
	}

	return nil, fmt.Errorf("%w: incomplete egress PKI in credentials/pki", credstore.ErrRecovery)
}

func issueAndPersistIntermediateLocked(tx *credstore.LockedStore, rootCert, rootKey []byte, now time.Time) (*SigningAuthority, error) {
	interCert, interKey, err := IssueIntermediateCA(rootCert, rootKey, now)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", credstore.ErrRecovery, err)
	}
	if err := writeManagedPKILocked(tx, pkiMaterial{
		intermediateCert: interCert,
		intermediateKey:  interKey,
	}); err != nil {
		return nil, err
	}
	return ParseSigningAuthority(rootCert, interCert, interKey, now)
}

func readManagedPKILocked(tx *credstore.LockedStore) (pkiMaterial, error) {
	readOptional := func(name string) ([]byte, error) {
		body, err := tx.ReadFile(pkiCredentialNamespace, name)
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return body, err
	}
	var out pkiMaterial
	var err error
	if out.rootCert, err = readOptional("root.crt"); err != nil {
		return pkiMaterial{}, err
	}
	if out.rootKey, err = readOptional("root.key"); err != nil {
		return pkiMaterial{}, err
	}
	if out.intermediateCert, err = readOptional("intermediate.crt"); err != nil {
		return pkiMaterial{}, err
	}
	if out.intermediateKey, err = readOptional("intermediate.key"); err != nil {
		return pkiMaterial{}, err
	}
	return out, nil
}

func writeManagedPKILocked(tx *credstore.LockedStore, mat pkiMaterial) error {
	files := []struct {
		name string
		data []byte
	}{
		{"root.crt", mat.rootCert},
		{"root.key", mat.rootKey},
		{"intermediate.crt", mat.intermediateCert},
		{"intermediate.key", mat.intermediateKey},
	}
	for _, f := range files {
		if len(f.data) == 0 {
			continue
		}
		if err := tx.WriteFile(pkiCredentialNamespace, f.name, f.data); err != nil {
			return err
		}
	}
	return nil
}

func readBoundedRegularFile(path string, requirePrivate bool) ([]byte, error) {
	return fsx.ReadBoundedRegularFile(path, 1<<20, requirePrivate)
}
