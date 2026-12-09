package application

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/credential"
)

const pkiCredentialNamespace = "pki"

type pkiMaterial struct {
	rootCert         []byte
	rootKey          []byte
	intermediateCert []byte
	intermediateKey  []byte
}

// EgressPKIOptions configures optional operator-supplied egress MITM PKI files
// (offline Root CA certificate + node Intermediate CA cert/key). When all fields
// are empty, Silo manages a persistent Root CA + node Intermediate CA under
// <StateDir>/credentials/pki/.
type EgressPKIOptions struct {
	RootCertPath         string
	IntermediateCertPath string
	IntermediateKeyPath  string
}

func (o EgressPKIOptions) configured() bool {
	return o.RootCertPath != "" || o.IntermediateCertPath != "" || o.IntermediateKeyPath != ""
}

func (o EgressPKIOptions) validate() error {
	if !o.configured() {
		return nil
	}
	if o.RootCertPath == "" || o.IntermediateCertPath == "" || o.IntermediateKeyPath == "" {
		return errs.Fail(ErrInvalid, "application.egress_pki.incomplete")
	}
	return nil
}

func ensureEgressAuthority(creds *credential.Store, opts EgressPKIOptions, now time.Time) (*egress.SigningAuthority, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	if opts.configured() {
		return loadExternalEgressAuthority(opts, now)
	}
	return ensureManagedEgressAuthority(creds, now)
}

func loadExternalEgressAuthority(opts EgressPKIOptions, now time.Time) (*egress.SigningAuthority, error) {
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
	authority, err := egress.ParseSigningAuthority(rootCert, interCert, interKey, now)
	if err != nil {
		return nil, errs.Mark(err, ErrIncompatible, "application.egress_pki.parse_external")
	}
	if authority.NeedsIntermediateRenewal(now, egress.DefaultIntermediateRenewWindow) {
		slog.Warn("egress intermediate CA is nearing expiration; provision a rotated intermediate certificate",
			"not_after", authority.IntermediateNotAfter().UTC().Format(time.RFC3339))
	}
	return authority, nil
}

func ensureManagedEgressAuthority(creds *credential.Store, now time.Time) (*egress.SigningAuthority, error) {
	var authority *egress.SigningAuthority
	err := creds.WithLock(func(tx *credential.LockedStore) error {
		var innerErr error
		authority, innerErr = ensureManagedEgressAuthorityLocked(tx, now)
		return innerErr
	})
	return authority, err
}

func ensureManagedEgressAuthorityLocked(tx *credential.LockedStore, now time.Time) (*egress.SigningAuthority, error) {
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
		rootCert, rootKey, err := egress.GenerateRootCA(now)
		if err != nil {
			return nil, err
		}
		interCert, interKey, err := egress.IssueIntermediateCA(rootCert, rootKey, now)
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
		return egress.ParseSigningAuthority(rootCert, interCert, interKey, now)
	}

	if !hasRootCert {
		return nil, fmt.Errorf("%w: egress PKI missing root.crt", credential.ErrRecovery)
	}

	if hasInterCert && hasInterKey {
		authority, parseErr := egress.ParseSigningAuthority(mat.rootCert, mat.intermediateCert, mat.intermediateKey, now)
		if parseErr == nil && !authority.NeedsIntermediateRenewal(now, egress.DefaultIntermediateRenewWindow) {
			return authority, nil
		}
		// Never silently overwrite corrupted, tampered, or mismatched PKI material.
		if parseErr != nil && !errors.Is(parseErr, egress.ErrIntermediateExpired) {
			return nil, fmt.Errorf("%w: managed egress PKI invalid: %v", credential.ErrRecovery, parseErr)
		}
		if !hasRootKey {
			if parseErr != nil {
				return nil, fmt.Errorf("%w: offline-root egress intermediate CA expired: %v", credential.ErrRecovery, parseErr)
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

	return nil, fmt.Errorf("%w: incomplete egress PKI in credentials/pki", credential.ErrRecovery)
}

func issueAndPersistIntermediateLocked(tx *credential.LockedStore, rootCert, rootKey []byte, now time.Time) (*egress.SigningAuthority, error) {
	interCert, interKey, err := egress.IssueIntermediateCA(rootCert, rootKey, now)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", credential.ErrRecovery, err)
	}
	if err := writeManagedPKILocked(tx, pkiMaterial{
		intermediateCert: interCert,
		intermediateKey:  interKey,
	}); err != nil {
		return nil, err
	}
	return egress.ParseSigningAuthority(rootCert, interCert, interKey, now)
}

func readManagedPKILocked(tx *credential.LockedStore) (pkiMaterial, error) {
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

func writeManagedPKILocked(tx *credential.LockedStore, mat pkiMaterial) error {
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

// ExportEgressRootCA returns ONLY the public Root CA certificate PEM for
// pre-baking into guest base images. When external PKI paths are not supplied,
// it opens the store under writer.lock and initializes credentials/pki/ if needed.
func ExportEgressRootCA(stateDir string, pkiOpts EgressPKIOptions) ([]byte, error) {
	if err := pkiOpts.validate(); err != nil {
		return nil, err
	}
	if pkiOpts.configured() {
		authority, err := loadExternalEgressAuthority(pkiOpts, time.Now())
		if err != nil {
			return nil, err
		}
		return authority.RootCertPEM(), nil
	}
	state, err := store.Open(stateDir, false)
	if err != nil {
		return nil, err
	}
	authority, err := ensureManagedEgressAuthority(state.Credentials(), time.Now())
	err = errors.Join(err, state.Close())
	if err != nil {
		return nil, err
	}
	return authority.RootCertPEM(), nil
}

// RotateEgressIntermediateCA issues a fresh node-level Intermediate CA under the
// existing persisted Root CA in <stateDir>/credentials/pki/ without altering Root CA.
// Existing snapshots and running VMs that trust Root CA continue validating MITM
// leaf certificates after daemon restart.
func RotateEgressIntermediateCA(stateDir string) (time.Time, error) {
	state, err := store.Open(stateDir, false)
	if err != nil {
		return time.Time{}, err
	}
	now := time.Now()
	var notAfter time.Time
	err = state.Credentials().WithLock(func(tx *credential.LockedStore) error {
		mat, readErr := readManagedPKILocked(tx)
		if readErr != nil {
			return readErr
		}
		if len(mat.rootCert) == 0 || len(mat.rootKey) == 0 {
			return errs.Fail(ErrIncompatible, "application.egress_pki.rotate_missing_root")
		}
		authority, issueErr := issueAndPersistIntermediateLocked(tx, mat.rootCert, mat.rootKey, now)
		if issueErr != nil {
			return issueErr
		}
		notAfter = authority.IntermediateNotAfter()
		return nil
	})
	return notAfter, errors.Join(err, state.Close())
}

func readBoundedRegularFile(path string, requirePrivate bool) ([]byte, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), path)
	defer func() {
		_ = file.Close()
	}()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, fmt.Errorf("regular file required: %s", path)
	}
	if requirePrivate && (st.Mode&0o7777 != 0o600 || st.Uid != uint32(os.Geteuid())) {
		return nil, fmt.Errorf("private mode-0600 file owned by current user required: %s", path)
	}
	body, err := io.ReadAll(io.LimitReader(file, 1<<20+1))
	if err != nil {
		return nil, err
	}
	if len(body) > 1<<20 {
		return nil, fmt.Errorf("file %s exceeds bounded size", path)
	}
	return body, nil
}
