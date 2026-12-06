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
	"github.com/woxQAQ/silo/internal/fsutil"
	"github.com/woxQAQ/silo/internal/store"
)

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
		return fmt.Errorf("%w: egress-root-ca, egress-intermediate-cert, and egress-intermediate-key must be set together", errs.ErrInvalid)
	}
	return nil
}

func ensureEgressAuthority(creds *store.CredentialStore, opts EgressPKIOptions, now time.Time) (*egress.SigningAuthority, error) {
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
		return nil, fmt.Errorf("%w: %v", errs.ErrIncompatible, err)
	}
	if authority.NeedsIntermediateRenewal(now, egress.DefaultIntermediateRenewWindow) {
		slog.Warn("egress intermediate CA is nearing expiration; provision a rotated intermediate certificate",
			"not_after", authority.IntermediateNotAfter().UTC().Format(time.RFC3339))
	}
	return authority, nil
}

func ensureManagedEgressAuthority(creds *store.CredentialStore, now time.Time) (*egress.SigningAuthority, error) {
	mat, err := creds.ReadPKI()
	if err != nil {
		return nil, err
	}
	hasRootCert := len(mat.RootCert) > 0
	hasRootKey := len(mat.RootKey) > 0
	hasInterCert := len(mat.IntermediateCert) > 0
	hasInterKey := len(mat.IntermediateKey) > 0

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
		if err := creds.WritePKI(store.PKIMaterial{
			RootCert:         rootCert,
			RootKey:          rootKey,
			IntermediateCert: interCert,
			IntermediateKey:  interKey,
		}); err != nil {
			return nil, err
		}
		return egress.ParseSigningAuthority(rootCert, interCert, interKey, now)
	}

	if !hasRootCert {
		return nil, fmt.Errorf("%w: egress PKI missing root.crt", store.ErrRecovery)
	}

	if hasInterCert && hasInterKey {
		authority, parseErr := egress.ParseSigningAuthority(mat.RootCert, mat.IntermediateCert, mat.IntermediateKey, now)
		if parseErr == nil && !authority.NeedsIntermediateRenewal(now, egress.DefaultIntermediateRenewWindow) {
			return authority, nil
		}
		if !hasRootKey {
			if parseErr != nil {
				return nil, fmt.Errorf("%w: offline-root egress intermediate CA invalid or expired: %v", store.ErrRecovery, parseErr)
			}
			slog.Warn("egress intermediate CA is nearing expiration with offline root CA; provision a rotated intermediate certificate",
				"not_after", authority.IntermediateNotAfter().UTC().Format(time.RFC3339))
			return authority, nil
		}
		// Local Root CA key is present: automatically rotate expired or expiring Intermediate CA.
		return issueAndPersistIntermediate(creds, mat.RootCert, mat.RootKey, now)
	}

	// On-demand intermediate rotation: root.crt + root.key exist, intermediate files absent.
	if hasRootKey && !hasInterCert && !hasInterKey {
		return issueAndPersistIntermediate(creds, mat.RootCert, mat.RootKey, now)
	}

	return nil, fmt.Errorf("%w: incomplete egress PKI in credentials/pki", store.ErrRecovery)
}

func issueAndPersistIntermediate(creds *store.CredentialStore, rootCert, rootKey []byte, now time.Time) (*egress.SigningAuthority, error) {
	interCert, interKey, err := egress.IssueIntermediateCA(rootCert, rootKey, now)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", store.ErrRecovery, err)
	}
	if err := creds.WritePKI(store.PKIMaterial{
		IntermediateCert: interCert,
		IntermediateKey:  interKey,
	}); err != nil {
		return nil, err
	}
	return egress.ParseSigningAuthority(rootCert, interCert, interKey, now)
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
	state, err := OpenStore(stateDir, false)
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
	state, err := OpenStore(stateDir, false)
	if err != nil {
		return time.Time{}, err
	}
	now := time.Now()
	var notAfter time.Time
	mat, readErr := state.Credentials().ReadPKI()
	if readErr != nil {
		return time.Time{}, errors.Join(readErr, state.Close())
	}
	if len(mat.RootCert) == 0 || len(mat.RootKey) == 0 {
		return time.Time{}, errors.Join(fmt.Errorf("%w: local root CA keypair required to rotate intermediate CA", errs.ErrIncompatible), state.Close())
	}
	authority, err := issueAndPersistIntermediate(state.Credentials(), mat.RootCert, mat.RootKey, now)
	if err == nil {
		notAfter = authority.IntermediateNotAfter()
	}
	return notAfter, errors.Join(err, state.Close())
}

func readBoundedRegularFile(path string, requirePrivate bool) ([]byte, error) {
	if requirePrivate {
		if err := fsutil.VerifyPrivateRegularFile(path); err != nil {
			return nil, err
		}
	}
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
	body, err := io.ReadAll(io.LimitReader(file, 1<<20+1))
	if err != nil {
		return nil, err
	}
	if len(body) > 1<<20 {
		return nil, fmt.Errorf("file %s exceeds bounded size", path)
	}
	return body, nil
}
