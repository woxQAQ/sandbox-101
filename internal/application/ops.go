package application

import (
	"context"
	"errors"
	"time"

	"github.com/woxQAQ/silo/internal/dataplane"
	"github.com/woxQAQ/silo/internal/egress/proxy"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store/backup"
	"github.com/woxQAQ/silo/internal/store/sqlite"
)

// ErrIncompatibleBackup reports a corrupted, foreign, or unsupported offline metadata backup.
var ErrIncompatibleBackup = backup.ErrIncompatible

// BackupPoint records one offline metadata backup and its file digests.
type BackupPoint = backup.Point

// EgressPKIOptions configures optional operator-supplied egress MITM PKI files
// (offline Root CA certificate + node Intermediate CA cert/key).
type EgressPKIOptions = proxy.PKIOptions

// PreviewKeyRotation reports the result of rotating the node's preview URL
// HMAC signing key in <stateDir>/credentials/preview/keys.json.
type PreviewKeyRotation struct {
	RotatedAt           time.Time `json:"rotated_at"`
	PreviousKeyRetained bool      `json:"previous_key_retained"`
}

// BackupState acquires the exclusive writer lock after daemon exit and exports
// a consistent SQLite snapshot plus re-deliverable sandbox token files.
func BackupState(ctx context.Context, directory, destination string) (BackupPoint, error) {
	return backup.Export(ctx, directory, destination, backup.Options{
		VerifyCredentials: sandbox.VerifySandboxTokenCredentials,
	})
}

// RestoreBackup verifies backup checksums and sandbox token consistency, then
// installs a ready-to-open state directory at destination.
func RestoreBackup(ctx context.Context, destination, source string) (BackupPoint, error) {
	return backup.Restore(ctx, destination, source, backup.Options{
		VerifyCredentials: sandbox.VerifySandboxTokenCredentials,
	})
}

// InspectStateReport runs offline SQLite quick_check, foreign_key_check, and
// full SHA-256 verification of referenced ready snapshots under the exclusive writer lock.
func InspectStateReport(ctx context.Context, stateDir, dataDir string) (verified, unreferenced int, err error) {
	state, err := sqlite.OpenWithDataDir(stateDir, dataDir, false)
	if err != nil {
		return 0, 0, err
	}
	if err = state.QuickCheck(ctx); err == nil {
		verified, unreferenced, err = sandbox.VerifyReadySnapshots(ctx, state.Database(), state.Snapshots())
	}
	return verified, unreferenced, errors.Join(err, state.Close())
}

// ExportEgressRootCA returns ONLY the public Root CA certificate PEM for
// pre-baking into guest base images. When external PKI paths are not supplied,
// it opens the store under writer.lock and initializes credentials/pki/ if needed.
func ExportEgressRootCA(stateDir string, pkiOpts EgressPKIOptions) ([]byte, error) {
	if err := pkiOpts.Validate(); err != nil {
		return nil, errs.Mark(err, ErrInvalid, "application.egress_pki.validate")
	}
	if pkiOpts.Configured() {
		authority, err := proxy.LoadExternalAuthority(pkiOpts, time.Now())
		if err != nil {
			if errors.Is(err, proxy.ErrIncompatiblePKI) {
				return nil, errs.Mark(err, ErrIncompatible, "application.egress_pki.external")
			}
			return nil, err
		}
		return authority.RootCertPEM(), nil
	}
	state, err := sqlite.Open(stateDir, false)
	if err != nil {
		return nil, err
	}
	authority, err := proxy.EnsureManagedAuthority(state.Credentials(), time.Now())
	err = errors.Join(err, state.Close())
	if err != nil {
		return nil, err
	}
	return authority.RootCertPEM(), nil
}

// RotateEgressIntermediateCA issues a fresh node-level Intermediate CA under the
// existing persisted Root CA in <stateDir>/credentials/pki/ without altering Root CA.
func RotateEgressIntermediateCA(stateDir string) (time.Time, error) {
	state, err := sqlite.Open(stateDir, false)
	if err != nil {
		return time.Time{}, err
	}
	notAfter, err := proxy.RotateIntermediateCA(state.Credentials(), time.Now())
	if errors.Is(err, proxy.ErrIncompatiblePKI) {
		err = errs.Mark(err, ErrIncompatible, "application.egress_pki.rotate")
	}
	return notAfter, errors.Join(err, state.Close())
}

// RotatePreviewKeys generates a fresh preview signing key under writer.lock
// and retains the prior key (when present) for one overlap window so existing
// preview URLs keep validating across daemon restart.
func RotatePreviewKeys(stateDir string) (PreviewKeyRotation, error) {
	state, err := sqlite.Open(stateDir, false)
	if err != nil {
		return PreviewKeyRotation{}, err
	}
	keys, rotateErr := dataplane.RotatePreviewKeys(state.Credentials())
	closeErr := state.Close()
	if err := errors.Join(rotateErr, closeErr); err != nil {
		return PreviewKeyRotation{}, err
	}
	return PreviewKeyRotation{
		RotatedAt:           keys.RotatedAt,
		PreviousKeyRetained: len(keys.Previous) > 0,
	}, nil
}
