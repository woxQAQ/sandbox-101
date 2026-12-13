// Package backup exports and restores offline SQLite and sandbox-token backups
// under writer.lock with SHA-256 verification. Node-private namespaces
// (secrets/, pki/, preview/) are never exported.
package backup

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsx"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/credential"
	"github.com/woxQAQ/silo/internal/store/sqlite"
)

const (
	backupFormat      = 5
	databaseComponent = "silo.db"
	credentialRoot    = "credentials"
)

// ErrIncompatible reports a corrupted, foreign, or unsupported offline metadata backup.
var ErrIncompatible = errors.New("incompatible metadata backup")

// Point records one offline metadata backup and its file digests.
type Point struct {
	Format    int               `json:"format"`
	ID        string            `json:"id"`
	CreatedAt time.Time         `json:"created_at"`
	Files     map[string]string `json:"files"`
}

// Options configures domain-level consistency checks invoked during backup and restore.
type Options struct {
	// VerifyCredentials validates that exported or restored sandbox credential
	// files match the committed database state.
	VerifyCredentials func(ctx context.Context, db store.DBTX, creds *credential.Store) error
}

// Export acquires the exclusive writer lock after daemon exit and exports a
// consistent SQLite snapshot (via VACUUM INTO) plus re-deliverable sandbox
// token files. Node-private credential namespaces stay local to the node.
func Export(ctx context.Context, stateDir, destination string, opts Options) (Point, error) {
	state, err := sqlite.Open(stateDir, false)
	if err != nil {
		return Point{}, err
	}
	point, err := exportState(ctx, state, destination, opts)
	return point, errors.Join(err, state.Close())
}

func exportState(ctx context.Context, state *sqlite.State, destination string, opts Options) (Point, error) {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return Point{}, err
	}
	point := Point{
		Format:    backupFormat,
		ID:        "backup-" + hex.EncodeToString(random[:]),
		CreatedAt: time.Now().UTC(),
		Files:     map[string]string{},
	}
	if err := os.Mkdir(destination, 0o700); err != nil {
		return point, err
	}
	database := filepath.Join(destination, databaseComponent)
	if err := state.ExportDatabase(ctx, database); err != nil {
		return point, err
	}
	if opts.VerifyCredentials != nil {
		if err := opts.VerifyCredentials(ctx, state.Database(), state.Credentials()); err != nil {
			return point, err
		}
	}
	files, err := copyCredentialMaterial(ctx, state.Credentials(), destination)
	if err != nil {
		return point, err
	}
	point.Files[databaseComponent], err = fsx.DigestFileContext(ctx, database)
	if err != nil {
		return point, err
	}
	for relative, source := range files {
		point.Files[relative], err = fsx.DigestFileContext(ctx, source)
		if err != nil {
			return point, err
		}
	}
	if err = fsx.WriteJSON(filepath.Join(destination, "backup.json"), point); err != nil {
		return point, err
	}
	return point, fsx.SyncDir(filepath.Dir(destination))
}

func copyCredentialMaterial(ctx context.Context, creds *credential.Store, destination string) (map[string]string, error) {
	files := map[string]string{}
	sandboxIDs, err := creds.SandboxTokenIDs()
	if err != nil {
		return nil, err
	}
	for _, id := range sandboxIDs {
		if !credential.ValidSandboxTokenID(id) {
			return nil, fmt.Errorf("%w: invalid sandbox credential identity %q", store.ErrRecovery, id)
		}
		relative := credentialRoot + "/sandboxes/" + id
		source := filepath.Join(creds.Directory(), "sandboxes", id)
		if err = copyComponent(ctx, source, filepath.Join(destination, relative)); err != nil {
			return nil, err
		}
		files[relative] = source
	}
	if len(files) == 0 {
		return files, nil
	}
	if err = fsx.SyncDir(filepath.Join(destination, credentialRoot, "sandboxes")); err != nil {
		return nil, err
	}
	return files, fsx.SyncDir(filepath.Join(destination, credentialRoot))
}

func copyComponent(ctx context.Context, source, destination string) error {
	if err := os.MkdirAll(filepath.Dir(destination), 0o700); err != nil {
		return err
	}
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer func() {
		_ = input.Close()
	}()
	output, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = io.Copy(output, input)
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = output.Sync()
	}
	return errors.Join(err, output.Close())
}

func readBackup(ctx context.Context, source string, opts Options) (Point, error) {
	var point Point
	directory, err := fsx.OpenDir(source)
	if err != nil {
		return point, err
	}
	_ = directory.Close()
	if err = fsx.VerifyPrivateRegularFile(filepath.Join(source, "backup.json")); err != nil {
		return point, err
	}
	if err = fsx.ReadJSON(filepath.Join(source, "backup.json"), &point); err != nil {
		return point, err
	}
	if point.Format != backupFormat || !validBackupID(point.ID) || len(point.Files) == 0 || point.Files[databaseComponent] == "" {
		return point, errs.Fail(ErrIncompatible, "backup.read", slog.Int("format", point.Format))
	}
	for relative, checksum := range point.Files {
		if relative != databaseComponent && !credentialComponent(relative) {
			return point, errs.Fail(ErrIncompatible, "backup.read", slog.String("component", relative))
		}
		path := filepath.Join(source, relative)
		if err := fsx.VerifyPrivateRegularFile(path); err != nil {
			return point, errs.Mark(err, ErrIncompatible, "backup.read.component", slog.String("component", relative))
		}
		hash, err := fsx.DigestFileContext(ctx, path)
		if err != nil {
			return point, err
		}
		if hash != checksum {
			return point, errs.Fail(ErrIncompatible, "backup.read.checksum", slog.String("component", relative))
		}
	}
	database, err := sqlite.OpenReadOnly(ctx, filepath.Join(source, databaseComponent))
	if err != nil {
		return point, err
	}
	if opts.VerifyCredentials != nil {
		err = opts.VerifyCredentials(ctx, database, credential.New(source))
	}
	return point, errors.Join(err, database.Close())
}

// Restore verifies backup checksums and installs a ready-to-open state
// directory at destination (which must not already exist).
func Restore(ctx context.Context, destination, source string, opts Options) (Point, error) {
	point, err := readBackup(ctx, source, opts)
	if err != nil {
		return point, err
	}
	if err = os.Mkdir(destination, 0o700); err != nil {
		return point, err
	}
	order, err := componentOrder(point)
	if err != nil {
		return point, err
	}
	hasSandboxes := false
	for _, relative := range order {
		if err = copyComponent(ctx, filepath.Join(source, relative), filepath.Join(destination, relative)); err != nil {
			return point, err
		}
		if strings.HasPrefix(relative, credentialRoot+"/sandboxes/") {
			hasSandboxes = true
		}
	}
	if hasSandboxes {
		if err = fsx.SyncDir(filepath.Join(destination, credentialRoot, "sandboxes")); err != nil {
			return point, err
		}
		if err = fsx.SyncDir(filepath.Join(destination, credentialRoot)); err != nil {
			return point, err
		}
	}
	if err = sqlite.CreateWriterLock(destination); err != nil {
		return point, err
	}
	if err = fsx.SyncDir(destination); err != nil {
		return point, err
	}
	return point, fsx.SyncDir(filepath.Dir(destination))
}

func validBackupID(id string) bool {
	if !strings.HasPrefix(id, "backup-") || len(id) != len("backup-")+32 {
		return false
	}
	_, err := hex.DecodeString(id[len("backup-"):])
	return err == nil
}

func credentialComponent(relative string) bool {
	prefix := credentialRoot + "/sandboxes/"
	if !strings.HasPrefix(relative, prefix) {
		return false
	}
	return credential.ValidSandboxTokenID(strings.TrimPrefix(relative, prefix))
}

func componentOrder(point Point) ([]string, error) {
	order := []string{databaseComponent}
	for relative := range point.Files {
		if relative == databaseComponent {
			continue
		}
		if !credentialComponent(relative) {
			return nil, errs.Fail(ErrIncompatible, "backup.component_order", slog.String("component", relative))
		}
		order = append(order, relative)
	}
	return order, nil
}
