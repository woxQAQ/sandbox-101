package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsutil"
	"github.com/woxQAQ/silo/internal/migration"
	"github.com/woxQAQ/silo/internal/store/credential"
	"github.com/woxQAQ/silo/internal/store/internal/dbgen"
)

const (
	backupFormat      = 5
	databaseComponent = "silo.db"
	credentialRoot    = "credentials"
)

// BackupPoint records one offline metadata backup and its file digests.
type BackupPoint struct {
	Format    int               `json:"format"`
	ID        string            `json:"id"`
	CreatedAt time.Time         `json:"created_at"`
	Files     map[string]string `json:"files"`
}

// BackupState acquires the exclusive writer lock after daemon exit and exports
// a consistent SQLite snapshot (via VACUUM INTO) plus re-deliverable sandbox
// token files. Node-private egress secret versions are excluded.
func BackupState(ctx context.Context, directory, destination string) (BackupPoint, error) {
	state, err := Open(directory, false)
	if err != nil {
		return BackupPoint{}, err
	}
	point, err := state.backup(ctx, destination)
	return point, errors.Join(err, state.Close())
}

func (state *State) backup(ctx context.Context, destination string) (BackupPoint, error) {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return BackupPoint{}, err
	}
	point := BackupPoint{
		Format:    backupFormat,
		ID:        "backup-" + hex.EncodeToString(random[:]),
		CreatedAt: time.Now().UTC(),
		Files:     map[string]string{},
	}
	if err := os.Mkdir(destination, 0o700); err != nil {
		return point, err
	}
	database := filepath.Join(destination, databaseComponent)
	if _, err := state.db.ExecContext(ctx, "VACUUM INTO ?", database); err != nil {
		return point, err
	}
	if err := syncBackupFile(database); err != nil {
		return point, err
	}
	if err := verifyCredentialPairs(ctx, state.db.db, state.credentials); err != nil {
		return point, err
	}
	files, err := copyCredentialMaterial(ctx, state.credentials, destination)
	if err != nil {
		return point, err
	}
	point.Files[databaseComponent], err = fsutil.DigestFileContext(ctx, database)
	if err != nil {
		return point, err
	}
	for relative, source := range files {
		point.Files[relative], err = fsutil.DigestFileContext(ctx, source)
		if err != nil {
			return point, err
		}
	}
	if err = fsutil.WriteJSON(filepath.Join(destination, "backup.json"), point); err != nil {
		return point, err
	}
	return point, fsutil.SyncDir(filepath.Dir(destination))
}

func syncBackupFile(path string) error {
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	if err = file.Chmod(0o600); err != nil {
		return errors.Join(err, file.Close())
	}
	return errors.Join(file.Sync(), file.Close())
}

func verifyCredentialPairs(ctx context.Context, database *sql.DB, store *credential.Store) error {
	rows, err := dbgen.New(database).ListSandboxTokenDigests(ctx)
	if err != nil {
		return err
	}
	for _, row := range rows {
		token, err := store.ReadSandboxToken(row.ID)
		if err != nil {
			return err
		}
		if auth.TokenDigest(token) != row.TokenDigest {
			return fmt.Errorf("%w: sandbox %s credential disagrees with committed digest", ErrRecovery, row.ID)
		}
	}
	return nil
}

func copyCredentialMaterial(ctx context.Context, store *credential.Store, destination string) (map[string]string, error) {
	files := map[string]string{}
	sandboxIDs, err := store.SandboxTokenIDs()
	if err != nil {
		return nil, err
	}
	for _, id := range sandboxIDs {
		if !credential.ValidSandboxTokenID(id) {
			return nil, fmt.Errorf("%w: invalid sandbox credential identity %q", ErrRecovery, id)
		}
		relative := credentialRoot + "/sandboxes/" + id
		source := filepath.Join(store.Directory(), "sandboxes", id)
		if err = copyBackupComponent(ctx, source, filepath.Join(destination, relative)); err != nil {
			return nil, err
		}
		files[relative] = source
	}
	if len(files) == 0 {
		return files, nil
	}
	if err = fsutil.SyncDir(filepath.Join(destination, credentialRoot, "sandboxes")); err != nil {
		return nil, err
	}
	return files, fsutil.SyncDir(filepath.Join(destination, credentialRoot))
}

func copyBackupComponent(ctx context.Context, source, destination string) error {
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

func readBackup(ctx context.Context, source string) (BackupPoint, error) {
	var point BackupPoint
	directory, err := fsutil.OpenDir(source)
	if err != nil {
		return point, err
	}
	_ = directory.Close()
	if err = privateStoreFile(filepath.Join(source, "backup.json")); err != nil {
		return point, err
	}
	if err = fsutil.ReadJSON(filepath.Join(source, "backup.json"), &point); err != nil {
		return point, err
	}
	if point.Format != backupFormat || !validBackupID(point.ID) || len(point.Files) == 0 || point.Files[databaseComponent] == "" {
		return point, errs.Fail(ErrIncompatibleBackup, "store.read_backup", slog.Int("format", point.Format))
	}
	for relative, checksum := range point.Files {
		if relative != databaseComponent && !credentialComponent(relative) {
			return point, errs.Fail(ErrIncompatibleBackup, "store.read_backup", slog.String("component", relative))
		}
		path := filepath.Join(source, relative)
		if err := privateStoreFile(path); err != nil {
			return point, errs.Mark(err, ErrIncompatibleBackup, "store.read_backup.component", slog.String("component", relative))
		}
		hash, err := fsutil.DigestFileContext(ctx, path)
		if err != nil {
			return point, err
		}
		if hash != checksum {
			return point, errs.Fail(ErrIncompatibleBackup, "store.read_backup.checksum", slog.String("component", relative))
		}
	}
	database, err := sql.Open("sqlite", storeDSN(filepath.Join(source, databaseComponent), "ro", true))
	if err != nil {
		return point, err
	}
	database.SetMaxOpenConns(1)
	err = migration.VerifyIdentity(ctx, database)
	if err == nil {
		err = verifyCredentialPairs(ctx, database, credential.New(source))
	}
	return point, errors.Join(err, database.Close())
}

// RestoreBackup verifies backup checksums and installs a ready-to-open state
// directory at destination (which must not already exist).
func RestoreBackup(ctx context.Context, destination, source string) (BackupPoint, error) {
	point, err := readBackup(ctx, source)
	if err != nil {
		return point, err
	}
	if err = os.Mkdir(destination, 0o700); err != nil {
		return point, err
	}
	order, err := backupComponentOrder(point)
	if err != nil {
		return point, err
	}
	hasSandboxes := false
	for _, relative := range order {
		if err = copyBackupComponent(ctx, filepath.Join(source, relative), filepath.Join(destination, relative)); err != nil {
			return point, err
		}
		if strings.HasPrefix(relative, credentialRoot+"/sandboxes/") {
			hasSandboxes = true
		}
	}
	if hasSandboxes {
		if err = fsutil.SyncDir(filepath.Join(destination, credentialRoot, "sandboxes")); err != nil {
			return point, err
		}
		if err = fsutil.SyncDir(filepath.Join(destination, credentialRoot)); err != nil {
			return point, err
		}
	}
	lock, err := os.OpenFile(filepath.Join(destination, "writer.lock"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return point, err
	}
	if err = errors.Join(lock.Sync(), lock.Close()); err != nil {
		return point, err
	}
	if err = fsutil.SyncDir(destination); err != nil {
		return point, err
	}
	return point, fsutil.SyncDir(filepath.Dir(destination))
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

func backupComponentOrder(point BackupPoint) ([]string, error) {
	order := []string{databaseComponent}
	for relative := range point.Files {
		if relative == databaseComponent {
			continue
		}
		if !credentialComponent(relative) {
			return nil, errs.Fail(ErrIncompatibleBackup, "store.backup_component_order", slog.String("component", relative))
		}
		order = append(order, relative)
	}
	return order, nil
}
