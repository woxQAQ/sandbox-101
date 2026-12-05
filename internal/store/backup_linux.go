package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/fsutil"
	"github.com/woxQAQ/haven/internal/store/internal/dbgen"
)

// The control-plane backup carries the database and the re-deliverable
// sandbox credential files. Egress audit archives and runtime resources are
// owned by their own retention and recovery paths.
const backupFormat = 4

const databaseComponent = "haven.db"

// credentialRoot is the relative credential directory inside one backup.
const credentialRoot = "credentials"

type BackupPoint struct {
	Format    int               `json:"format"`
	ID        string            `json:"id"`
	CreatedAt time.Time         `json:"created_at"`
	Files     map[string]string `json:"files"`
}
type recoveryReview struct {
	Format     int         `json:"format"`
	Backup     BackupPoint `json:"backup"`
	Note       string      `json:"note"`
	ReviewedAt time.Time   `json:"reviewed_at"`
}

// BackupState takes the normal exclusive writer lock after the daemon exits.
// Runtime disks, RAM and physical custody require separate resource recovery.
func BackupState(ctx context.Context, directory, destination string, validation Validation) (BackupPoint, error) {
	state, err := Open(directory, false, validation)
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
	copyDB, err := sql.Open("sqlite", storeDSN(database, "ro", true))
	if err != nil {
		return point, err
	}
	copyDB.SetMaxOpenConns(1)
	err = state.validate(copyDB)
	err = errors.Join(err, copyDB.Close())
	if err != nil {
		return point, err
	}
	// Committed token identities must pair with their credential files before
	// the backup can claim re-deliverable sandbox credentials.
	if err = verifyCredentialPairs(ctx, state.db.DB, state.credentials); err != nil {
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

// verifyCredentialPairs checks every committed sandbox token digest against
// its private credential file. A mismatch is manual recovery, never a repair.
func verifyCredentialPairs(ctx context.Context, database *sql.DB, store *CredentialStore) error {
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
			return fmt.Errorf("%w: sandbox %s credential file disagrees with its committed digest", errs.ErrManualRecovery, row.ID)
		}
	}
	return nil
}

// copyCredentialMaterial copies only re-deliverable sandbox bearer tokens into
// destination. Third-party egress secret versions stay local to the running
// host and are never exported into offline metadata backups.
func copyCredentialMaterial(ctx context.Context, store *CredentialStore, destination string) (map[string]string, error) {
	files := map[string]string{}
	sandboxIDs, err := store.SandboxTokenIDs()
	if err != nil {
		return nil, err
	}
	for _, id := range sandboxIDs {
		if !validSandboxTokenID(id) {
			return nil, fmt.Errorf("%w: invalid sandbox credential identity %q", errs.ErrManualRecovery, id)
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

// verifyBackupMaterials confirms each listed file is a private regular file
// matching its checksum, and re-pairs committed token digests with the
// credential files carried by this backup.
func verifyBackupMaterials(ctx context.Context, source string, point BackupPoint, database *sql.DB) error {
	for relative, checksum := range point.Files {
		if relative != databaseComponent && !credentialComponent(relative) {
			return fmt.Errorf("%w: unsupported backup component %s", errs.ErrIncompatible, relative)
		}
		path := filepath.Join(source, relative)
		if err := privateStoreFile(path); err != nil {
			return fmt.Errorf("%w: backup component %s is not a private regular file", errs.ErrIncompatible, relative)
		}
		hash, err := fsutil.DigestFileContext(ctx, path)
		if err != nil {
			return err
		}
		if hash != checksum {
			return fmt.Errorf("%w: backup component checksum mismatch", errs.ErrIncompatible)
		}
	}
	restored := NewCredentialStore(source)
	if err := verifyCredentialPairs(ctx, database, restored); err != nil {
		return err
	}
	return nil
}

func readBackup(ctx context.Context, source string, validation Validation) (BackupPoint, error) {
	if err := validation.check(); err != nil {
		return BackupPoint{}, err
	}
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
		return point, fmt.Errorf("%w: unsupported metadata backup", errs.ErrIncompatible)
	}
	database, err := sql.Open("sqlite", storeDSN(filepath.Join(source, databaseComponent), "ro", true))
	if err != nil {
		return point, err
	}
	database.SetMaxOpenConns(1)
	restored := NewCredentialStore(source)
	state := &State{
		validation:  validation,
		directory:   source,
		credentials: restored,
	}
	err = state.validate(database)
	if err == nil {
		err = verifyBackupMaterials(ctx, source, point, database)
	}
	return point, errors.Join(err, database.Close())
}

// RestoreBackup installs only a new metadata directory. The recovery fence is
// published before any component, and ordinary startup cannot replay this state.
func RestoreBackup(ctx context.Context, destination, source string, validation Validation) (BackupPoint, error) {
	point, err := readBackup(ctx, source, validation)
	if err != nil {
		return point, err
	}
	if err = os.Mkdir(destination, 0o700); err != nil {
		return point, err
	}
	if err = fsutil.WriteJSON(filepath.Join(destination, "RECOVERY_REQUIRED"), point); err != nil {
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

// credentialComponent reports whether the relative path is a re-deliverable
// sandbox credential written by backup. Secret versions and unknown paths fail closed.
func credentialComponent(relative string) bool {
	prefix := credentialRoot + "/sandboxes/"
	if !strings.HasPrefix(relative, prefix) {
		return false
	}
	return validSandboxTokenID(strings.TrimPrefix(relative, prefix))
}

// backupComponentOrder keeps the database first, then credential paths in a
// stable order for deterministic restore behavior. Unknown entries are rejected.
func backupComponentOrder(point BackupPoint) ([]string, error) {
	order := []string{
		databaseComponent,
	}
	for relative := range point.Files {
		if relative == databaseComponent {
			continue
		}
		if !credentialComponent(relative) {
			return nil, fmt.Errorf("%w: unsupported backup component %s", errs.ErrIncompatible, relative)
		}
		order = append(order, relative)
	}
	return order, nil
}

// AcknowledgeRecovery records review without granting effect replay or GC
// authority. A store in manual recovery mode remains available for metadata diagnostics.
func AcknowledgeRecovery(ctx context.Context, directory, note string) error {
	if len(strings.TrimSpace(note)) < 16 || len(note) > 16384 {
		return fmt.Errorf("%w: a bounded review note describing missing ownership history is required", errs.ErrInvalid)
	}
	fd, err := unix.Open(filepath.Join(directory, "writer.lock"), unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	lock := os.NewFile(uintptr(fd), "writer.lock")
	defer func() {
		_ = lock.Close()
	}()
	if err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return fmt.Errorf("%w: Haven store is active", errs.ErrConflict)
	}
	defer func() {
		_ = unix.Flock(fd, unix.LOCK_UN)
	}()
	if err = privateStoreFile(filepath.Join(directory, "RECOVERY_REQUIRED")); err != nil {
		return err
	}
	var point BackupPoint
	if err = fsutil.ReadJSON(filepath.Join(directory, "RECOVERY_REQUIRED"), &point); err != nil {
		return err
	}
	if point.Format != backupFormat || !validBackupID(point.ID) || len(point.Files) == 0 {
		return fmt.Errorf("%w: unsupported recovery review", errs.ErrIncompatible)
	}
	order, err := backupComponentOrder(point)
	if err != nil {
		return err
	}
	for _, relative := range order {
		if err = privateStoreFile(filepath.Join(directory, relative)); err != nil {
			return err
		}
		hash, err := fsutil.DigestFileContext(ctx, filepath.Join(directory, relative))
		if err != nil {
			return err
		}
		if hash != point.Files[relative] {
			return fmt.Errorf("%w: restored metadata changed before review", errs.ErrManualRecovery)
		}
	}
	if err = fsutil.WriteJSON(filepath.Join(directory, "RECOVERY_REVIEWED.json"), recoveryReview{
		Format:     1,
		Backup:     point,
		Note:       note,
		ReviewedAt: time.Now().UTC(),
	}); err != nil {
		return err
	}
	if err = os.Remove(filepath.Join(directory, "RECOVERY_REQUIRED")); err != nil {
		return err
	}
	return fsutil.SyncDir(directory)
}
