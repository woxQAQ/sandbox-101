// Package store owns the SQLite persistence infrastructure and writer lock.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
	_ "modernc.org/sqlite"

	"github.com/woxQAQ/silo/internal/fsutil"
	"github.com/woxQAQ/silo/internal/migration"
	"github.com/woxQAQ/silo/internal/store/credential"
	"github.com/woxQAQ/silo/internal/store/snapshot"
)

var (
	ErrRecovery = errors.New("silo store requires recovery")
	ErrConflict = errors.New("silo store already owned or initialized")
)

// State owns the writer lock, database, private credentials directory, and
// snapshot/golden data store.
type State struct {
	db          *Database
	lock        *os.File
	directory   string
	dataDir     string
	credentials *credential.Store
	snapshots   *snapshot.Store
}

func resolveStateDirectory(directory string, initialize bool) (string, error) {
	directory, err := filepath.Abs(directory)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(directory)
	if err == nil {
		return resolved, nil
	}
	if !initialize || !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if info, lerr := os.Lstat(directory); lerr == nil && info.Mode()&os.ModeSymlink != 0 {
		return "", err
	}
	resolvedParent, err := filepath.EvalSymlinks(filepath.Dir(directory))
	if err != nil {
		return "", err
	}
	return filepath.Join(resolvedParent, filepath.Base(directory)), nil
}

// Open owns one writer lock and one SQLite database, using directory as both
// StateDir and DataDir.
func Open(directory string, initialize bool) (*State, error) {
	return OpenWithDataDir(directory, directory, initialize)
}

// OpenWithDataDir opens StateDir (database, writer.lock, credentials) and
// DataDir (images, vms, snapshots, goldens). Both paths must be non-empty.
func OpenWithDataDir(directory, dataDir string, initialize bool) (*State, error) {
	if dataDir == "" {
		return nil, fmt.Errorf("%w: data directory is required", ErrRecovery)
	}
	directory, err := prepareStateDirectory(directory, initialize)
	if err != nil {
		return nil, err
	}
	resolvedDataDir := directory
	if dataDir != directory {
		resolvedDataDir, err = prepareDataDirectory(dataDir, initialize)
		if err != nil {
			return nil, err
		}
	}
	lock, err := acquireWriterLock(directory, initialize)
	if err != nil {
		return nil, err
	}
	state := &State{
		lock:        lock,
		directory:   directory,
		dataDir:     resolvedDataDir,
		credentials: credential.New(directory),
		snapshots:   snapshot.New(resolvedDataDir),
	}
	fail := func(err error) (*State, error) {
		return nil, errors.Join(err, state.Close())
	}
	path := filepath.Join(directory, "silo.db")
	if err := prepareDatabaseFile(path, initialize); err != nil {
		return fail(err)
	}
	database, err := sql.Open("sqlite", storeDSN(path, "rw", false))
	if err != nil {
		return fail(err)
	}
	state.db = &Database{
		db:         database,
		statements: map[string]*sql.Stmt{},
	}
	// WAL permits concurrent read connections while Database.writeMu serializes
	// write transactions across the control plane.
	state.db.db.SetMaxOpenConns(4)
	if initialize {
		if err = state.initialize(); err != nil {
			return fail(err)
		}
	} else if err = migration.VerifyIdentity(context.Background(), state.db.db); err != nil {
		return fail(fmt.Errorf("%w: database identity check failed: %v", ErrRecovery, err))
	}
	return state, nil
}

func prepareStateDirectory(directory string, initialize bool) (string, error) {
	directory, err := preparePrivateDirectory(directory, "state", initialize)
	if err != nil {
		return "", err
	}
	if initialize {
		entries, err := os.ReadDir(directory)
		if err != nil {
			return "", err
		}
		if len(entries) != 0 {
			return "", fmt.Errorf("%w: initialization requires an empty private directory", ErrRecovery)
		}
		return directory, nil
	}
	for _, name := range []string{"silo.db", "writer.lock"} {
		if err = privateStoreFile(filepath.Join(directory, name)); err != nil {
			return "", fmt.Errorf("%w: incomplete store: %v", ErrRecovery, err)
		}
	}
	return directory, nil
}

func prepareDataDirectory(directory string, initialize bool) (string, error) {
	return preparePrivateDirectory(directory, "data", initialize)
}

func preparePrivateDirectory(directory, label string, initialize bool) (string, error) {
	directory, err := resolveStateDirectory(directory, initialize)
	if err != nil {
		if !initialize {
			return "", fmt.Errorf("%w: private %s directory unavailable: %v", ErrRecovery, label, err)
		}
		return "", err
	}
	if initialize {
		parent, err := fsutil.OpenDir(filepath.Dir(directory))
		if err != nil {
			return "", err
		}
		_ = parent.Close()
		if err = os.Mkdir(directory, 0o700); err != nil && !os.IsExist(err) {
			return "", err
		}
	}
	root, err := fsutil.OpenDir(directory)
	if err != nil {
		return "", fmt.Errorf("%w: private %s directory unavailable: %v", ErrRecovery, label, err)
	}
	info, err := root.Stat()
	_ = root.Close()
	if err != nil {
		return "", err
	}
	if info.Mode().Perm() != 0o700 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return "", fmt.Errorf("%w: %s directory must be owned by this writer and mode 0700", ErrRecovery, label)
	}
	return directory, nil
}

func acquireWriterLock(directory string, initialize bool) (*os.File, error) {
	flags := unix.O_RDWR | unix.O_NOFOLLOW | unix.O_CLOEXEC
	if initialize {
		flags |= unix.O_CREAT | unix.O_EXCL
	}
	fd, err := unix.Open(filepath.Join(directory, "writer.lock"), flags, 0o600)
	if err != nil {
		return nil, err
	}
	lock := os.NewFile(uintptr(fd), "writer.lock")
	if err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("%w: another writer holds this store", ErrConflict)
	}
	return lock, nil
}

func prepareDatabaseFile(path string, initialize bool) error {
	if initialize {
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
		if err != nil {
			return err
		}
		return file.Close()
	}
	// Verify database identity read-only before opening a writable connection.
	probe, err := OpenReadOnly(context.Background(), path)
	if probe != nil {
		err = errors.Join(err, probe.Close())
	}
	if err != nil {
		return fmt.Errorf("%w: unsupported or foreign database: %v", ErrRecovery, err)
	}
	return nil
}

func privateStoreFile(path string) error {
	return fsutil.VerifyPrivateRegularFile(path)
}

func storeDSN(path, mode string, immutable bool) string {
	uri := url.URL{
		Scheme: "file",
		Path:   path,
	}
	query := uri.Query()
	query.Set("mode", mode)
	if immutable {
		query.Set("immutable", "1")
	} else if mode == "rw" {
		for _, pragma := range []string{
			"busy_timeout(5000)",
			"journal_mode(WAL)",
			"synchronous(FULL)",
			"foreign_keys(ON)",
		} {
			query.Add("_pragma", pragma)
		}
	}
	uri.RawQuery = query.Encode()
	return uri.String()
}

func (state *State) initialize() error {
	if err := migration.InstallBaseline(context.Background(), state.db.db); err != nil {
		return err
	}
	var busy, frames, checkpointed int
	if err := state.db.db.QueryRow("PRAGMA wal_checkpoint(FULL)").Scan(&busy, &frames, &checkpointed); err != nil {
		return err
	}
	if busy != 0 || frames != checkpointed {
		return fmt.Errorf("initial schema checkpoint incomplete")
	}
	return nil
}

// OpenReadOnly opens an existing Silo SQLite database file read-only in
// immutable mode and verifies its application_id and user_version.
func OpenReadOnly(ctx context.Context, path string) (*sql.DB, error) {
	database, err := sql.Open("sqlite", storeDSN(path, "ro", true))
	if err != nil {
		return nil, err
	}
	database.SetMaxOpenConns(1)
	if err := migration.VerifyIdentity(ctx, database); err != nil {
		return nil, errors.Join(err, database.Close())
	}
	return database, nil
}

// CreateWriterLock creates and fsyncs an empty mode-0600 writer.lock file in
// directory so a restored state directory can be opened by Open.
func CreateWriterLock(directory string) error {
	lock, err := os.OpenFile(filepath.Join(directory, "writer.lock"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	return errors.Join(lock.Sync(), lock.Close())
}

func (state *State) Database() *Database {
	return state.db
}

func (state *State) Directory() string {
	return state.directory
}

// DataDir returns the directory holding images, VMs, snapshots, and goldens.
func (state *State) DataDir() string {
	return state.dataDir
}

// Credentials exposes the private credential store rooted in this state.
func (state *State) Credentials() *credential.Store {
	return state.credentials
}

// Snapshots exposes the on-disk snapshot/golden store rooted in DataDir.
func (state *State) Snapshots() *snapshot.Store {
	return state.snapshots
}

// ExportDatabase writes a consistent, fsynced mode-0600 snapshot of silo.db to
// destination via SQLite VACUUM INTO under both State's flock and Database's
// single writer mutex.
func (state *State) ExportDatabase(ctx context.Context, destination string) error {
	if err := state.db.vacuumInto(ctx, destination); err != nil {
		return err
	}
	file, err := os.OpenFile(destination, os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	if err = file.Chmod(0o600); err != nil {
		return errors.Join(err, file.Close())
	}
	return errors.Join(file.Sync(), file.Close())
}

func (state *State) Close() error {
	var result error
	if state.db != nil {
		result = state.db.Close()
	}
	if state.lock != nil {
		// Release the flock explicitly so an inherited fd from a concurrent fork
		// cannot retain writer ownership past Close.
		unlockErr := unix.Flock(int(state.lock.Fd()), unix.LOCK_UN)
		result = errors.Join(result, unlockErr, state.lock.Close())
		state.lock = nil
	}
	return result
}
