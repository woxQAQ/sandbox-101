// Package sqlite implements Silo's SQLite persistence adapter, single-writer
// transaction serialization, and exclusive writer.lock ownership.
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/credential"
	"github.com/woxQAQ/silo/internal/store/snapshot"
)

// ErrUnsupported reports operations that require Linux file-locking and private
// directory enforcement.
var ErrUnsupported = errors.New("sqlite store unsupported on this platform")

// State owns the writer lock, database, private credentials directory, and
// snapshot store.
type State struct {
	db          *Database
	lock        *os.File
	directory   string
	dataDir     string
	credentials *credential.Store
	snapshots   *snapshot.Store
}

// Open owns one writer lock and one SQLite database, using directory as both
// StateDir and DataDir.
func Open(directory string, initialize bool) (*State, error) {
	return OpenWithDataDir(directory, directory, initialize)
}

// OpenWithDataDir opens StateDir (database, writer.lock, credentials) and
// DataDir (images, vms, snapshots). Both paths must be non-empty.
func OpenWithDataDir(directory, dataDir string, initialize bool) (*State, error) {
	return openWithDataDir(directory, dataDir, initialize)
}

// OpenReadOnly opens an existing Silo SQLite database file read-only in
// immutable mode and verifies its application_id and user_version.
func OpenReadOnly(ctx context.Context, path string) (*sql.DB, error) {
	return openReadOnly(ctx, path)
}

// CreateWriterLock creates and fsyncs an empty mode-0600 writer.lock file in
// directory so a restored state directory can be opened by Open.
func CreateWriterLock(directory string) error {
	return createWriterLock(directory)
}

// Handle returns a borrowed store.Handle backed by this State. The exposed
// Database view enforces serialized writes via store.WithWriteTx.
func (state *State) Handle() store.Handle {
	return store.Handle{
		Database:    state.db.Guarded(),
		Directory:   state.Directory(),
		DataDir:     state.DataDir(),
		Credentials: state.credentials,
		Snapshots:   state.snapshots,
	}
}

func (state *State) Database() *Database {
	return state.db
}

func (state *State) Directory() string {
	return state.directory
}

// DataDir returns the directory holding images, VMs, and snapshots.
func (state *State) DataDir() string {
	return state.dataDir
}

// Credentials exposes the private credential store rooted in this state.
func (state *State) Credentials() *credential.Store {
	return state.credentials
}

// Snapshots exposes the on-disk snapshot store rooted in DataDir.
func (state *State) Snapshots() *snapshot.Store {
	return state.snapshots
}

// ExportDatabase writes a consistent, fsynced mode-0600 snapshot of silo.db to
// destination via SQLite VACUUM INTO under both State's flock and Database's
// single writer mutex.
func (state *State) ExportDatabase(ctx context.Context, destination string) error {
	return state.exportDatabase(ctx, destination)
}

// QuickCheck runs SQLite's quick_check integrity check and foreign_key_check
// for explicit offline diagnostics (`silo doctor`).
func (state *State) QuickCheck(ctx context.Context) error {
	var integrity string
	if err := state.db.db.QueryRowContext(ctx, "PRAGMA quick_check").Scan(&integrity); err != nil || integrity != "ok" {
		return fmt.Errorf("integrity check failed: %v (%s)", err, integrity)
	}
	invalid, err := store.HasForeignKeyViolations(ctx, state.db.db)
	if err != nil {
		return err
	}
	if invalid {
		return errors.New("foreign key violations found")
	}
	return nil
}

// Close closes the SQLite connection pool and explicitly unlocks writer.lock.
func (state *State) Close() error {
	return state.closeState()
}
