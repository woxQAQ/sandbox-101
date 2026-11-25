package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
	_ "modernc.org/sqlite"

	"github.com/woxQAQ/haven/loom"
	"github.com/woxQAQ/haven/store/internal/dbgen"
)

var (
	errStoreRecovery = errors.New("haven store requires manual recovery")
	errStoreConflict = errors.New("haven store already owned or initialized")
)

// State owns the writer lock, database and node key.
type State struct {
	validation     Validation
	manualRecovery bool
	db             *Database
	lock           *os.File
	directory      string
	key            []byte
}

// Open owns one writer lock and one database. It performs no dispatch,
// reconciliation, resource discovery, metadata migration or recovery replay.
func Open(directory string, initialize bool, validation Validation) (*State, error) {
	if err := validation.check(); err != nil {
		return nil, err
	}
	directory, err := filepath.Abs(directory)
	if err != nil {
		return nil, err
	}
	if initialize {
		parent, err := loom.OpenCaptureDir(filepath.Dir(directory))
		if err != nil {
			return nil, err
		}
		_ = parent.Close()
		if err = os.Mkdir(directory, 0o700); err != nil && !os.IsExist(err) {
			return nil, err
		}
	}
	root, err := loom.OpenCaptureDir(directory)
	if err != nil {
		return nil, fmt.Errorf("%w: private state directory unavailable: %v", errStoreRecovery, err)
	}
	info, err := root.Stat()
	_ = root.Close()
	if err != nil {
		return nil, err
	}
	if info.Mode().Perm() != 0o700 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return nil, fmt.Errorf("%w: state directory must be owned by this writer and mode 0700", errStoreRecovery)
	}
	state := &State{
		validation: validation,
		directory:  directory,
	}
	if initialize {
		entries, err := os.ReadDir(directory)
		if err != nil {
			return nil, err
		}
		if len(entries) != 0 {
			return nil, fmt.Errorf("%w: initialization requires an empty private directory", errStoreRecovery)
		}
	} else {
		if _, err := os.Lstat(filepath.Join(directory, "RECOVERY_REQUIRED")); err == nil {
			return nil, fmt.Errorf("%w: explicit recovery review is required", errStoreRecovery)
		} else if !os.IsNotExist(err) {
			return nil, err
		}
		for _, name := range []string{
			"haven.db",
			"writer.lock",
			"node.key",
		} {
			if err = privateStoreFile(filepath.Join(directory, name)); err != nil {
				return nil, fmt.Errorf("%w: incomplete store: %v", errStoreRecovery, err)
			}
		}
		state.key, err = os.ReadFile(filepath.Join(directory, "node.key"))
		if err != nil || len(state.key) != 32 {
			return nil, fmt.Errorf("%w: node key missing or inconsistent", errStoreRecovery)
		}
		if err = privateStoreFile(filepath.Join(directory, "RECOVERY_REVIEWED.json")); err == nil {
			var review recoveryReview
			if err = loom.ReadJSON(filepath.Join(directory, "RECOVERY_REVIEWED.json"), &review); err != nil {
				return nil, err
			}
			if review.Format != 1 || review.Backup.Files["node.key"] != "sha256:"+keyHash(state.key) || review.Backup.Format != backupFormat {
				return nil, fmt.Errorf("%w: recovery review identity inconsistent", errStoreRecovery)
			}
			state.manualRecovery = true
		} else if !os.IsNotExist(err) {
			return nil, err
		}
	}
	flags := unix.O_RDWR | unix.O_NOFOLLOW | unix.O_CLOEXEC
	if initialize {
		flags |= unix.O_CREAT | unix.O_EXCL
	}
	fd, err := unix.Open(filepath.Join(directory, "writer.lock"), flags, 0o600)
	if err != nil {
		return nil, err
	}
	state.lock = os.NewFile(uintptr(fd), "writer.lock")
	if err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = state.lock.Close()
		return nil, fmt.Errorf("%w: another writer holds this store", errStoreConflict)
	}
	fail := func(err error) (*State, error) {
		return nil, errors.Join(err, state.Close())
	}
	path := filepath.Join(directory, "haven.db")
	if initialize {
		state.key = make([]byte, 32)
		if _, err = rand.Read(state.key); err != nil {
			return fail(err)
		}
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
		if err != nil {
			return fail(err)
		}
		if err = file.Close(); err != nil {
			return fail(err)
		}
	} else {
		// Probe the checkpointed schema without creating WAL or SHM files.
		probe, err := sql.Open("sqlite", storeDSN(path, "ro", true))
		if err != nil {
			return fail(err)
		}
		probe.SetMaxOpenConns(1)
		err = state.validate(probe)
		err = errors.Join(err, probe.Close())
		if err != nil {
			return fail(fmt.Errorf("%w: unsupported or corrupt metadata: %v", errStoreRecovery, err))
		}
		reader, closeProbe, err := state.readOnlyProbe()
		if err != nil {
			return fail(err)
		}
		err = state.validate(reader)
		if err == nil {
			err = state.validation.Workflows(context.Background(), reader, Origin{
				Directory:      state.directory,
				ManualRecovery: state.manualRecovery,
			})
		}
		err = errors.Join(err, closeProbe())
		if err != nil {
			return fail(fmt.Errorf("%w: existing store validation failed: %v", errStoreRecovery, err))
		}
	}
	database, err := sql.Open("sqlite", storeDSN(path, "rw", false))
	if err != nil {
		return fail(err)
	}
	state.db = &Database{
		DB:         database,
		statements: map[string]*sql.Stmt{},
	}
	state.db.SetMaxOpenConns(1)
	if initialize {
		if err = state.initialize(); err != nil {
			return fail(err)
		}
		if err = loom.AtomicWrite(filepath.Join(directory, "node.key"), state.key, 0o600); err != nil {
			return fail(err)
		}
	} else if err = state.validate(state.db.DB); err != nil {
		return fail(fmt.Errorf("%w: metadata integrity failed: %v", errStoreRecovery, err))
	}
	return state, nil
}

func privateStoreFile(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("private regular file required: %s", path)
	}
	return nil
}

func keyHash(key []byte) string {
	hash := sha256.Sum256(key)
	return hex.EncodeToString(hash[:])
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
	err := Migrate(context.Background(), state.db.DB, func(tx *sql.Tx) error {
		return dbgen.New(tx).InsertNodeKeyFingerprint(context.Background(), keyHash(state.key))
	})
	if err != nil {
		return err
	}
	var busy, frames, checkpointed int
	if err = state.db.QueryRow("PRAGMA wal_checkpoint(FULL)").Scan(&busy, &frames, &checkpointed); err != nil {
		return err
	}
	if busy != 0 || frames != checkpointed {
		return fmt.Errorf("initial schema checkpoint incomplete")
	}
	return nil
}

func (state *State) validate(database *sql.DB) error {
	var integrity string
	if err := database.QueryRow("PRAGMA quick_check").Scan(&integrity); err != nil || integrity != "ok" {
		return fmt.Errorf("integrity check failed: %v %s", err, integrity)
	}
	var application, version int
	if err := database.QueryRow("PRAGMA application_id").Scan(&application); err != nil {
		return err
	}
	if err := database.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if application != ApplicationID || version != Version {
		return fmt.Errorf("foreign application identity or schema version")
	}
	if err := validateMigrationVersion(context.Background(), database, Version); err != nil {
		return err
	}
	if err := validateNodeKey(database, state.key); err != nil {
		return err
	}
	// The schema carries no triggers; any present one is foreign tampering.
	var triggers int
	if err := database.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type='trigger'").Scan(&triggers); err != nil || triggers != 0 {
		return fmt.Errorf("foreign trigger present in store schema: %d: %v", triggers, err)
	}
	invalid, err := HasForeignKeyViolations(context.Background(), database)
	if err != nil {
		return err
	}
	if invalid {
		return fmt.Errorf("dangling resource or operation reference")
	}
	if err := state.validation.Publications(context.Background(), database); err != nil {
		return err
	}
	return state.validateJournal(database)
}

func (state *State) Close() error {
	var result error
	if state.db != nil {
		result = state.db.Close()
	}
	if state.lock != nil {
		// Close alone can leave the open-file-description lock held by a
		// concurrent fork until that child execs, even with CLOEXEC. The
		// database and workers are already closed before releasing ownership.
		unlockErr := unix.Flock(int(state.lock.Fd()), unix.LOCK_UN)
		result = errors.Join(result, unlockErr, state.lock.Close())
		state.lock = nil
	}
	return result
}
