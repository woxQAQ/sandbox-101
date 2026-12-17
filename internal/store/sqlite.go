package store

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"math"
	"net/url"
	"path/filepath"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"github.com/woxQAQ/silo/types"
)

//go:embed migrations/000001_baseline.up.sql
var baseline string

func openPool(ctx context.Context, cfg Config, readOnly bool) (*sql.DB, error) {
	if cfg.Path == "" || cfg.Path == ":memory:" || cfg.ReadPoolSize < 1 {
		return nil, invalid("store.config")
	}
	ms := cfg.BusyTimeout.Milliseconds()
	if ms < 1 || ms > math.MaxInt32 {
		return nil, invalid("store.busy_timeout")
	}
	path, err := filepath.Abs(cfg.Path)
	if err != nil {
		return nil, err
	}
	// Per-connection settings must survive database/sql replacing a connection.
	params := url.Values{}
	params.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", ms))
	params.Add("_pragma", "foreign_keys(ON)")
	size := 1
	if readOnly {
		size = cfg.ReadPoolSize
		params.Set("mode", "ro")
		params.Add("_pragma", "query_only(ON)")
	} else {
		params.Set("_txlock", "immediate")
		params.Add("_pragma", "synchronous(FULL)")
	}
	uri := url.URL{
		Scheme:   "file",
		Path:     path,
		RawQuery: params.Encode(),
	}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(size)
	db.SetMaxIdleConns(size)
	if err := db.PingContext(ctx); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}

func migrate(ctx context.Context, db *sql.DB) error {
	var mode string
	if err := db.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&mode); err != nil {
		return err
	}
	if mode != "wal" {
		return errors.New("SQLite WAL unavailable")
	}
	return runTx(ctx, db, false, func(tx *sql.Tx) error {
		var version int
		if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
			return err
		}
		switch version {
		case 0:
			if _, err := tx.ExecContext(ctx, baseline); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, "PRAGMA user_version=1")
			return err
		case 1:
			return nil
		default:
			return types.NewError(types.ErrCodeIncompatible, "store.migrate", "", nil)
		}
	})
}

func runTx(ctx context.Context, db *sql.DB, readOnly bool, fn func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{
		ReadOnly: readOnly,
	})
	if err != nil {
		return dbError(err)
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if err := fn(tx); err != nil {
		return err
	}
	return dbError(tx.Commit())
}

func invalid(op string) error {
	return types.NewError(types.ErrCodeInvalidInput, op, "", nil)
}

func conflict(op string) error {
	return types.NewError(types.ErrCodeConflict, op, "", nil)
}

func dbError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return types.NewError(types.ErrCodeNotFound, "store.lookup", "", err)
	}
	if e, ok := errors.AsType[*sqlite.Error](err); ok {
		switch e.Code() & 0xff {
		case sqlite3.SQLITE_CONSTRAINT:
			return types.NewError(types.ErrCodeConflict, "store.constraint", "", err)
		case sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED:
			return types.NewError(types.ErrCodeUnavailable, "store.lock", "", err)
		}
	}
	return err
}

func changed(n int64, err error) error {
	if err != nil {
		return dbError(err)
	}
	if n != 1 {
		return conflict("store.update")
	}
	return nil
}
