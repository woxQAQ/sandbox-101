// Package store owns the SQLite schema and persistence infrastructure.
package store

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"

	"github.com/pressly/goose/v3/database"
)

const (
	// Stage 030 advances the unpublished development baseline toward the
	// target persistence boundaries: stores without this layout require
	// manual recovery. 3 is the checkpoint-as-published-snapshot layout; 4
	// removes the template registry and keys warm supply by snapshot; 5 removes
	// the persisted warm pool table in favor of warm references; 6 moves cleanup
	// responsibility onto the owning operation step; 7 removes the generic resource
	// reference registry, deriving holders from business rows and typed step columns;
	// 8 removes the generic quota dependency registry, so every cost holder is
	// derived from the business row or operation step that owns it; 9 removes the
	// host capacity reservation table, so node admission derives its conservative
	// budget from live VMs, retained generations, publications, image rows and the
	// unfinished steps that still owe a peak.
	Version        = 9
	ApplicationID  = 0x4841564e
	migrationTable = "goose_db_version"
)

//go:embed migrations/000000_baseline.up.sql
var baselineSQL string

// Migrate installs the development baseline under the caller's writer lock.
// The application ID distinguishes initialized stores from empty SQLite files,
// both of which have user_version zero.
func Migrate(ctx context.Context, db *sql.DB, initialize func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	var current, application int
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&current); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, "PRAGMA application_id").Scan(&application); err != nil {
		return err
	}
	switch {
	case application == 0 && current == 0:
		// An empty database enters initialization below.
	case application == ApplicationID && current == Version:
		return validateMigrationVersion(ctx, tx, Version)
	default:
		// A v0 development store predates the target layout and requires
		// manual recovery; the baseline is no longer migrated in place.
		return fmt.Errorf("unsupported store migration origin: application=%d version=%d", application, current)
	}
	var objects int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*'").Scan(&objects); err != nil {
		return err
	}
	if objects != 0 {
		return errors.New("store baseline requires an empty database")
	}
	if _, err := tx.ExecContext(ctx, baselineSQL); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA application_id=%d", ApplicationID)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version=%d", Version)); err != nil {
		return err
	}
	journal, err := database.NewStore(database.DialectSQLite3, migrationTable)
	if err != nil {
		return err
	}
	if err := journal.CreateVersionTable(ctx, tx); err != nil {
		return err
	}
	if err := journal.Insert(ctx, tx, database.InsertRequest{
		Version: Version,
	}); err != nil {
		return err
	}
	if initialize != nil {
		if err := initialize(tx); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func validateMigrationVersion(ctx context.Context, query DBTX, expected int64) error {
	journal, err := database.NewStore(database.DialectSQLite3, migrationTable)
	if err != nil {
		return err
	}
	version, err := journal.GetLatestVersion(ctx, query)
	if err != nil {
		return fmt.Errorf("read goose migration history: %w", err)
	}
	if version != expected {
		return fmt.Errorf("goose migration version %d differs from store version %d", version, expected)
	}
	return nil
}
