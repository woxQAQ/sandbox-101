// Package migration embeds Silo's SQLite baseline schema and verifies
// application_id (0x53494c4f) and user_version (0) before opening a store.
package migration

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
)

const (
	// schemaVersion stays zero while schema changes are folded into the baseline.
	schemaVersion = 0
	applicationID = 0x53494c4f
)

//go:embed 000000_baseline.up.sql
var baselineSQL string

// InstallBaseline initializes an empty database with the baseline schema and
// Silo's application_id/user_version identity pragmas in one transaction.
func InstallBaseline(ctx context.Context, db *sql.DB) error {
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
	if application != 0 || current != 0 {
		return fmt.Errorf("migration baseline requires an uninitialized database: application=%#x version=%d", application, current)
	}
	var objects int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*'").Scan(&objects); err != nil {
		return err
	}
	if objects != 0 {
		return errors.New("migration baseline requires an empty database")
	}
	if _, err := tx.ExecContext(ctx, baselineSQL); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA application_id=%d", applicationID)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version=%d", schemaVersion)); err != nil {
		return err
	}
	return tx.Commit()
}

// VerifyIdentity confirms an existing database belongs to Silo and matches the
// expected schema version without scanning business rows.
func VerifyIdentity(ctx context.Context, db *sql.DB) error {
	var application, version int
	if err := db.QueryRowContext(ctx, "PRAGMA application_id").Scan(&application); err != nil {
		return err
	}
	if err := db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if application != applicationID {
		return fmt.Errorf("foreign application identity: %#x", application)
	}
	if version != schemaVersion {
		return fmt.Errorf("unsupported schema version: %d (want %d)", version, schemaVersion)
	}
	return nil
}
