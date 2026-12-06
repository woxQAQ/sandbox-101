// Package store owns the SQLite schema and persistence infrastructure.
package store

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"maps"
	"sync"

	"github.com/pressly/goose/v3/database"
)

const (
	// schemaVersion stays zero while changes are folded into the unpublished baseline.
	schemaVersion  = 0
	applicationID  = 0x4841564e
	migrationTable = "goose_db_version"
)

//go:embed migrations/000000_baseline.up.sql
var baselineSQL string

// migrate installs the development baseline under the caller's writer lock.
// The application ID distinguishes initialized stores from empty SQLite files,
// both of which have user_version zero.
func migrate(ctx context.Context, db *sql.DB, initialize func(*sql.Tx) error) error {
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
	case application == applicationID && current == schemaVersion:
		return validateBaseline(ctx, tx)
	default:
		return fmt.Errorf("unsupported store migration origin: application=%d version=%d", application, current)
	}
	var objects int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*'").Scan(&objects); err != nil {
		return err
	}
	if objects != 0 {
		return errors.New("store baseline requires an empty database")
	}
	if err := installBaseline(ctx, tx); err != nil {
		return err
	}
	if initialize != nil {
		if err := initialize(tx); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func installBaseline(ctx context.Context, db DBTX) error {
	if _, err := db.ExecContext(ctx, baselineSQL); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, fmt.Sprintf("PRAGMA application_id=%d", applicationID)); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version=%d", schemaVersion)); err != nil {
		return err
	}
	journal, err := database.NewStore(database.DialectSQLite3, migrationTable)
	if err != nil {
		return err
	}
	if err := journal.CreateVersionTable(ctx, db); err != nil {
		return err
	}
	if err := journal.Insert(ctx, db, database.InsertRequest{
		Version: schemaVersion,
	}); err != nil {
		return err
	}
	return nil
}

// Read definitions from SQLite so initialization and validation use the same DDL.
// The reference database exists only while building this process-local catalog.
var baselineCatalog = sync.OnceValues(func() (map[string]string, error) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = db.Close()
	}()
	db.SetMaxOpenConns(1)
	if err = installBaseline(context.Background(), db); err != nil {
		return nil, err
	}
	return schemaCatalog(context.Background(), db)
})

func schemaCatalog(ctx context.Context, query DBTX) (map[string]string, error) {
	rows, err := query.QueryContext(ctx, `SELECT type || ' ' || name, sql FROM main.sqlite_schema
		WHERE name NOT GLOB 'sqlite_*'`)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = rows.Close()
	}()
	definitions := make(map[string]string)
	for rows.Next() {
		var name, ddl string
		if err := rows.Scan(&name, &ddl); err != nil {
			return nil, err
		}
		definitions[name] = ddl
	}
	return definitions, rows.Err()
}

func validateBaseline(ctx context.Context, query DBTX) error {
	journal, err := database.NewStore(database.DialectSQLite3, migrationTable)
	if err != nil {
		return err
	}
	want, err := baselineCatalog()
	if err != nil {
		return err
	}
	got, err := schemaCatalog(ctx, query)
	if err != nil {
		return err
	}
	if !maps.Equal(got, want) {
		return errors.New("store schema differs from the development baseline")
	}
	history, err := journal.ListMigrations(ctx, query)
	if err != nil {
		return fmt.Errorf("read goose migration history: %w", err)
	}
	if len(history) != 1 || history[0].Version != schemaVersion || !history[0].IsApplied {
		return errors.New("expected one applied Goose baseline migration")
	}
	return nil
}
