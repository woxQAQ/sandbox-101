package store

import (
	"context"
	"database/sql"
	"errors"
	"sync"
)

// Database reuses fixed read statements within this writer's lifetime and
// serializes all SQLite write transactions through its private writer mutex.
// The statement bound excludes request-dependent SQL growth; transactions retain
// their own connection and statement lifetime.
type Database struct {
	db *sql.DB

	writeMu    sync.Mutex
	mu         sync.Mutex
	statements map[string]*sql.Stmt
	closed     bool
}

const maxReadStatements = 256

// WriteTx executes work inside a serialized read-write SQLite transaction.
func (database *Database) WriteTx(ctx context.Context, work func(*sql.Tx) error) error {
	return database.WriteTxIf(ctx, nil, work)
}

// WriteTxIf acquires the single writer mutex, runs an optional precheck before
// opening the transaction (so closed/manual-recovery gates return domain errors
// even after Close), then executes work in a read-write transaction and commits.
func (database *Database) WriteTxIf(ctx context.Context, precheck func() error, work func(*sql.Tx) error) error {
	database.writeMu.Lock()
	defer database.writeMu.Unlock()
	if precheck != nil {
		if err := precheck(); err != nil {
			return err
		}
	}
	tx, err := database.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if err := work(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// WriteLockFree reports whether the database's single writer mutex is currently unheld.
func (database *Database) WriteLockFree() bool {
	if !database.writeMu.TryLock() {
		return false
	}
	database.writeMu.Unlock()
	return true
}

func (database *Database) readStatement(ctx context.Context, query string) *sql.Stmt {
	database.mu.Lock()
	defer database.mu.Unlock()
	if database.closed {
		return nil
	}
	if statement := database.statements[query]; statement != nil {
		return statement
	}
	if len(database.statements) >= maxReadStatements {
		return nil
	}
	statement, err := database.PrepareContext(ctx, query)
	if err != nil {
		return nil
	}
	database.statements[query] = statement
	return statement
}

// BeginTx opens a SQLite transaction. Production writes should prefer WriteTx
// or WriteTxIf so they serialize through Database's single writer mutex.
func (database *Database) BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	return database.db.BeginTx(ctx, opts)
}

func (database *Database) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	return database.db.PrepareContext(ctx, query)
}

func (database *Database) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return database.db.ExecContext(ctx, query, args...)
}

func (database *Database) Exec(query string, args ...any) (sql.Result, error) {
	return database.db.Exec(query, args...)
}

func (database *Database) QueryRow(query string, args ...any) *sql.Row {
	return database.QueryRowContext(context.Background(), query, args...)
}

func (database *Database) Query(query string, args ...any) (*sql.Rows, error) {
	return database.QueryContext(context.Background(), query, args...)
}

// Stats returns a snapshot of the underlying database pool statistics.
func (database *Database) Stats() sql.DBStats {
	return database.db.Stats()
}

func (database *Database) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	if statement := database.readStatement(ctx, query); statement != nil {
		return statement.QueryRowContext(ctx, args...)
	}
	return database.db.QueryRowContext(ctx, query, args...)
}

func (database *Database) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if statement := database.readStatement(ctx, query); statement != nil {
		return statement.QueryContext(ctx, args...)
	}
	return database.db.QueryContext(ctx, query, args...)
}

func (database *Database) Close() error {
	database.writeMu.Lock()
	defer database.writeMu.Unlock()
	database.mu.Lock()
	database.closed = true
	var failures []error
	for _, statement := range database.statements {
		if err := statement.Close(); err != nil {
			failures = append(failures, err)
		}
	}
	database.statements = nil
	database.mu.Unlock()
	return errors.Join(append(failures, database.db.Close())...)
}
