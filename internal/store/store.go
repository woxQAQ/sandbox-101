// Package store defines Silo's persistence interfaces, serialized write
// transaction helpers ([WithWriteTx]/[WithWriteTxIf]), and JSON column codecs.
// Mutating [Handle.Database] outside [WithWriteTx] fails with
// [ErrWriteTxRequired]; the SQLite adapter lives in internal/store/sqlite.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/woxQAQ/silo/internal/store/credential"
	"github.com/woxQAQ/silo/internal/store/snapshot"
)

// Store-level recovery, ownership, and write-serialization sentinel errors.
var (
	ErrRecovery        = errors.New("silo store requires recovery")
	ErrConflict        = errors.New("silo store already owned or initialized")
	ErrWriteTxRequired = errors.New("write operation requires store.WithWriteTx")
)

// DBTX is the connection used by domain queries.
type DBTX interface {
	// PrepareContext prepares a SQL statement on the current connection or transaction.
	PrepareContext(ctx context.Context, query string) (*sql.Stmt, error)
	// ExecContext executes a statement and returns its affected-row result.
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	// QueryContext opens a result set in the caller's database scope.
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	// QueryRowContext returns a single-row result whose error is reported by Scan.
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// RequireOne enforces conditional writes that expect exactly one row affected.
func RequireOne(count int64, err error) error {
	if err != nil {
		return err
	}
	if count != 1 {
		return fmt.Errorf("expected 1 row affected, got %d", count)
	}
	return nil
}

// TransactionalDB supports domain queries and opens transactions shared by their participants.
type TransactionalDB interface {
	DBTX

	// BeginTx opens a transaction with the requested isolation and access mode.
	BeginTx(ctx context.Context, options *sql.TxOptions) (*sql.Tx, error)
}

// Handle borrows the open store for domain services. The concrete storage state
// owns its lifetime.
type Handle struct {
	Database    TransactionalDB
	Directory   string
	DataDir     string
	Credentials *credential.Store
	Snapshots   *snapshot.Store
}

// WithReadTx executes read inside a read-only transaction and rolls it back.
func WithReadTx[T any](ctx context.Context, db TransactionalDB, read func(*sql.Tx) (T, error)) (T, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{
		ReadOnly: true,
	})
	if err != nil {
		var zero T
		return zero, err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	return read(tx)
}

type serializedWriter interface {
	WriteTxIf(ctx context.Context, precheck func() error, work func(*sql.Tx) error) error
}

// WithWriteTx executes work inside a serialized read-write transaction.
//
// All mutating SQLite operations across control-plane and dataplane services
// must run inside WithWriteTx or WithWriteTxIf so writes serialize through the
// single writer mutex. Callbacks must stay purely local SQL work without
// blocking host VMM, guest RPC, egress, or long disk I/O.
func WithWriteTx(ctx context.Context, db TransactionalDB, work func(*sql.Tx) error) error {
	return WithWriteTxIf(ctx, db, nil, work)
}

// WithWriteTxIf runs an optional precheck under the database writer mutex before
// opening the transaction, then executes work and commits on nil error.
func WithWriteTxIf(ctx context.Context, db TransactionalDB, precheck func() error, work func(*sql.Tx) error) error {
	if writer, ok := db.(serializedWriter); ok {
		return writer.WriteTxIf(ctx, precheck, work)
	}
	if precheck != nil {
		if err := precheck(); err != nil {
			return err
		}
	}
	tx, err := db.BeginTx(ctx, nil)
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

// HasForeignKeyViolations checks normalized references without modifying state.
func HasForeignKeyViolations(ctx context.Context, database DBTX) (bool, error) {
	rows, err := database.QueryContext(ctx, "PRAGMA foreign_key_check")
	if err != nil {
		return false, err
	}
	invalid := rows.Next()
	return invalid, errors.Join(rows.Err(), rows.Close())
}
