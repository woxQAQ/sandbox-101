package store

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/woxQAQ/haven/credentials"
)

// DBTX is the connection used by domain queries. A workflow passes its existing
// transaction to every participant; repositories never open another transaction.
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

// RequireOne preserves conditional responsibility writes, including triggers
// that ignore a write without returning an SQL error.
func RequireOne(count int64, err error) error {
	if err != nil {
		return err
	}
	if count != 1 {
		return fmt.Errorf("required responsibility write affected %d rows", count)
	}
	return nil
}

// TransactionalDB supports domain queries and opens transactions shared by their participants.
type TransactionalDB interface {
	DBTX

	// BeginTx opens a transaction with the requested isolation and access mode.
	BeginTx(ctx context.Context, options *sql.TxOptions) (*sql.Tx, error)
}

// WithReadTx requests a new transaction with ReadOnly set and returns the result of read.
// The callback leaves the transaction open for WithReadTx to roll back.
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

// Handle borrows the open store for domain services. State owns its lifetime.
type Handle struct {
	Database       TransactionalDB
	Directory      string
	ManualRecovery bool
	Credentials    *credentials.Store
}

func (state *State) Handle() Handle {
	return Handle{
		Database:       state.Database(),
		Directory:      state.Directory(),
		ManualRecovery: state.ManualRecovery(),
		Credentials:    state.credentials,
	}
}
