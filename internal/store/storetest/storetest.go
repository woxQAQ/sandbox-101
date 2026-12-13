// Package storetest provides reusable contract conformance tests for
// implementations of internal/store.TransactionalDB.
package storetest

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/store"
)

// RunTransactionalDBContract verifies store.TransactionalDB invariants:
//   - WithWriteTx commits on nil error and rolls back on error.
//   - WithWriteTxIf aborts before executing work when precheck fails.
//   - WithWriteTx serializes concurrent writers without overlap.
//   - WithReadTx observes committed state without mutating it.
//   - RequireOne enforces single-row mutations.
func RunTransactionalDBContract(t *testing.T, newDB func(t *testing.T) store.TransactionalDB) {
	t.Helper()

	t.Run("write_tx_commit_and_rollback", func(t *testing.T) {
		ctx := context.Background()
		db := newDB(t)

		if err := store.WithWriteTx(ctx, db, func(tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS _storetest_kv (k TEXT PRIMARY KEY, v TEXT NOT NULL)`); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, `INSERT INTO _storetest_kv (k, v) VALUES ('k1', 'v1')`)
			return err
		}); err != nil {
			t.Fatalf("WithWriteTx commit: %v", err)
		}

		sentinel := errors.New("abort tx")
		err := store.WithWriteTx(ctx, db, func(tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, `DELETE FROM _storetest_kv WHERE k = 'k1'`); err != nil {
				return err
			}
			return sentinel
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("WithWriteTx rollback err = %v, want %v", err, sentinel)
		}

		count, err := store.WithReadTx(ctx, db, func(tx *sql.Tx) (int, error) {
			var n int
			err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM _storetest_kv WHERE k = 'k1'`).Scan(&n)
			return n, err
		})
		if err != nil {
			t.Fatalf("WithReadTx: %v", err)
		}
		if count != 1 {
			t.Fatalf("expected committed row to survive rollback, count = %d", count)
		}
	})

	t.Run("write_tx_if_precheck_blocks_work", func(t *testing.T) {
		ctx := context.Background()
		db := newDB(t)
		called := false
		sentinel := errors.New("precheck failed")
		err := store.WithWriteTxIf(ctx, db, func() error {
			return sentinel
		}, func(*sql.Tx) error {
			called = true
			return nil
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("WithWriteTxIf err = %v, want %v", err, sentinel)
		}
		if called {
			t.Fatal("work was called despite failing precheck")
		}
	})

	t.Run("write_tx_serializes_concurrent_writers", func(t *testing.T) {
		ctx := context.Background()
		db := newDB(t)
		var active atomic.Int32
		var overlap atomic.Bool
		var wg sync.WaitGroup
		for range 6 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = store.WithWriteTx(ctx, db, func(*sql.Tx) error {
					if active.Add(1) > 1 {
						overlap.Store(true)
					}
					time.Sleep(5 * time.Millisecond)
					active.Add(-1)
					return nil
				})
			}()
		}
		wg.Wait()
		if overlap.Load() {
			t.Fatal("concurrent WithWriteTx calls overlapped")
		}
	})

	t.Run("require_one", func(t *testing.T) {
		if err := store.RequireOne(1, nil); err != nil {
			t.Fatalf("RequireOne(1, nil) = %v", err)
		}
		if err := store.RequireOne(0, nil); err == nil {
			t.Fatal("RequireOne(0, nil) should fail")
		}
		if err := store.RequireOne(2, nil); err == nil {
			t.Fatal("RequireOne(2, nil) should fail")
		}
	})
}
