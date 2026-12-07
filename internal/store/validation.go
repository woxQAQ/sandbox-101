package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/woxQAQ/silo/internal/store/credential"
)

// QuickCheck runs SQLite's quick_check integrity check and foreign_key_check
// for explicit offline diagnostics (`silo --mode doctor`).
func (state *State) QuickCheck(ctx context.Context) error {
	var integrity string
	if err := state.db.db.QueryRowContext(ctx, "PRAGMA quick_check").Scan(&integrity); err != nil || integrity != "ok" {
		return fmt.Errorf("integrity check failed: %v (%s)", err, integrity)
	}
	invalid, err := HasForeignKeyViolations(ctx, state.db.db)
	if err != nil {
		return err
	}
	if invalid {
		return errors.New("foreign key violations found")
	}
	return nil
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

func (state *State) Database() *Database {
	return state.db
}

func (state *State) Directory() string {
	return state.directory
}

// Credentials exposes the private credential store rooted in this state.
func (state *State) Credentials() *credential.Store {
	return state.credentials
}
