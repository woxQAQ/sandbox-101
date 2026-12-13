//go:build !linux

package sqlite

import (
	"context"
	"database/sql"
)

func openWithDataDir(_, _ string, _ bool) (*State, error) {
	return nil, ErrUnsupported
}

func openReadOnly(_ context.Context, _ string) (*sql.DB, error) {
	return nil, ErrUnsupported
}

func createWriterLock(_ string) error {
	return ErrUnsupported
}

func (state *State) exportDatabase(_ context.Context, _ string) error {
	return ErrUnsupported
}

func (state *State) closeState() error {
	if state.db != nil {
		return state.db.Close()
	}
	return nil
}
