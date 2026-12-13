package sqlite_test

import (
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/sqlite"
	"github.com/woxQAQ/silo/internal/store/storetest"
)

func TestSQLiteTransactionalDBContract(t *testing.T) {
	storetest.RunTransactionalDBContract(t, func(t *testing.T) store.TransactionalDB {
		t.Helper()
		st, err := sqlite.Open(filepath.Join(t.TempDir(), "state"), true)
		if err != nil {
			t.Fatalf("sqlite.Open: %v", err)
		}
		t.Cleanup(func() {
			_ = st.Close()
		})
		return st.Handle().Database
	})
}
