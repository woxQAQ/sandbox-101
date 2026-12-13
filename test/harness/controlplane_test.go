package harness

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/sqlite"
)

func TestCallerInWriteTxDetectsNestedSameGoroutineOnly(t *testing.T) {
	t.Parallel()
	st, err := sqlite.Open(filepath.Join(t.TempDir(), "state"), true)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	db := st.Handle().Database
	if callerInWriteTx() {
		t.Fatal("callerInWriteTx reported true outside WriteTx")
	}

	nestedCheck := func() bool {
		return callerInWriteTx()
	}

	err = store.WithWriteTx(context.Background(), db, func(*sql.Tx) error {
		if !nestedCheck() {
			t.Error("callerInWriteTx missed nested call on the same goroutine inside WriteTx")
		}
		if st.Database().WriteLockFree() {
			t.Error("WriteLockFree reported true while WriteTx held writeMu")
		}
		otherGoroutine := make(chan bool, 1)
		go func() {
			otherGoroutine <- callerInWriteTx()
		}()
		if <-otherGoroutine {
			t.Error("callerInWriteTx false-positived on a sibling goroutine")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithWriteTx: %v", err)
	}
}
