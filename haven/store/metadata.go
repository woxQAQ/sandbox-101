package store

import (
	"context"
	"fmt"

	"github.com/woxQAQ/haven/store/internal/dbgen"
)

func validateNodeKey(database DBTX, key []byte) error {
	actual, err := dbgen.New(database).GetNodeKeyFingerprint(context.Background())
	if err != nil {
		return err
	}
	if actual != keyHash(key) {
		return fmt.Errorf("node key differs from database fingerprint")
	}
	return nil
}
