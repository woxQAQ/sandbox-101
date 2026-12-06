package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/woxQAQ/haven/internal/fsutil"
	"github.com/woxQAQ/haven/internal/store/internal/dbgen"
)

func receiptHash(intent fsutil.DeletionIntent) (string, error) {
	payload, err := json.Marshal(intent)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(payload)), nil
}

// RecordDeletionReceipt binds the tree observed before removal to the operation step in the caller's transaction.
func RecordDeletionReceipt(ctx context.Context, tx *sql.Tx, operationID, stepKey string, intent fsutil.DeletionIntent) error {
	hash, err := receiptHash(intent)
	if err != nil {
		return err
	}
	return RequireOne(dbgen.New(tx).RecordDeletionClaim(ctx, dbgen.RecordDeletionClaimParams{
		Path:        intent.Path,
		OperationID: operationID,
		StepKey:     stepKey,
		ReceiptHash: hash,
		Receipt:     marshalDoc(intent),
	}))
}

// LoadDeletionReceipt reads the complete tree in one SQLite snapshot and verifies it against the preparation digest.
func LoadDeletionReceipt(ctx context.Context, db TransactionalDB, operationID, stepKey, path string) (fsutil.DeletionIntent, error) {
	return WithReadTx(ctx, db, func(tx *sql.Tx) (fsutil.DeletionIntent, error) {
		return LoadDeletionReceiptInTx(ctx, tx, operationID, stepKey, path)
	})
}

func LoadDeletionReceiptInTx(ctx context.Context, tx *sql.Tx, operationID, stepKey, path string) (fsutil.DeletionIntent, error) {
	var intent fsutil.DeletionIntent
	hash, err := dbgen.New(tx).LiveDeletionHash(ctx, dbgen.LiveDeletionHashParams{
		Path:        path,
		OperationID: operationID,
		StepKey:     stepKey,
	})
	if err != nil {
		return intent, err
	}
	intent, err = LoadDeletionHistoryInTx(ctx, tx, operationID, stepKey, path)
	if err != nil {
		return intent, err
	}
	observed, err := receiptHash(intent)
	if err != nil {
		return intent, err
	}
	if observed != hash {
		return intent, fmt.Errorf("deletion claim differs from original observation")
	}
	return intent, nil
}

// LoadDeletionHistoryInTx reconstructs the original observation independently of the current path claim.
func LoadDeletionHistoryInTx(ctx context.Context, tx *sql.Tx, operationID, stepKey, path string) (fsutil.DeletionIntent, error) {
	row, err := dbgen.New(tx).ReadDeletionReceipt(ctx, dbgen.ReadDeletionReceiptParams{
		Path:        path,
		OperationID: operationID,
		StepKey:     stepKey,
	})
	if err != nil {
		return fsutil.DeletionIntent{}, err
	}
	intent, present, err := UnmarshalDoc[fsutil.DeletionIntent](row.Receipt)
	if err != nil {
		return fsutil.DeletionIntent{}, err
	}
	if !present {
		return fsutil.DeletionIntent{}, sql.ErrNoRows
	}
	hash, err := receiptHash(intent)
	if err != nil {
		return fsutil.DeletionIntent{}, err
	}
	if hash != row.ReceiptHash {
		return fsutil.DeletionIntent{}, fmt.Errorf("deletion receipt node set changed")
	}
	return intent, nil
}

// RetireDeletionReceipt releases the exact verified tree in the same transaction as its physical charge.
func RetireDeletionReceipt(ctx context.Context, tx *sql.Tx, operationID, stepKey string, intent fsutil.DeletionIntent) error {
	retained, err := LoadDeletionReceiptInTx(ctx, tx, operationID, stepKey, intent.Path)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(retained, intent) {
		return fmt.Errorf("deletion receipt changed before retirement")
	}
	hash, err := receiptHash(intent)
	if err != nil {
		return err
	}
	return RequireOne(dbgen.New(tx).SettleMatchingReceipt(ctx, dbgen.SettleMatchingReceiptParams{
		Path:        intent.Path,
		OperationID: operationID,
		StepKey:     stepKey,
		ReceiptHash: hash,
	}))
}
