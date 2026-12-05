package application

import (
	"context"

	"github.com/woxQAQ/haven/internal/store"
)

func OpenStore(directory string, initialize bool) (*store.State, error) {
	return store.Open(directory, initialize, StoreValidation())
}

func BackupState(ctx context.Context, directory, destination string) (store.BackupPoint, error) {
	return store.BackupState(ctx, directory, destination, StoreValidation())
}

func RestoreBackup(ctx context.Context, destination, source string) (store.BackupPoint, error) {
	return store.RestoreBackup(ctx, destination, source, StoreValidation())
}

func AcknowledgeRecovery(ctx context.Context, directory, note string) error {
	return store.AcknowledgeRecovery(ctx, directory, note)
}
