package application

import (
	"errors"
	"time"

	"github.com/woxQAQ/silo/internal/dataplane"
	"github.com/woxQAQ/silo/internal/store"
)

// PreviewKeyRotation reports the result of rotating the node's preview URL
// HMAC signing key in <stateDir>/credentials/preview/keys.json.
type PreviewKeyRotation struct {
	RotatedAt           time.Time `json:"rotated_at"`
	PreviousKeyRetained bool      `json:"previous_key_retained"`
}

// RotatePreviewKeys generates a fresh preview signing key under writer.lock
// and retains the prior key (when present) for one overlap window so existing
// preview URLs keep validating across daemon restart. Running rotation twice
// evicts the original key from both slots.
func RotatePreviewKeys(stateDir string) (PreviewKeyRotation, error) {
	state, err := store.Open(stateDir, false)
	if err != nil {
		return PreviewKeyRotation{}, err
	}
	keys, rotateErr := dataplane.RotatePreviewKeys(state.Credentials())
	closeErr := state.Close()
	if err := errors.Join(rotateErr, closeErr); err != nil {
		return PreviewKeyRotation{}, err
	}
	return PreviewKeyRotation{
		RotatedAt:           keys.RotatedAt,
		PreviousKeyRetained: len(keys.Previous) > 0,
	}, nil
}
