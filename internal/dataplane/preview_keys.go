package dataplane

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/woxQAQ/silo/internal/store/credential"
)

const (
	previewKeyNamespace = "preview"
	previewKeyFileName  = "keys.json"
	previewKeyBytes     = 32
)

// PreviewKeySet holds node-private HMAC signing keys for preview capability
// URLs. Current signs newly minted links while Previous (optional) stays valid
// for verification across one rotation window.
type PreviewKeySet struct {
	Current   []byte
	Previous  []byte
	RotatedAt time.Time
}

type persistedPreviewKeys struct {
	Current   string    `json:"current"`
	Previous  string    `json:"previous,omitempty"`
	RotatedAt time.Time `json:"rotated_at"`
}

// ReadPreviewKeys loads the persisted preview HMAC key set from keyStore. A
// missing key file returns an empty PreviewKeySet; malformed or duplicate key
// material fails closed with credential.ErrRecovery.
func ReadPreviewKeys(keyStore *credential.Store) (PreviewKeySet, error) {
	var out PreviewKeySet
	err := keyStore.WithLock(func(tx *credential.LockedStore) error {
		var readErr error
		out, readErr = readPreviewKeysLocked(tx)
		return readErr
	})
	return out, err
}

func readPreviewKeysLocked(tx *credential.LockedStore) (PreviewKeySet, error) {
	body, err := tx.ReadFile(previewKeyNamespace, previewKeyFileName)
	if errors.Is(err, os.ErrNotExist) {
		return PreviewKeySet{}, nil
	}
	if err != nil {
		return PreviewKeySet{}, err
	}
	var doc persistedPreviewKeys
	if err := json.Unmarshal(body, &doc); err != nil {
		return PreviewKeySet{}, fmt.Errorf("%w: preview keys JSON invalid: %v", credential.ErrRecovery, err)
	}
	current, err := decodePreviewKeyHex(doc.Current, "current")
	if err != nil {
		return PreviewKeySet{}, err
	}
	var previous []byte
	if doc.Previous != "" {
		previous, err = decodePreviewKeyHex(doc.Previous, "previous")
		if err != nil {
			return PreviewKeySet{}, err
		}
		if bytes.Equal(current, previous) {
			return PreviewKeySet{}, fmt.Errorf("%w: preview current and previous keys must differ", credential.ErrRecovery)
		}
	}
	return PreviewKeySet{
		Current:   current,
		Previous:  previous,
		RotatedAt: doc.RotatedAt,
	}, nil
}

// EnsurePreviewKeys loads the persisted preview key set, or exclusively creates
// and persists a fresh 32-byte Current key on first use while holding the
// credential store lock.
func EnsurePreviewKeys(keyStore *credential.Store) (PreviewKeySet, error) {
	var out PreviewKeySet
	err := keyStore.WithLock(func(tx *credential.LockedStore) error {
		keys, err := readPreviewKeysLocked(tx)
		if err != nil {
			return err
		}
		if len(keys.Current) > 0 {
			out = keys
			return nil
		}
		current, err := newPreviewKeyBytes()
		if err != nil {
			return err
		}
		created := PreviewKeySet{
			Current:   current,
			RotatedAt: time.Now().UTC(),
		}
		payload, err := marshalPreviewKeys(created)
		if err != nil {
			return err
		}
		if err := tx.CreateFile(previewKeyNamespace, previewKeyFileName, payload); err != nil {
			if errors.Is(err, os.ErrExist) {
				existing, readErr := readPreviewKeysLocked(tx)
				if readErr != nil {
					return readErr
				}
				out = existing
				return nil
			}
			return err
		}
		out = clonePreviewKeySet(created)
		return nil
	})
	return out, err
}

// RotatePreviewKeys generates a fresh 32-byte Current key and demotes the prior
// Current key (if any) to Previous for one overlap window. Calling Rotate twice
// evicts the original key from both slots.
func RotatePreviewKeys(keyStore *credential.Store) (PreviewKeySet, error) {
	var out PreviewKeySet
	err := keyStore.WithLock(func(tx *credential.LockedStore) error {
		existing, err := readPreviewKeysLocked(tx)
		if err != nil {
			return err
		}
		nextCurrent, err := newPreviewKeyBytes()
		if err != nil {
			return err
		}
		if bytes.Equal(nextCurrent, existing.Current) {
			if nextCurrent, err = newPreviewKeyBytes(); err != nil {
				return err
			}
		}
		rotated := PreviewKeySet{
			Current:   nextCurrent,
			Previous:  slices.Clone(existing.Current),
			RotatedAt: time.Now().UTC(),
		}
		payload, err := marshalPreviewKeys(rotated)
		if err != nil {
			return err
		}
		if err := tx.WriteFile(previewKeyNamespace, previewKeyFileName, payload); err != nil {
			return err
		}
		out = clonePreviewKeySet(rotated)
		return nil
	})
	return out, err
}

func marshalPreviewKeys(keys PreviewKeySet) ([]byte, error) {
	doc := persistedPreviewKeys{
		Current:   hex.EncodeToString(keys.Current),
		RotatedAt: keys.RotatedAt.UTC(),
	}
	if len(keys.Previous) > 0 {
		doc.Previous = hex.EncodeToString(keys.Previous)
	}
	return json.Marshal(doc)
}

func newPreviewKeyBytes() ([]byte, error) {
	key := make([]byte, previewKeyBytes)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	return key, nil
}

func decodePreviewKeyHex(raw, field string) ([]byte, error) {
	decoded, err := hex.DecodeString(raw)
	if err != nil || len(decoded) != previewKeyBytes {
		return nil, fmt.Errorf("%w: preview %s key must be %d hex-encoded bytes", credential.ErrRecovery, field, previewKeyBytes)
	}
	return decoded, nil
}

func clonePreviewKeySet(keys PreviewKeySet) PreviewKeySet {
	return PreviewKeySet{
		Current:   slices.Clone(keys.Current),
		Previous:  slices.Clone(keys.Previous),
		RotatedAt: keys.RotatedAt,
	}
}
