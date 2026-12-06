package storage

import (
	"encoding/hex"
	"strings"
)

// ValidResourceID checks the canonical "<prefix><32-hex>" identifier syntax.
func ValidResourceID(id, prefix string) bool {
	if !strings.HasPrefix(id, prefix) || len(id) != len(prefix)+32 {
		return false
	}
	_, err := hex.DecodeString(id[len(prefix):])
	return err == nil
}
