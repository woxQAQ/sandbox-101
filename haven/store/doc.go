package store

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// MarshalDoc encodes a durable document for a BLOB column. Documents contain
// only marshalable fields, so an encoding failure is a programmer error.
func MarshalDoc(value any) []byte {
	body, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return body
}

// UnmarshalDoc decodes one durable document read from a BLOB column. A NULL or
// empty blob reports present=false; a present but undecodable blob is corrupt
// durable state and returns an error rather than a defaulted document.
func UnmarshalDoc[T any](body []byte) (doc T, present bool, err error) {
	if len(body) == 0 {
		return doc, false, nil
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return doc, true, fmt.Errorf("decode durable document: %w", err)
	}
	return doc, true, nil
}

// DigestDoc returns the hex SHA-256 of one encoded document, used to reverify
// frozen intents and step inputs on load.
func DigestDoc(body []byte) string {
	hash := sha256.Sum256(body)
	return hex.EncodeToString(hash[:])
}
