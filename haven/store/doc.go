package store

import (
	"encoding/json"
	"fmt"
)

// marshalDoc encodes a durable document for a BLOB column. Documents contain
// only marshalable fields, so an encoding failure is a programmer error.
func marshalDoc(value any) []byte {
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
