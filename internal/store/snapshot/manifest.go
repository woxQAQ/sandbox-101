// Package snapshot stores immutable VM captures and tracks in-process readers.
package snapshot

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"time"

	"github.com/woxQAQ/silo/internal/fsx"
	"github.com/woxQAQ/silo/types"
)

// GuestFeatureWorkloadFreezer marks snapshots captured with the guest cgroup v2
// workload freezer barrier active before VMM pause.
const GuestFeatureWorkloadFreezer = "workload_freezer"

// Manifest records the immutable disk/RAM files, shape, image digest,
// and host compatibility of a captured VM.
type Manifest struct {
	ID            string                  `json:"id"`
	TenantID      string                  `json:"tenant_id"`
	Image         string                  `json:"image"`
	Shape         types.Shape             `json:"shape"`
	Compatibility string                  `json:"compatibility"`
	GuestFeatures []string                `json:"guest_features,omitempty"`
	Directory     fsx.FileIdentity        `json:"directory"`
	Files         map[string]string       `json:"files"`
	FileStats     map[string]fsx.FileStat `json:"file_stats"`
	CreatedAt     time.Time               `json:"created_at"`
}

// HasGuestFeature reports whether m records feature in GuestFeatures.
func (m Manifest) HasGuestFeature(feature string) bool {
	return slices.Contains(m.GuestFeatures, feature)
}

// NewID generates a snap-* identifier for a physical capture.
func NewID() string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		panic(err)
	}
	return "snap-" + hex.EncodeToString(raw[:])
}

// HashManifest returns the lowercase hex SHA-256 digest of serialized manifest bytes.
func HashManifest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
