// Package snapshot owns on-disk storage, manifest sealing/verification, ID
// conventions, and in-process reader pins for Silo snapshots and goldens.
package snapshot

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/woxQAQ/silo/internal/fsutil"
	"github.com/woxQAQ/silo/types"
)

// Kind identifies the semantic category and ID prefix of a stored snapshot.
type Kind string

const (
	// KindGolden is a system-owned warm-pool golden snapshot stored under <dataDir>/goldens/gold-*.
	KindGolden Kind = "gold"
	// KindTemplate is a tenant-built template snapshot stored under <dataDir>/snapshots/tpl-*.
	KindTemplate Kind = "tpl"
	// KindCheckpoint is a published checkpoint or internal sleep/fork snapshot stored under <dataDir>/snapshots/ckpt-*.
	KindCheckpoint Kind = "ckpt"
)

// Kind names are the durable domain labels recorded in snapshots.kind and in
// each manifest; prefixes are the shorter on-disk ID conventions.
const (
	KindNameGolden     = "golden"
	KindNameTemplate   = "template"
	KindNameCheckpoint = "checkpoint"
)

// Valid reports whether kind names a supported snapshot category.
func (k Kind) Valid() bool {
	switch k {
	case KindGolden, KindTemplate, KindCheckpoint:
		return true
	default:
		return false
	}
}

// KindName maps an ID prefix kind to its durable domain label.
func KindName(kind Kind) string {
	switch kind {
	case KindGolden:
		return KindNameGolden
	case KindTemplate:
		return KindNameTemplate
	case KindCheckpoint:
		return KindNameCheckpoint
	default:
		return ""
	}
}

// KindOf resolves the ID prefix convention of id.
func KindOf(id string) (Kind, bool) {
	for _, kind := range []Kind{KindGolden, KindTemplate, KindCheckpoint} {
		if strings.HasPrefix(id, string(kind)+"-") {
			return kind, true
		}
	}
	return "", false
}

// Manifest records the immutable disk/RAM files, shape, image digest,
// and host compatibility of a published golden, template, or checkpoint snapshot.
type Manifest struct {
	Format        int                        `json:"format"`
	ID            string                     `json:"id"`
	Kind          string                     `json:"kind"`
	TenantID      string                     `json:"tenant_id"`
	Image         string                     `json:"image"`
	Shape         types.Shape                `json:"shape"`
	Compatibility string                     `json:"compatibility"`
	Directory     fsutil.FileIdentity        `json:"directory"`
	Files         map[string]string          `json:"files"`
	FileStats     map[string]fsutil.FileStat `json:"file_stats"`
	CreatedAt     time.Time                  `json:"created_at"`
}

// NewID generates a random 128-bit hex identifier prefixed by kind.
func NewID(kind Kind) string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		panic(err)
	}
	return string(kind) + "-" + hex.EncodeToString(raw[:])
}

// IsGoldenID reports whether id uses the system golden prefix ("gold-").
func IsGoldenID(id string) bool {
	return strings.HasPrefix(id, string(KindGolden)+"-")
}

// IsTemplateID reports whether id uses the tenant template prefix ("tpl-").
func IsTemplateID(id string) bool {
	return strings.HasPrefix(id, string(KindTemplate)+"-")
}

// IsCheckpointID reports whether id uses the checkpoint prefix ("ckpt-").
func IsCheckpointID(id string) bool {
	return strings.HasPrefix(id, string(KindCheckpoint)+"-")
}

// PoolKey formats the canonical unique key for a (imageDigest, shape) warm-pool golden.
func PoolKey(imageDigest string, shape types.Shape) string {
	return fmt.Sprintf("%s/%dx%dx%d", imageDigest, shape.VCPUs, shape.MemoryMiB, shape.DiskMiB)
}

// ParentDir returns the on-disk parent directory under dataDir for id:
// <dataDir>/goldens for gold-* IDs, and <dataDir>/snapshots for tpl-*/ckpt-* IDs.
func ParentDir(dataDir, id string) string {
	if IsGoldenID(id) {
		return filepath.Join(dataDir, "goldens")
	}
	return filepath.Join(dataDir, "snapshots")
}

// Dir resolves the canonical on-disk directory under dataDir for id.
func Dir(dataDir, id string) string {
	return filepath.Join(ParentDir(dataDir, id), id)
}

// HashManifest returns the lowercase hex SHA-256 digest of serialized manifest bytes.
func HashManifest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
