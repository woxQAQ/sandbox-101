package storage

import (
	"context"
	"io"
	"time"

	"github.com/woxQAQ/silo/types"
)

// UnpackWorkerFlag triggers self-reexec into the isolated unprivileged OCI
// archive unpack and EROFS build worker subprocess.
const UnpackWorkerFlag = "--internal-unpack-worker"

// UnpackConfig defines privilege drop and resource bounds for the isolated
// unpack worker subprocess.
type UnpackConfig struct {
	BinaryPath        string
	UID               *uint32
	GID               *uint32
	MaxArchiveBytes   int64
	MaxExtractedBytes int64
	MaxEntries        int
	Timeout           time.Duration
}

// UnpackRequest is the JSON request delivered to the isolated unpack worker
// over stdin.
type UnpackRequest struct {
	Kind              ImageSourceKind `json:"kind"`
	SourcePath        string          `json:"source_path"`
	ExpectedDigest    string          `json:"expected_digest,omitempty"`
	StagingDir        string          `json:"staging_dir"`
	ExistingLayers    []string        `json:"existing_layers,omitempty"`
	MaxArchiveBytes   int64           `json:"max_archive_bytes"`
	MaxExtractedBytes int64           `json:"max_extracted_bytes"`
	MaxEntries        int             `json:"max_entries"`
}

// Validate checks request paths, source kind, and positive extraction bounds.
func (r UnpackRequest) Validate() error {
	panic("unimplemented")
}

// UnpackLayerOutput describes one EROFS layer built inside StagingDir.
type UnpackLayerOutput struct {
	DiffID    string `json:"diff_id"`
	TempPath  string `json:"temp_path"`
	SizeBytes uint64 `json:"size_bytes"`
}

// UnpackResponse is the JSON result written by the isolated unpack worker to
// stdout.
type UnpackResponse struct {
	Digest        string              `json:"digest,omitempty"`
	Arch          string              `json:"arch,omitempty"`
	DefaultGuest  types.GuestConfig   `json:"default_guest"`
	RootEROFSPath string              `json:"root_erofs_path,omitempty"`
	KernelPath    string              `json:"kernel_path,omitempty"`
	InitramfsPath string              `json:"initramfs_path,omitempty"`
	Layers        []UnpackLayerOutput `json:"layers,omitempty"`
	Error         *types.APIError     `json:"error,omitempty"`
}

// MaybeRunUnpackWorker checks whether args begins with UnpackWorkerFlag.
// When true, it executes the isolated unpack worker protocol over stdin/stdout
// and reports handled=true with the subprocess exit code.
func MaybeRunUnpackWorker(args []string, stdin io.Reader, stdout, stderr io.Writer) (handled bool, exitCode int) {
	if len(args) == 0 || args[0] != UnpackWorkerFlag {
		return false, 0
	}
	panic("unimplemented")
}

// RunUnpackWorker validates and materializes an untrusted OCI layout or tar
// archive inside req.StagingDir, rejecting digest mismatches, path traversal,
// out-of-tree symlinks/hardlinks, illegal device nodes, and decompression bombs.
func RunUnpackWorker(ctx context.Context, req UnpackRequest) (UnpackResponse, error) {
	panic("unimplemented")
}
