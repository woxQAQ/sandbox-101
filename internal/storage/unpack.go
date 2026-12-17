package storage

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"runtime"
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
	ExpectedDigest    string          `json:"expected_digest,omitempty"`
	MaxArchiveBytes   int64           `json:"max_archive_bytes"`
	MaxExtractedBytes int64           `json:"max_extracted_bytes"`
	MaxEntries        int             `json:"max_entries"`
}

// Validate checks source kind and positive extraction bounds.
func (r UnpackRequest) Validate() error {
	if !r.Kind.Valid() || (r.ExpectedDigest != "" && !digestOK(r.ExpectedDigest)) {
		return errors.New("invalid image source")
	}
	if r.MaxArchiveBytes <= 0 || r.MaxExtractedBytes <= 0 || r.MaxEntries <= 0 {
		return errors.New("invalid unpack bounds")
	}
	if r.MaxArchiveBytes == math.MaxInt64 || r.MaxExtractedBytes == math.MaxInt64 {
		return errors.New("unpack bound overflow")
	}
	return nil
}

// UnpackLayerOutput describes one EROFS layer built inside StagingDir.
type UnpackLayerOutput struct {
	DiffID   string `json:"diff_id"`
	TempPath string `json:"temp_path"`
}

// UnpackResponse is the JSON result written by the isolated unpack worker to
// stdout.
type UnpackResponse struct {
	Digest       string              `json:"digest,omitempty"`
	Arch         string              `json:"arch,omitempty"`
	DefaultGuest types.GuestConfig   `json:"default_guest"`
	Layers       []UnpackLayerOutput `json:"layers,omitempty"`
	Error        *types.APIError     `json:"error,omitempty"`
}

// MaybeRunUnpackWorker checks whether args begins with UnpackWorkerFlag.
// When true, it executes the isolated unpack worker protocol over stdin/stdout
// and reports handled=true with the subprocess exit code.
func MaybeRunUnpackWorker(args []string, stdin io.Reader, stdout, stderr io.Writer) (handled bool, exitCode int) {
	if len(args) == 0 || args[0] != UnpackWorkerFlag {
		return false, 0
	}
	// Descriptors 3 and 4 are the private output directory and read-only OCI input.
	runtime.LockOSThread()
	var req UnpackRequest
	if err := json.NewDecoder(io.LimitReader(stdin, 4096)).Decode(&req); err != nil {
		return true, 2
	}
	if err := confine(req.Kind); err != nil {
		return true, 3
	}
	out, err := RunUnpackWorker(context.Background(), req)
	if err != nil {
		failure := types.NewError(types.ErrCodeInvalidInput, "unpack", "invalid OCI image", err).Public("")
		out = UnpackResponse{
			Error: &failure,
		}
	}
	if err := json.NewEncoder(stdout).Encode(out); err != nil {
		return true, 4
	}
	return true, 0
}

// RunUnpackWorker consumes only the inherited input and scratch descriptors.
func RunUnpackWorker(ctx context.Context, req UnpackRequest) (UnpackResponse, error) {
	if err := req.Validate(); err != nil {
		return UnpackResponse{}, err
	}
	source := os.NewFile(4, "oci")
	defer func() {
		_ = source.Close()
	}()
	u := unpacker{
		ctx:        ctx,
		source:     source,
		req:        req,
		entries:    req.MaxEntries,
		compressed: req.MaxArchiveBytes,
		expanded:   req.MaxExtractedBytes,
	}
	return u.build()
}

func (c *UnpackConfig) defaults() error {
	if c.MaxArchiveBytes == 0 {
		c.MaxArchiveBytes = DefaultMaxArchiveBytes
	}
	if c.MaxExtractedBytes == 0 {
		c.MaxExtractedBytes = DefaultMaxExtractedBytes
	}
	if c.MaxEntries == 0 {
		c.MaxEntries = DefaultMaxEntries
	}
	if c.Timeout == 0 {
		c.Timeout = DefaultUnpackTimeout
	}
	if c.BinaryPath == "" {
		c.BinaryPath = "/proc/self/exe"
	}
	if c.Timeout < 0 || (c.UID == nil) != (c.GID == nil) {
		return errors.New("invalid unpack configuration")
	}
	if os.Geteuid() == 0 && c.UID == nil {
		uid, gid := uint32(65534), uint32(65534)
		c.UID = &uid
		c.GID = &gid
	}
	if c.UID != nil && (*c.UID == 0 || *c.GID == 0) {
		return errors.New("unpack requires an unprivileged identity")
	}
	return nil
}
