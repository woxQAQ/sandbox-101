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
	BinaryPath         string
	UID                *uint32
	GID                *uint32
	MaxArchiveBytes    int64
	MaxExtractedBytes  int64
	MaxEntries         int
	MaxZstdWindowBytes int
	Timeout            time.Duration
}

// UnpackRequest is the JSON request delivered to the isolated offline unpack
// worker over stdin. Only local layout/archive inputs are permitted; remote
// registry inputs are staged into a local layout first.
type UnpackRequest struct {
	Kind               ImageSourceKind `json:"kind"`
	TargetArch         string          `json:"target_arch,omitempty"`
	ExpectedDigest     string          `json:"expected_digest,omitempty"`
	PreseededLayers    []string        `json:"preseeded_layers,omitempty"`
	MaxArchiveBytes    int64           `json:"max_archive_bytes"`
	MaxExtractedBytes  int64           `json:"max_extracted_bytes"`
	MaxEntries         int             `json:"max_entries"`
	MaxZstdWindowBytes int             `json:"max_zstd_window_bytes,omitempty"`
}

// Validate checks offline source kind and positive extraction bounds.
func (r UnpackRequest) Validate() error {
	if (r.Kind != ImageSourceLayout && r.Kind != ImageSourceArchive) || (r.ExpectedDigest != "" && !digestOK(r.ExpectedDigest)) {
		return errors.New("invalid image source")
	}
	if r.MaxArchiveBytes <= 0 || r.MaxExtractedBytes <= 0 || r.MaxEntries <= 0 {
		return errors.New("invalid unpack bounds")
	}
	if r.MaxArchiveBytes == math.MaxInt64 || r.MaxExtractedBytes == math.MaxInt64 {
		return errors.New("unpack bound overflow")
	}
	if r.MaxZstdWindowBytes < 0 || r.MaxZstdWindowBytes > DefaultZstdMaxWindowBytes {
		return errors.New("invalid zstd window bound")
	}
	if len(r.PreseededLayers) > MaxDataLayerDevices || (len(r.PreseededLayers) > 0 && r.Kind != ImageSourceLayout) {
		return errors.New("invalid preseeded layer list")
	}
	for _, id := range r.PreseededLayers {
		if !digestOK(id) {
			return errors.New("invalid preseeded layer digest")
		}
	}
	return nil
}

// UnpackLayerOutput describes one EROFS layer materialized inside StagingDir
// (or reused from a read-only preseeded host layer when Preseeded is true).
type UnpackLayerOutput struct {
	DiffID    string `json:"diff_id"`
	TempPath  string `json:"temp_path"`
	Preseeded bool   `json:"preseeded,omitempty"`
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
		code := types.ErrCodeInvalidInput
		if e, ok := types.AsDomainError(err); ok && e.Code == types.ErrCodeIncompatible {
			code = e.Code
		}
		failure := types.NewError(code, "unpack", "", nil).Public("")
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
	if c.MaxZstdWindowBytes == 0 {
		c.MaxZstdWindowBytes = DefaultZstdMaxWindowBytes
	}
	if c.MaxZstdWindowBytes < 0 || c.MaxZstdWindowBytes > DefaultZstdMaxWindowBytes {
		return errors.New("invalid unpack zstd window bound")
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
