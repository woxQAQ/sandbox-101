// Package image owns OCI/EROFS image catalog persistence, synchronous import,
// and unreferenced cache/artifact cleanup.
package image

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"sync"

	v1 "github.com/opencontainers/image-spec/specs-go/v1"
	"golang.org/x/sync/semaphore"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/syncutil"
)

// Domain errors describing image catalog import and publication states.
var (
	ErrConflict          = errors.New("image state conflict")
	ErrIncompatible      = errors.New("incompatible image input")
	ErrCapacityExhausted = errors.New("host disk capacity exhausted for image import")
	ErrInvalid           = errors.New("invalid image import parameters")
)

// RemoteRepository fetches OCI manifests and blobs from one remote repository.
type RemoteRepository interface {
	FetchReference(ctx context.Context, reference string) (v1.Descriptor, io.ReadCloser, error)
	FetchManifest(ctx context.Context, desc v1.Descriptor) (io.ReadCloser, error)
	FetchBlob(ctx context.Context, desc v1.Descriptor) (io.ReadCloser, error)
}

type Dependencies struct {
	Lifetime      *syncutil.Lifetime
	AdmissionGate *syncutil.AdmissionGate
	// HostDiskUsage reports total host disk bytes reserved across active
	// control-plane resources in db. Required by Import.
	HostDiskUsage func(ctx context.Context, db store.DBTX) (int64, error)
	// OpenRegistry opens an isolated per-pull remote OCI repository handle.
	OpenRegistry func(repository string) (RemoteRepository, error)
}

type Options struct {
	SafetyBytes int64
}

// Service owns synchronous OCI image imports, startup reconciliation of
// interrupted imports, and unreferenced image/cache cleanup.
type Service struct {
	database      store.TransactionalDB
	directory     string
	lifetime      *syncutil.Lifetime
	admissionGate *syncutil.AdmissionGate
	hostDiskUsage func(context.Context, store.DBTX) (int64, error)
	openRegistry  func(string) (RemoteRepository, error)
	safetyBytes   int64
	mu            sync.Mutex
	archives      *semaphore.Weighted
	pulls         pullGroup

	staging stagingBudget
}

func NewService(state store.Handle, dependencies Dependencies, options Options) *Service {
	return &Service{
		archives:      semaphore.NewWeighted(1),
		database:      state.Database,
		directory:     state.DataDir,
		lifetime:      dependencies.Lifetime,
		admissionGate: dependencies.AdmissionGate,
		hostDiskUsage: dependencies.HostDiskUsage,
		openRegistry:  dependencies.OpenRegistry,
		safetyBytes:   options.SafetyBytes,
	}
}

func newWorkID() string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		panic(err)
	}
	return "op-" + hex.EncodeToString(raw[:])
}
