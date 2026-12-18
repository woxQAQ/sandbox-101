package core

import (
	"context"

	"github.com/woxQAQ/silo/types"
)

// PullQuota gates concurrent remote image pulls against a node-wide ceiling and
// a per-namespace miss ceiling. Admin UDS imports pass an empty namespace and
// are bounded only by the node-wide ceiling.
type PullQuota struct {
	maxTotal        int
	maxPerNamespace int
}

// NewPullQuota constructs a pull concurrency limiter with the given node-wide
// and per-namespace ceilings.
func NewPullQuota(maxTotal, maxPerNamespace int) *PullQuota {
	return &PullQuota{
		maxTotal:        maxTotal,
		maxPerNamespace: maxPerNamespace,
	}
}

// Acquire waits until a node-wide slot and (when namespace is non-empty) a
// per-namespace slot are available, returning a release function. Context
// cancellation or deadline expiry maps to types.ErrCodeUnavailable.
func (q *PullQuota) Acquire(ctx context.Context, namespace string) (func(), error) {
	panic("unimplemented")
}

// resolveCreateImage resolves a SandboxSource(kind=image) remote OCI reference
// under IfNotPresent semantics before sandbox compute capacity reservation,
// Sandbox persistence, or lease TTL start:
//  1. 0ms lookup via store.ResolveReadyImageByReference (honored even when
//     AllowCreatePull is false).
//  2. On local miss, reject with InvalidInput when AllowCreatePull is false.
//  3. Otherwise coalesce by canonical reference and resolved single-platform
//     digest (canceling the in-flight pull only when all waiters cancel), gate
//     with PullQuota and disk capacity reservation (supporting Standby Cache
//     preemption), run lock-free staging via storage.StagedImageImporter, and
//     commit under the short s.images lock with EnsureImportingImage ->
//     MarkImageReady + image_references binding.
func (s *Service) resolveCreateImage(ctx context.Context, namespace string, source types.SandboxSource) (string, error) {
	panic("unimplemented")
}

// importRemoteImage handles explicit UDS admin import of a remote OCI
// reference:
//  1. Independent of AllowCreatePull (still enforces node Draining, storage
//     RegistryConfig policy/network/auth guards, and node-wide PullQuota).
//  2. Probes remote single-platform digest via ResolveRemoteDigest; when that
//     digest is already ready locally, atomically refreshes image_references
//     via UpsertImageReference without re-downloading or re-unpacking layers.
//  3. Otherwise coalesces by canonical reference and single-platform digest,
//     reserves disk capacity, persists importing via EnsureImportingImage,
//     runs lock-free StageImage, and publishes under the short s.images lock
//     via Commit + MarkImageReady (binding the canonical reference).
func (s *Service) importRemoteImage(ctx context.Context, ref types.ImageRef, expectedDigest string) (types.Image, error) {
	panic("unimplemented")
}
