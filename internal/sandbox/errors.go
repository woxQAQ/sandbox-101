package sandbox

import (
	"errors"
	"fmt"

	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/syncutil"
	"github.com/woxQAQ/silo/internal/tenant"
)

// Domain errors describing sandbox lifecycle, catalog, capacity, and snapshot states.
var (
	ErrNotFound                  = errors.New("sandbox resource not found")
	ErrConflict                  = errors.New("sandbox state conflict")
	ErrCapacityExhausted         = errors.New("host runtime capacity exhausted")
	ErrIncompatible              = errors.New("incompatible sandbox resource")
	ErrIdempotencyInFlight       = fmt.Errorf("%w: idempotent request already in flight", ErrConflict)
	ErrIdempotencyOutcomeUnknown = errors.New("idempotent request outcome unknown")
)

// publicSandboxFailure maps internal provisioning or lifecycle failures to a
// fixed tenant-safe summary persisted in sandboxes.last_error so raw host paths
// or dependency diagnostics never leak through catalog queries.
func publicSandboxFailure(err error) string {
	switch {
	case err == nil:
		return ""
	case errs.IsUncertain(err), errors.Is(err, ErrIdempotencyOutcomeUnknown):
		return "runtime outcome unknown"
	case errs.IsTemporary(err):
		return "temporary runtime failure"
	case errors.Is(err, tenant.ErrQuotaExceeded), errors.Is(err, ErrCapacityExhausted), errors.Is(err, hosttypes.ErrExhausted), errors.Is(err, syncutil.ErrDraining):
		return "capacity exhausted"
	case errors.Is(err, ErrIncompatible), errors.Is(err, hosttypes.ErrIncompatible):
		return "incompatible resource"
	case errors.Is(err, ErrConflict), errors.Is(err, hosttypes.ErrConflict), errors.Is(err, syncutil.ErrClosing):
		return "state conflict"
	case errors.Is(err, ErrNotFound):
		return "resource not found"
	default:
		return "provisioning failed"
	}
}
