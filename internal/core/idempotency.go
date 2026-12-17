package core

import (
	"context"
	"encoding/json"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// IdempotencySpec defines one namespace-partitioned write operation participating
// in Level 1 in-process coalescing and persisted 3-phase side-effect tracking.
type IdempotencySpec struct {
	Namespace   string
	Key         string
	Op          string
	RequestHash []byte
	NewTargetID func() (string, error)
}

// IdempotencyOutcome is the result returned by IdempotencyCoordinator.Execute.
type IdempotencyOutcome struct {
	ResponseJSON json.RawMessage
	TargetID     string
	Replayed     bool
}

// IdempotencyExecution exposes the pre-bound deterministic TargetID and
// side-effect boundary transition to an idempotent operation callback.
type IdempotencyExecution struct{}

// TargetID returns the deterministic resource ID pre-bound in store before
// crossing any physical side effect.
func (e *IdempotencyExecution) TargetID() string {
	panic("unimplemented")
}

// CrossedEffect advances the persisted idempotency record from pre_effect to
// crossed_effect right before an irreversible physical side effect. Subsequent
// uncertain failures seal as OutcomeUnknown while preserving TargetID.
func (e *IdempotencyExecution) CrossedEffect(ctx context.Context) error {
	panic("unimplemented")
}

// IdempotencyCoordinator implements Level 1 in-process (namespace, key) flight
// coalescing (immediate zero-wait Conflict on mismatched RequestHash; shared
// wait without holding the map lock on matching RequestHash) paired with
// persisted pre_effect -> crossed_effect -> completed|outcome_unknown tracking.
type IdempotencyCoordinator struct{}

// NewIdempotencyCoordinator constructs an IdempotencyCoordinator backed by st.
func NewIdempotencyCoordinator(st *store.Store, clock func() time.Time) *IdempotencyCoordinator {
	panic("unimplemented")
}

// HashRequest computes SHA-256(op + "\x00" + canonicalJSON(req)) for
// idempotency payload comparison.
func HashRequest(op string, req any) ([]byte, error) {
	panic("unimplemented")
}

// Execute runs fn under (spec.Namespace, spec.Key) coalescing and persisted
// side-effect boundary guarantees. Empty spec.Key bypasses persistence and
// executes fn directly.
func (c *IdempotencyCoordinator) Execute(
	ctx context.Context,
	spec IdempotencySpec,
	fn func(context.Context, *IdempotencyExecution) (json.RawMessage, error),
) (IdempotencyOutcome, error) {
	panic("unimplemented")
}

// ImportCoalescer deduplicates concurrent node-public ImportImage calls for
// the same source or digest using a Level 1 short map mutex without holding
// the lock while waiting on the leader flight.
type ImportCoalescer struct{}

// NewImportCoalescer constructs an empty ImportCoalescer.
func NewImportCoalescer() *ImportCoalescer {
	panic("unimplemented")
}

// Do coalesces concurrent callers sharing key, respecting each caller's ctx.
func (c *ImportCoalescer) Do(ctx context.Context, key string, fn func(context.Context) (types.Image, error)) (types.Image, error) {
	panic("unimplemented")
}
