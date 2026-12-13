package sandbox

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/image"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/credential"
	"github.com/woxQAQ/silo/internal/syncutil"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/types"
)

const (
	idempotencyRetention = 24 * time.Hour

	idemStatusInFlight       = "in_flight"
	idemStatusCompleted      = "completed"
	idemStatusOutcomeUnknown = "outcome_unknown"
)

type idemSpec struct {
	ScopeID        string
	Key            string
	Action         string
	RejectDraining bool
	Request        any
}

// idemGuard tracks whether an idempotent operation has crossed its side-effect
// boundary. Once MarkMutated is called, errors transition the key to
// outcome_unknown instead of deleting it.
type idemGuard struct {
	mutated bool
}

func (g *idemGuard) MarkMutated() {
	if g != nil {
		g.mutated = true
	}
}

// runIdempotent executes work directly when spec.Key is empty, or deduplicates
// it under (ScopeID, Key) in idempotency_keys when provided. When
// RejectDraining is true, already-completed replays still succeed while new
// requests fail with ErrDraining without recording a key.
//
// Only confirmed zero-side-effect errors (before guard.MarkMutated and not
// StatusUncertain) release the idempotency key; all other failures and panics
// preserve the key as outcome_unknown so blind retries never bypass
// deduplication.
func runIdempotent[T any](
	ctx context.Context,
	s *Service,
	spec idemSpec,
	work func(*idemGuard) (T, error),
) (T, error) {
	var zero T
	if spec.Key == "" {
		if spec.RejectDraining && s.admissionGate.Draining() {
			return zero, errs.Fail(syncutil.ErrDraining, "sandbox.idempotency.draining", slog.String("action", spec.Action))
		}
		return work(&idemGuard{})
	}
	if len(spec.Key) > 256 {
		return zero, errs.InvalidInput("sandbox.idempotency", "Idempotency-Key exceeds 256 bytes")
	}

	reqHash := hashBytes(store.MarshalDoc(struct {
		Action string `json:"action"`
		Req    any    `json:"req"`
	}{spec.Action, spec.Request}))

	cached, replayed, err := s.acquireIdempotencyKey(ctx, spec, reqHash)
	if err != nil {
		return zero, err
	}
	if replayed {
		var out T
		if len(cached) > 0 {
			if err := json.Unmarshal(cached, &out); err != nil {
				return zero, fmt.Errorf("decode cached idempotent response: %w", err)
			}
		}
		return out, nil
	}

	guard := &idemGuard{}
	settled := false
	defer func() {
		if settled {
			return
		}
		// A panic inside work leaves the physical outcome unknown; preserve the key.
		s.markIdempotencyOutcomeUnknown(spec.ScopeID, spec.Key, spec.Action)
	}()

	out, err := work(guard)
	if err != nil {
		settled = true
		return zero, s.finishIdempotentFailure(spec, guard.mutated, err)
	}
	body := store.MarshalDoc(out)
	s.completeIdempotencyKey(spec, body)
	settled = true
	return out, nil
}

func (s *Service) acquireIdempotencyKey(ctx context.Context, spec idemSpec, reqHash string) ([]byte, bool, error) {
	unlock := s.idemLocks.Lock(spec.ScopeID, spec.Key)
	defer unlock()

	var cached []byte
	var replayed bool
	now := time.Now().UTC()
	err := store.WithWriteTx(ctx, s.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		existing, err := q.GetIdempotencyKey(ctx, dbgen.GetIdempotencyKeyParams{
			ScopeID: spec.ScopeID,
			IdemKey: spec.Key,
		})
		if err == nil {
			if existing.Action != spec.Action || existing.RequestHash != reqHash {
				return errs.Fail(ErrConflict, "sandbox.idempotency.request_mismatch", slog.String("action", spec.Action))
			}
			switch existing.Status {
			case idemStatusCompleted:
				cached = existing.Response
				replayed = true
				return nil
			case idemStatusInFlight:
				return errs.Fail(ErrIdempotencyInFlight, "sandbox.idempotency.in_flight", slog.String("action", spec.Action))
			case idemStatusOutcomeUnknown:
				return errs.Fail(ErrIdempotencyOutcomeUnknown, "sandbox.idempotency.outcome_unknown", slog.String("action", spec.Action))
			default:
				return errs.Fail(ErrIdempotencyOutcomeUnknown, "sandbox.idempotency.unexpected_status",
					slog.String("action", spec.Action),
					slog.String("status", existing.Status),
				)
			}
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if spec.RejectDraining && s.admissionGate.Draining() {
			return errs.Fail(syncutil.ErrDraining, "sandbox.idempotency.draining", slog.String("action", spec.Action))
		}
		return store.RequireOne(q.InsertIdempotencyKey(ctx, dbgen.InsertIdempotencyKeyParams{
			ScopeID:     spec.ScopeID,
			IdemKey:     spec.Key,
			Action:      spec.Action,
			RequestHash: reqHash,
			CreatedAt:   now.Format(time.RFC3339Nano),
		}))
	})
	if err != nil {
		return nil, false, err
	}
	return cached, replayed, nil
}

func (s *Service) finishIdempotentFailure(spec idemSpec, mutated bool, err error) error {
	if canDeleteIdempotencyKey(mutated, err) {
		unlock := s.idemLocks.Lock(spec.ScopeID, spec.Key)
		defer unlock()
		if delErr := store.WithWriteTx(context.Background(), s.database, func(tx *sql.Tx) error {
			_, err := dbgen.New(tx).DeleteIdempotencyKey(context.Background(), dbgen.DeleteIdempotencyKeyParams{
				ScopeID: spec.ScopeID,
				IdemKey: spec.Key,
			})
			return err
		}); delErr != nil {
			slog.Warn("silo failed to release idempotency key after zero-side-effect error",
				"scope", spec.ScopeID, "action", spec.Action, errs.LogAttr(delErr))
		}
		return err
	}

	s.markIdempotencyOutcomeUnknown(spec.ScopeID, spec.Key, spec.Action)
	if isRetryableError(err) {
		return errs.Uncertain(err, "sandbox.idempotency.mutated_outcome_unknown", slog.String("action", spec.Action))
	}
	return err
}

func (s *Service) completeIdempotencyKey(spec idemSpec, body []byte) {
	unlock := s.idemLocks.Lock(spec.ScopeID, spec.Key)
	defer unlock()

	if updErr := store.WithWriteTx(context.Background(), s.database, func(tx *sql.Tx) error {
		return store.RequireOne(dbgen.New(tx).CompleteIdempotencyKey(context.Background(), dbgen.CompleteIdempotencyKeyParams{
			Response: body,
			ScopeID:  spec.ScopeID,
			IdemKey:  spec.Key,
		}))
	}); updErr != nil {
		slog.Warn("silo failed to persist completed idempotency response",
			"scope", spec.ScopeID, "action", spec.Action, errs.LogAttr(updErr))
		s.markIdempotencyOutcomeUnknownLocked(spec.ScopeID, spec.Key, spec.Action)
	}
}

func (s *Service) markIdempotencyOutcomeUnknown(scopeID, key, action string) {
	unlock := s.idemLocks.Lock(scopeID, key)
	defer unlock()
	s.markIdempotencyOutcomeUnknownLocked(scopeID, key, action)
}

func (s *Service) markIdempotencyOutcomeUnknownLocked(scopeID, key, action string) {
	if markErr := store.WithWriteTx(context.Background(), s.database, func(tx *sql.Tx) error {
		_, err := dbgen.New(tx).MarkIdempotencyKeyOutcomeUnknown(context.Background(), dbgen.MarkIdempotencyKeyOutcomeUnknownParams{
			ScopeID: scopeID,
			IdemKey: key,
		})
		return err
	}); markErr != nil {
		slog.Warn("silo failed to mark idempotency key outcome_unknown",
			"scope", scopeID, "action", action, errs.LogAttr(markErr))
	}
}

func canDeleteIdempotencyKey(mutated bool, err error) bool {
	if mutated || err == nil || errs.IsUncertain(err) {
		return false
	}
	return isConfirmedZeroSideEffectError(err)
}

func isConfirmedZeroSideEffectError(err error) bool {
	if _, ok := errs.InputMessage(err); ok {
		return true
	}
	if errs.IsTemporary(err) {
		return true
	}
	return isPreEffectAccessError(err) || isPreEffectCapacityError(err) || isPreEffectStateError(err)
}

func isPreEffectAccessError(err error) bool {
	return errors.Is(err, auth.ErrUnauthenticated) ||
		errors.Is(err, auth.ErrNotVisible) ||
		errors.Is(err, auth.ErrForbidden) ||
		errors.Is(err, ErrNotFound)
}

func isPreEffectCapacityError(err error) bool {
	return errors.Is(err, tenant.ErrQuotaExceeded) ||
		errors.Is(err, image.ErrCapacityExhausted) ||
		errors.Is(err, ErrCapacityExhausted) ||
		errors.Is(err, hosttypes.ErrExhausted) ||
		errors.Is(err, credential.ErrLimitExceeded) ||
		errors.Is(err, syncutil.ErrDraining)
}

func isPreEffectStateError(err error) bool {
	return errors.Is(err, ErrConflict) ||
		errors.Is(err, image.ErrConflict) ||
		errors.Is(err, image.ErrInvalid) ||
		errors.Is(err, image.ErrIncompatible) ||
		errors.Is(err, hosttypes.ErrConflict) ||
		errors.Is(err, store.ErrConflict) ||
		errors.Is(err, syncutil.ErrClosing) ||
		errors.Is(err, ErrIncompatible) ||
		errors.Is(err, hosttypes.ErrIncompatible) ||
		errors.Is(err, tenant.ErrInvalid) ||
		errors.Is(err, credential.ErrInvalid) ||
		errors.Is(err, hosttypes.ErrInvalid)
}

func isRetryableError(err error) bool {
	return errs.IsTemporary(err) || isPreEffectCapacityError(err)
}

// Idempotency actions isolate replay fingerprints per public operation.
const (
	idemActionClaim            = "claim"
	idemActionClaimCheckpoint  = "claim_checkpoint"
	idemActionConfigure        = "configure"
	idemActionRenew            = "renew"
	idemActionPause            = "pause"
	idemActionResume           = "resume"
	idemActionRelease          = "release"
	idemActionFork             = "fork"
	idemActionTemplateCreate   = "template_create"
	idemActionTemplateDelete   = "template_delete"
	idemActionCheckpointCreate = "checkpoint_create"
	idemActionCheckpointDelete = "checkpoint_delete"
)

// canonicalClaimRequest fills implicit host defaults so request fingerprints
// reflect the effective semantics of the claim.
func canonicalClaimRequest(req types.ClaimSandboxRequest) types.ClaimSandboxRequest {
	req.Policy.Mode = cmp.Or(req.Policy.Mode, defaultPolicyMode)
	req.TTLSeconds = cmp.Or(req.TTLSeconds, defaultLeaseTTLSeconds)
	req.OnExpire = cmp.Or(req.OnExpire, defaultOnExpire)
	return req
}

func canonicalClaimCheckpointRequest(req types.ClaimCheckpointRequest) types.ClaimCheckpointRequest {
	req.Policy.Mode = cmp.Or(req.Policy.Mode, defaultPolicyMode)
	req.TTLSeconds = cmp.Or(req.TTLSeconds, defaultLeaseTTLSeconds)
	req.OnExpire = cmp.Or(req.OnExpire, defaultOnExpire)
	return req
}

// canonicalConfigureRequest normalizes the fields applied by Configure (env,
// policy, credentials_version) without injecting unused lease defaults.
func canonicalConfigureRequest(req types.ConfigureSandboxRequest) types.ConfigureSandboxRequest {
	out := req
	if out.Env == nil {
		out.Env = map[string]string{}
	}
	if out.Policy.Mode == "" {
		out.Policy.Mode = defaultPolicyMode
	}
	return out
}

// canonicalForkRequest fills implicit host defaults for a batch fork. Policy
// mode stays as given so an empty mode keeps meaning "inherit or default".
func canonicalForkRequest(req types.ForkRequest, count int) types.ForkRequest {
	out := req
	if out.TTLSeconds == 0 {
		out.TTLSeconds = defaultLeaseTTLSeconds
	}
	if out.OnExpire == "" {
		out.OnExpire = defaultOnExpire
	}
	out.Count = count
	return out
}
