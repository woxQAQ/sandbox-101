package sandbox

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/syncutil"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/types"
)

func openTestIdemService(t *testing.T) *Service {
	t.Helper()
	state, err := store.Open(filepath.Join(t.TempDir(), "state"), true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = state.Close()
	})

	return &Service{
		database:      state.Database(),
		stateDir:      state.Directory(),
		admissionGate: &syncutil.AdmissionGate{},
		idemLocks:     &syncutil.ScopedLocks{},
		pins:          &SnapshotPins{},
	}
}

func getIdemRow(t *testing.T, svc *Service, scopeID, key string) (dbgen.IdempotencyKey, error) {
	t.Helper()
	return dbgen.New(svc.database).GetIdempotencyKey(context.Background(), dbgen.GetIdempotencyKeyParams{
		ScopeID: scopeID,
		IdemKey: key,
	})
}

func TestRunIdempotentDeletesKeyOnlyOnConfirmedZeroSideEffectErrors(t *testing.T) {
	t.Parallel()
	svc := openTestIdemService(t)
	ctx := context.Background()

	zeroEffectErrs := []struct {
		name string
		err  error
	}{
		{"invalid_input", errs.InvalidInput("test", "bad input")},
		{"not_found", errs.Fail(ErrNotFound, "test")},
		{"quota_exceeded", errs.Fail(tenant.ErrQuotaExceeded, "test")},
		{"capacity_exhausted", errs.Fail(ErrCapacityExhausted, "test")},
		{"pre_effect_conflict", errs.Fail(ErrConflict, "test")},
		{"pre_effect_temporary", errs.Temporary(errors.New("transient"), "test")},
	}

	for _, tc := range zeroEffectErrs {
		t.Run(tc.name, func(t *testing.T) {
			spec := idemSpec{
				ScopeID: "tenant",
				Key:     "zero-" + tc.name,
				Action:  types.ActionClaim,
				Request: map[string]string{
					"case": tc.name,
				},
			}
			_, err := runIdempotent(ctx, svc, spec, func(_ *idemGuard) (string, error) {
				return "", tc.err
			})
			if !errors.Is(err, tc.err) {
				t.Fatalf("first call err = %v, want %v", err, tc.err)
			}
			if _, rowErr := getIdemRow(t, svc, spec.ScopeID, spec.Key); !errors.Is(rowErr, sql.ErrNoRows) {
				t.Fatalf("key was not released on zero-side-effect error: rowErr=%v", rowErr)
			}

			out, err := runIdempotent(ctx, svc, spec, func(guard *idemGuard) (string, error) {
				guard.MarkMutated()
				return "ok-" + tc.name, nil
			})
			if err != nil || out != "ok-"+tc.name {
				t.Fatalf("retry after zero-side-effect failure = (%q, %v), want (%q, nil)", out, err, "ok-"+tc.name)
			}
		})
	}
}

func TestRunIdempotentPreservesKeyAsOutcomeUnknownOnUncertainOrMutatedFailure(t *testing.T) {
	t.Parallel()
	svc := openTestIdemService(t)
	ctx := context.Background()

	cases := []struct {
		name              string
		mutate            bool
		err               error
		expectFirstUncert bool
	}{
		{
			name:              "pre_mutation_uncertain",
			mutate:            false,
			err:               errs.Uncertain(errors.New("unconfirmed"), "test"),
			expectFirstUncert: true,
		},
		{
			name:              "pre_mutation_context_canceled",
			mutate:            false,
			err:               context.Canceled,
			expectFirstUncert: true,
		},
		{
			name:              "pre_mutation_unclassified_internal",
			mutate:            false,
			err:               errors.New("raw sqlite io error"),
			expectFirstUncert: false,
		},
		{
			name:              "post_mutation_conflict",
			mutate:            true,
			err:               errs.Fail(ErrConflict, "test.post_mutate"),
			expectFirstUncert: false,
		},
		{
			name:              "post_mutation_temporary_promoted_to_uncertain",
			mutate:            true,
			err:               errs.Temporary(errors.New("transient after mutate"), "test.post_mutate"),
			expectFirstUncert: true,
		},
		{
			name:              "post_mutation_capacity_promoted_to_uncertain",
			mutate:            true,
			err:               errs.Fail(ErrCapacityExhausted, "test.post_mutate"),
			expectFirstUncert: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := idemSpec{
				ScopeID: "tenant",
				Key:     "unknown-" + tc.name,
				Action:  types.ActionClaim,
				Request: map[string]string{
					"case": tc.name,
				},
			}
			calls := 0
			_, err := runIdempotent(ctx, svc, spec, func(guard *idemGuard) (string, error) {
				calls++
				if tc.mutate {
					guard.MarkMutated()
				}
				return "", tc.err
			})
			if err == nil {
				t.Fatal("expected error from first call")
			}
			if tc.expectFirstUncert && !errs.IsUncertain(err) {
				t.Fatalf("first call err = %v, want StatusUncertain", err)
			}

			row, rowErr := getIdemRow(t, svc, spec.ScopeID, spec.Key)
			if rowErr != nil {
				t.Fatalf("expected preserved idempotency key row, got err=%v", rowErr)
			}
			if row.Status != idemStatusOutcomeUnknown {
				t.Fatalf("row.Status = %q, want %q", row.Status, idemStatusOutcomeUnknown)
			}

			// Replay with identical payload must return ErrIdempotencyOutcomeUnknown without re-running work.
			_, replayErr := runIdempotent(ctx, svc, spec, func(_ *idemGuard) (string, error) {
				calls++
				return "should-not-run", nil
			})
			if !errors.Is(replayErr, ErrIdempotencyOutcomeUnknown) {
				t.Fatalf("replay err = %v, want ErrIdempotencyOutcomeUnknown", replayErr)
			}
			if calls != 1 {
				t.Fatalf("work invoked %d times, want 1", calls)
			}

			// Replay with different payload still reports request mismatch (ErrConflict).
			diffSpec := spec
			diffSpec.Request = map[string]string{
				"case": "different",
			}
			_, mismatchErr := runIdempotent(ctx, svc, diffSpec, func(_ *idemGuard) (string, error) {
				calls++
				return "should-not-run", nil
			})
			if !errors.Is(mismatchErr, ErrConflict) || errors.Is(mismatchErr, ErrIdempotencyInFlight) {
				t.Fatalf("mismatch err = %v, want non-in-flight ErrConflict", mismatchErr)
			}
		})
	}
}

func TestRunIdempotentPanicMarksOutcomeUnknown(t *testing.T) {
	t.Parallel()
	svc := openTestIdemService(t)
	ctx := context.Background()
	spec := idemSpec{
		ScopeID: "tenant",
		Key:     "panic-key",
		Action:  types.ActionClaim,
		Request: map[string]string{
			"op": "panic",
		},
	}

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic to propagate")
			}
		}()
		_, _ = runIdempotent(ctx, svc, spec, func(_ *idemGuard) (string, error) {
			panic("boom inside work")
		})
	}()

	row, err := getIdemRow(t, svc, spec.ScopeID, spec.Key)
	if err != nil {
		t.Fatalf("expected row after panic, got %v", err)
	}
	if row.Status != idemStatusOutcomeUnknown {
		t.Fatalf("row.Status = %q, want %q", row.Status, idemStatusOutcomeUnknown)
	}

	called := false
	_, replayErr := runIdempotent(ctx, svc, spec, func(_ *idemGuard) (string, error) {
		called = true
		return "nope", nil
	})
	if !errors.Is(replayErr, ErrIdempotencyOutcomeUnknown) || called {
		t.Fatalf("replay after panic = (%v, called=%v), want ErrIdempotencyOutcomeUnknown and called=false", replayErr, called)
	}
}

func TestRunIdempotentConcurrentInFlightReturnsImmediatelyWithoutBlocking(t *testing.T) {
	t.Parallel()
	svc := openTestIdemService(t)
	ctx := context.Background()
	spec := idemSpec{
		ScopeID: "tenant",
		Key:     "inflight-key",
		Action:  types.ActionClaim,
		Request: map[string]string{
			"op": "slow",
		},
	}

	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan string, 1)
	go func() {
		out, err := runIdempotent(ctx, svc, spec, func(guard *idemGuard) (string, error) {
			guard.MarkMutated()
			close(started)
			<-release
			return "delivered", nil
		})
		if err != nil {
			t.Errorf("first call failed: %v", err)
		}
		done <- out
	}()

	<-started

	// Concurrent identical request must return ErrIdempotencyInFlight immediately.
	_, err := runIdempotent(ctx, svc, spec, func(_ *idemGuard) (string, error) {
		t.Fatal("concurrent duplicate must not invoke work")
		return "", nil
	})
	if !errors.Is(err, ErrIdempotencyInFlight) || !errors.Is(err, ErrConflict) {
		t.Fatalf("concurrent in_flight err = %v, want ErrIdempotencyInFlight", err)
	}

	// Concurrent mismatched request must still return non-in-flight ErrConflict.
	diffSpec := spec
	diffSpec.Request = map[string]string{
		"op": "other",
	}
	_, mismatchErr := runIdempotent(ctx, svc, diffSpec, func(_ *idemGuard) (string, error) {
		t.Fatal("mismatched concurrent request must not invoke work")
		return "", nil
	})
	if !errors.Is(mismatchErr, ErrConflict) || errors.Is(mismatchErr, ErrIdempotencyInFlight) {
		t.Fatalf("concurrent mismatch err = %v, want non-in-flight ErrConflict", mismatchErr)
	}

	close(release)
	if out := <-done; out != "delivered" {
		t.Fatalf("first call out = %q, want delivered", out)
	}

	replayed, err := runIdempotent(ctx, svc, spec, func(_ *idemGuard) (string, error) {
		t.Fatal("completed key must replay without invoking work")
		return "", nil
	})
	if err != nil || replayed != "delivered" {
		t.Fatalf("replay = (%q, %v), want (delivered, nil)", replayed, err)
	}
}

func TestReconcileStartupMarksInFlightKeysOutcomeUnknownAndPurgeCleansBoth(t *testing.T) {
	t.Parallel()
	svc := openTestIdemService(t)
	ctx := context.Background()

	oldTime := time.Now().UTC().Add(-2 * idempotencyRetention).Format(time.RFC3339Nano)
	freshTime := time.Now().UTC().Format(time.RFC3339Nano)

	if err := store.WithWriteTx(ctx, svc.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		for _, item := range []dbgen.InsertIdempotencyKeyParams{
			{
				ScopeID:     "tenant",
				IdemKey:     "crash-fresh",
				Action:      types.ActionClaim,
				RequestHash: "h1",
				CreatedAt:   freshTime,
			},
			{
				ScopeID:     "tenant",
				IdemKey:     "crash-old",
				Action:      types.ActionClaim,
				RequestHash: "h2",
				CreatedAt:   oldTime,
			},
			{
				ScopeID:     "tenant",
				IdemKey:     "done-old",
				Action:      types.ActionClaim,
				RequestHash: "h3",
				CreatedAt:   oldTime,
			},
		} {
			if _, err := q.InsertIdempotencyKey(ctx, item); err != nil {
				return err
			}
		}
		_, err := q.CompleteIdempotencyKey(ctx, dbgen.CompleteIdempotencyKeyParams{
			Response: []byte(`"ok"`),
			ScopeID:  "tenant",
			IdemKey:  "done-old",
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := svc.ReconcileStartup(ctx); err != nil {
		t.Fatalf("ReconcileStartup: %v", err)
	}

	// Both crash-interrupted in_flight keys must become outcome_unknown (not deleted).
	for _, key := range []string{"crash-fresh", "crash-old"} {
		row, err := getIdemRow(t, svc, "tenant", key)
		if err != nil {
			t.Fatalf("key %q missing after ReconcileStartup: %v", key, err)
		}
		if row.Status != idemStatusOutcomeUnknown {
			t.Fatalf("key %q status = %q, want %q", key, row.Status, idemStatusOutcomeUnknown)
		}
	}

	// PurgeOldIdempotencyKeys removes expired completed AND expired outcome_unknown rows,
	// while retaining fresh outcome_unknown rows.
	cutoff := time.Now().UTC().Add(-idempotencyRetention).Format(time.RFC3339Nano)
	if err := store.WithWriteTx(ctx, svc.database, func(tx *sql.Tx) error {
		_, err := dbgen.New(tx).PurgeOldIdempotencyKeys(ctx, cutoff)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := getIdemRow(t, svc, "tenant", "crash-old"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expired outcome_unknown key was not purged: err=%v", err)
	}
	if _, err := getIdemRow(t, svc, "tenant", "done-old"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expired completed key was not purged: err=%v", err)
	}
	if row, err := getIdemRow(t, svc, "tenant", "crash-fresh"); err != nil || row.Status != idemStatusOutcomeUnknown {
		t.Fatalf("fresh outcome_unknown key = (%+v, %v), want preserved outcome_unknown", row, err)
	}
}

func TestCanonicalFingerprintsNormalizeDefaultsWithoutUnusedConfigureFields(t *testing.T) {
	t.Parallel()
	svc := openTestIdemService(t)
	ctx := context.Background()

	rawCmd := types.Command{
		Action: types.ActionClaim,
		Image:  "sha256:test",
		Shape: types.Shape{
			VCPUs:     1,
			MemoryMiB: 128,
			DiskMiB:   64,
		},
	}

	// First call fills implicit defaults: policy=proxy, ttl=300, on_expire=kill.
	first, err := runIdempotent(ctx, svc, idemSpec{
		ScopeID: "tenant",
		Key:     "default-fp",
		Action:  types.ActionClaim,
		Request: canonicalClaimCommand(rawCmd),
	}, func(guard *idemGuard) (string, error) {
		guard.MarkMutated()
		return "sb-1", nil
	})
	if err != nil || first != "sb-1" {
		t.Fatalf("first call = (%q, %v)", first, err)
	}

	// Explicit request matching the same defaults replays the cached result.
	explicitCmd := rawCmd
	explicitCmd.Policy.Mode = defaultPolicyMode
	explicitCmd.TTLSeconds = defaultLeaseTTLSeconds
	explicitCmd.OnExpire = defaultOnExpire
	replayed, err := runIdempotent(ctx, svc, idemSpec{
		ScopeID: "tenant",
		Key:     "default-fp",
		Action:  types.ActionClaim,
		Request: canonicalClaimCommand(explicitCmd),
	}, func(_ *idemGuard) (string, error) {
		t.Fatal("matching explicit defaults must replay")
		return "", nil
	})
	if err != nil || replayed != "sb-1" {
		t.Fatalf("explicit-default replay = (%q, %v), want (sb-1, nil)", replayed, err)
	}

	// Explicit request with a different policy mode must conflict.
	differentPolicyCmd := explicitCmd
	differentPolicyCmd.Policy.Mode = types.PolicyModeNone
	_, err = runIdempotent(ctx, svc, idemSpec{
		ScopeID: "tenant",
		Key:     "default-fp",
		Action:  types.ActionClaim,
		Request: canonicalClaimCommand(differentPolicyCmd),
	}, func(_ *idemGuard) (string, error) {
		t.Fatal("different policy replay must conflict")
		return "", nil
	})
	if !errors.Is(err, ErrConflict) || errors.Is(err, ErrIdempotencyInFlight) {
		t.Fatalf("replay with different policy err = %v, want ErrConflict", err)
	}

	// Configure fingerprint normalizes Policy.Mode without injecting unused TTL/OnExpire/AutoRenew defaults.
	cfgCmd := types.Command{
		Action:    types.ActionConfigure,
		SandboxID: "sb-1",
	}
	prepared := Settings{
		Env: map[string]string{},
		Policy: types.Policy{
			Mode: defaultPolicyMode,
		},
		TTLSeconds: defaultLeaseTTLSeconds,
		OnExpire:   defaultOnExpire,
		AutoRenew:  true,
	}
	canonicalCfg := canonicalConfigureCommand(cfgCmd, prepared)
	if canonicalCfg.Policy.Mode != defaultPolicyMode {
		t.Fatalf("canonicalConfigureCommand Policy.Mode = %q, want %q", canonicalCfg.Policy.Mode, defaultPolicyMode)
	}
	if canonicalCfg.TTLSeconds != 0 || canonicalCfg.OnExpire != "" || canonicalCfg.AutoRenew {
		t.Fatalf("canonicalConfigureCommand leaked unused lease defaults: %+v", canonicalCfg)
	}
}

func TestRunIdempotentMarshalPanicMarksOutcomeUnknown(t *testing.T) {
	t.Parallel()
	svc := openTestIdemService(t)
	ctx := context.Background()
	spec := idemSpec{
		ScopeID: "tenant",
		Key:     "marshal-panic-key",
		Action:  types.ActionClaim,
		Request: map[string]string{
			"op": "marshal-panic",
		},
	}

	type unmarshalable struct {
		Ch chan int
	}

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected marshal panic to propagate")
			}
		}()
		_, _ = runIdempotent(ctx, svc, spec, func(guard *idemGuard) (unmarshalable, error) {
			guard.MarkMutated()
			return unmarshalable{
				Ch: make(chan int),
			}, nil
		})
	}()

	row, err := getIdemRow(t, svc, spec.ScopeID, spec.Key)
	if err != nil {
		t.Fatalf("expected row after marshal panic, got %v", err)
	}
	if row.Status != idemStatusOutcomeUnknown {
		t.Fatalf("row.Status = %q, want %q", row.Status, idemStatusOutcomeUnknown)
	}
}

func TestRunIdempotentOverdueInFlightTransitionsToOutcomeUnknown(t *testing.T) {
	t.Parallel()
	svc := openTestIdemService(t)
	ctx := context.Background()

	req := map[string]string{
		"op": "overdue",
	}
	spec := idemSpec{
		ScopeID: "tenant",
		Key:     "overdue-replay-key",
		Action:  types.ActionClaim,
		Request: req,
	}
	reqHash := hashBytes(store.MarshalDoc(struct {
		Action string `json:"action"`
		Req    any    `json:"req"`
	}{spec.Action, spec.Request}))

	now := time.Now().UTC()
	overdueAt := now.Add(-idempotencyInFlightTimeout - time.Minute).Format(time.RFC3339Nano)
	expiredAt := now.Add(-2 * idempotencyRetention).Format(time.RFC3339Nano)
	freshAt := now.Format(time.RFC3339Nano)

	if err := store.WithWriteTx(ctx, svc.database, func(tx *sql.Tx) error {
		q := dbgen.New(tx)
		for _, item := range []dbgen.InsertIdempotencyKeyParams{
			{
				ScopeID:     spec.ScopeID,
				IdemKey:     spec.Key,
				Action:      spec.Action,
				RequestHash: reqHash,
				CreatedAt:   overdueAt,
			},
			{
				ScopeID:     spec.ScopeID,
				IdemKey:     "overdue-gc-keep",
				Action:      types.ActionClaim,
				RequestHash: "h-keep",
				CreatedAt:   overdueAt,
			},
			{
				ScopeID:     spec.ScopeID,
				IdemKey:     "overdue-gc-purge",
				Action:      types.ActionClaim,
				RequestHash: "h-purge",
				CreatedAt:   expiredAt,
			},
			{
				ScopeID:     spec.ScopeID,
				IdemKey:     "fresh-inflight",
				Action:      types.ActionClaim,
				RequestHash: "h-fresh",
				CreatedAt:   freshAt,
			},
		} {
			if _, err := q.InsertIdempotencyKey(ctx, item); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Replaying an overdue in_flight key transitions it to outcome_unknown and returns ErrIdempotencyOutcomeUnknown.
	_, err := runIdempotent(ctx, svc, spec, func(_ *idemGuard) (string, error) {
		t.Fatal("overdue in_flight key must not re-run work")
		return "", nil
	})
	if !errors.Is(err, ErrIdempotencyOutcomeUnknown) {
		t.Fatalf("overdue replay err = %v, want ErrIdempotencyOutcomeUnknown", err)
	}
	row, err := getIdemRow(t, svc, spec.ScopeID, spec.Key)
	if err != nil || row.Status != idemStatusOutcomeUnknown {
		t.Fatalf("overdue replay row = (%+v, %v), want status %q", row, err, idemStatusOutcomeUnknown)
	}

	// Collect transitions remaining overdue in_flight keys to outcome_unknown and purges expired ones,
	// while leaving fresh in_flight keys untouched.
	if _, err := svc.Collect(ctx, false, 10); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if row, err := getIdemRow(t, svc, spec.ScopeID, "overdue-gc-keep"); err != nil || row.Status != idemStatusOutcomeUnknown {
		t.Fatalf("overdue-gc-keep = (%+v, %v), want outcome_unknown", row, err)
	}
	if _, err := getIdemRow(t, svc, spec.ScopeID, "overdue-gc-purge"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("overdue-gc-purge was not purged: err=%v", err)
	}
	if row, err := getIdemRow(t, svc, spec.ScopeID, "fresh-inflight"); err != nil || row.Status != idemStatusInFlight {
		t.Fatalf("fresh-inflight = (%+v, %v), want in_flight", row, err)
	}
}
