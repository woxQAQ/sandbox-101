package store

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/types"
)

var (
	epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	small = types.Shape{
		VCPUs:     2,
		MemoryMiB: 512,
		DiskMiB:   4,
	}
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func expectCode(t *testing.T, err error, code types.ErrorCode) {
	t.Helper()
	if e, ok := types.AsDomainError(err); !ok || e.Code != code {
		t.Fatalf("expected %s, got %v", code, err)
	}
}

func openTestStore(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(t.Context(), Config{
		Path: path,
	})
	must(t, err)
	t.Cleanup(func() {
		must(t, s.Close())
	})
	return s
}

func newTestStore(t *testing.T) *Store {
	t.Helper()
	s := openTestStore(t, filepath.Join(t.TempDir(), "node ?.db"))
	must(t, s.WriteTx(t.Context(), func(tx Tx) error {
		if err := tx.CreateImage(ImageRecord{
			Image: types.Image{
				Digest:    "root",
				State:     types.ImageStateImporting,
				CreatedAt: epoch,
			},
		}); err != nil {
			return err
		}
		return tx.MarkImageReady(ImageReadyUpdate{
			Digest:    "root",
			SizeBytes: 101,
			UpdatedAt: epoch,
		})
	}))
	return s
}

func box(id string) SandboxRecord {
	return SandboxRecord{
		BaseImageDigest: "root",
		TTLSeconds:      3600,
		Sandbox: types.Sandbox{
			Namespace: "a",
			ID:        id,
			State:     types.SandboxStateRunning,
			Shape:     small,
			Source: types.SandboxSource{
				Kind: types.SandboxSourceImage,
				ID:   "root",
			},
			Lifecycle: types.LifecyclePolicy{
				OnExpire: types.ExpireActionDestroy,
			},
			CreatedAt: epoch,
			UpdatedAt: epoch,
			ExpiresAt: epoch.Add(time.Hour),
		},
	}
}

func carrier(id, owner string) InstanceRecord {
	return InstanceRecord{
		ID:          id,
		SandboxID:   owner,
		State:       InstanceStateStarting,
		ImageDigest: "root",
		Shape:       small,
		CgroupPath:  "/silo/" + id,
		CreatedAt:   epoch,
		UpdatedAt:   epoch,
	}
}

func capture(id, internal string) SnapshotRecord {
	return SnapshotRecord{
		InternalSandboxID: internal,
		Snapshot: types.Snapshot{
			Namespace:       "a",
			ID:              id,
			SourceSandboxID: "parent",
			ImageDigest:     "root",
			Shape:           small,
			State:           types.SnapshotStateReady,
			CreatedAt:       epoch,
			SizeBytes:       73,
		},
		UpdatedAt: epoch,
	}
}

func TestConcurrentRenewalKeepsSnapshotIsolation(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	s := openTestStore(t, path)
	other := openTestStore(t, path)
	must(t, s.WriteTx(ctx, func(tx Tx) error {
		must(t, tx.CreateImage(ImageRecord{
			Image: types.Image{
				Digest: "root",
				State:  types.ImageStateReady,
			},
		}))
		parent := box("parent")
		parent.Sandbox.State = types.SandboxStateCreating
		parent.PendingOp = PendingOpCreate
		must(t, tx.CreateSandbox(parent))
		_, err := tx.CommitSandboxTransition(SandboxTransitionUpdate{
			Namespace: "a",
			SandboxID: "parent",
			NextState: types.SandboxStateRunning,
			UpdatedAt: epoch,
		})
		must(t, err)
		return tx.CreateSnapshot(capture("online", ""))
	}))
	must(t, s.ReadTx(ctx, func(r Reader) error {
		original, err := r.GetSandbox("a", "parent")
		must(t, err)
		if original.Sandbox.Revision != 1 {
			t.Fatal("activation or capture advanced revision")
		}
		results := make(chan error, 2)
		for _, db := range []*Store{s, other} {
			go func() {
				results <- db.WriteTx(ctx, func(tx Tx) error {
					_, err := tx.RenewSandbox(RenewSandboxUpdate{
						Namespace:        "a",
						SandboxID:        "parent",
						ExpectedRevision: 1,
						TTLSeconds:       7200,
						ExpiresAt:        epoch.Add(2 * time.Hour),
						UpdatedAt:        epoch.Add(time.Second),
					})
					return err
				})
			}()
		}
		first, second := <-results, <-results
		if first != nil {
			first, second = second, first
		}
		must(t, first)
		expectCode(t, second, types.ErrCodeConflict)
		again, err := r.GetSandbox("a", "parent")
		must(t, err)
		if again.Sandbox.Revision != original.Sandbox.Revision {
			t.Fatal("reader observed a later commit")
		}
		return nil
	}))
	must(t, s.WriteTx(ctx, func(tx Tx) error {
		u := SetEgressUpdate{
			Namespace: "b",
			SandboxID: "parent",
			UpdatedAt: epoch.Add(time.Minute),
		}
		_, err := tx.SetSandboxEgress(u)
		expectCode(t, err, types.ErrCodeNotFound)
		u.Namespace = "a"
		u.ExpectedRevision = 2
		rec, err := tx.SetSandboxEgress(u)
		must(t, err)
		if rec.Sandbox.Revision != 3 || rec.TTLSeconds != 7200 || !rec.Sandbox.ExpiresAt.Equal(epoch.Add(2*time.Hour)) {
			t.Fatal("lost committed renewal")
		}
		return nil
	}))
}

func TestSandboxTTLWindowValidationAndPreservation(t *testing.T) {
	s := newTestStore(t)
	must(t, s.WriteTx(t.Context(), func(tx Tx) error {
		bad := box("bad")
		bad.TTLSeconds = 0
		expectCode(t, tx.CreateSandbox(bad), types.ErrCodeInvalidInput)
		must(t, tx.CreateSandbox(box("ok")))
		updated, err := tx.RenewSandbox(RenewSandboxUpdate{
			Namespace:        "a",
			SandboxID:        "ok",
			ExpectedRevision: 1,
			TTLSeconds:       1800,
			ExpiresAt:        epoch.Add(30 * time.Minute),
			UpdatedAt:        epoch.Add(time.Second),
		})
		must(t, err)
		if updated.TTLSeconds != 1800 || updated.Sandbox.Revision != 2 {
			t.Fatal("explicit ttl update not persisted")
		}
		kept, err := tx.RenewSandbox(RenewSandboxUpdate{
			Namespace:        "a",
			SandboxID:        "ok",
			ExpectedRevision: 2,
			ExpiresAt:        epoch.Add(time.Hour),
			UpdatedAt:        epoch.Add(2 * time.Second),
		})
		must(t, err)
		if kept.TTLSeconds != 1800 || kept.Sandbox.Revision != 3 {
			t.Fatal("zero ttl renewal overwrote ttl_seconds")
		}
		return nil
	}))
}

func TestSnapshotVisibilityAndSourceProtection(t *testing.T) {
	s := newTestStore(t)
	ctx := t.Context()
	must(t, s.WriteTx(ctx, func(tx Tx) error {
		must(t, tx.CreateSandbox(box("parent")))
		must(t, tx.CreateSnapshot(capture("visible", "")))
		must(t, tx.CreateSnapshot(capture("sleep", "parent")))
		for _, pair := range [][2]string{
			{"a", "sleep"},
			{"b", "visible"},
		} {
			_, err := tx.GetSnapshot(pair[0], pair[1])
			expectCode(t, err, types.ErrCodeNotFound)
			expectCode(t, tx.MarkSnapshotDeleting(pair[0], pair[1], epoch), types.ErrCodeNotFound)
		}
		visible, _, err := tx.ListSnapshots("a", types.ListSnapshotsRequest{
			SourceSandboxID: "parent",
		})
		must(t, err)
		if len(visible) != 1 || visible[0].Snapshot.ID != "visible" {
			t.Fatal("sleep snapshot exposed")
		}
		child := box("child")
		child.Sandbox.Source = types.SandboxSource{
			Kind: types.SandboxSourceSnapshot,
			ID:   "visible",
		}
		child.Sandbox.Namespace = "b"
		expectCode(t, tx.CreateSandbox(child), types.ErrCodeNotFound)
		child.Sandbox.Namespace = "a"
		must(t, tx.CreateSandbox(child))
		expectCode(t, tx.MarkSnapshotDeleting("a", "visible", epoch), types.ErrCodeConflict)
		_, err = tx.MarkImageDeleting("root", epoch)
		expectCode(t, err, types.ErrCodeConflict)
		vm := carrier("vm", "child")
		vm.SourceSnapshotID = "visible"
		must(t, tx.CreateInstance(vm))
		must(t, tx.MarkInstanceReleasing("vm", epoch))
		for _, id := range []string{"child", "parent"} {
			_, err = tx.CommitSandboxTransition(SandboxTransitionUpdate{
				Namespace: "a",
				SandboxID: id,
				NextState: types.SandboxStateDestroyed,
				UpdatedAt: epoch,
			})
			must(t, err)
		}
		expectCode(t, tx.MarkSnapshotDeleting("a", "visible", epoch), types.ErrCodeConflict)
		must(t, tx.MarkInstanceReleased("vm", epoch))
		must(t, tx.MarkSnapshotDeleting("a", "visible", epoch))
		must(t, tx.MarkInternalSnapshotDeleting("sleep", epoch))
		_, err = tx.MarkImageDeleting("root", epoch)
		expectCode(t, err, types.ErrCodeConflict)
		must(t, tx.DeleteSnapshotRecord("sleep"))
		must(t, tx.DeleteSnapshotRecord("visible"))
		_, err = tx.MarkImageDeleting("root", epoch)
		must(t, err)
		return tx.DeleteImageRecord("root")
	}))
}

func TestStandbyInvalidationRollsBackAndKeepsCapacityUntilRelease(t *testing.T) {
	s := newTestStore(t)
	ctx := t.Context()
	must(t, s.WriteTx(ctx, func(tx Tx) error {
		must(t, tx.CreateInstance(carrier("ready", "")))
		must(t, tx.MarkInstanceStandby("ready", nil, epoch))
		return tx.CreateInstance(carrier("booting", ""))
	}))
	abort := errors.New("abort")
	err := s.WriteTx(ctx, func(tx Tx) error {
		_, err := tx.MarkImageDeleting("root", epoch)
		must(t, err)
		return abort
	})
	if !errors.Is(err, abort) {
		t.Fatal(err)
	}
	must(t, s.WriteTx(ctx, func(tx Tx) error {
		before, err := tx.ComputeCapacityLedger()
		must(t, err)
		if before.PreemptibleStandby.VCPUs != 4 {
			t.Fatal("rollback lost standby")
		}
		n, err := tx.MarkImageDeleting("root", epoch)
		must(t, err)
		if n != 2 {
			t.Fatal("incomplete standby teardown")
		}
		expectCode(t, tx.CreateSandbox(box("late")), types.ErrCodeConflict)
		expectCode(t, tx.DeleteImageRecord("root"), types.ErrCodeConflict)
		during, err := tx.ComputeCapacityLedger()
		must(t, err)
		if during.Committed != before.PreemptibleStandby || during.PreemptibleStandby.VCPUs != 0 || during.ImageDiskBytes != 101 {
			t.Fatal("premature quota refund")
		}
		for _, id := range []string{"booting", "ready"} {
			must(t, tx.MarkInstanceReleased(id, epoch))
		}
		must(t, tx.DeleteImageRecord("root"))
		after, err := tx.ComputeCapacityLedger()
		must(t, err)
		if after != (CapacityLedger{}) {
			t.Fatal("capacity remains after physical release")
		}
		return nil
	}))
}

func TestClaimIsIrreversibleAndReleasingStillCharged(t *testing.T) {
	s := newTestStore(t)
	must(t, s.WriteTx(t.Context(), func(tx Tx) error {
		must(t, tx.CreateSandbox(box("owner")))
		must(t, tx.CreateInstance(carrier("old", "")))
		must(t, tx.MarkInstanceStandby("old", nil, epoch))
		claimed, err := tx.ClaimStandbyInstance(ClaimStandbyRequest{
			ImageDigest: "root",
			Shape:       small,
			SandboxID:   "owner",
			UpdatedAt:   epoch,
		})
		must(t, err)
		if claimed.SandboxID != "owner" {
			t.Fatal("missing claim")
		}
		expectCode(t, tx.MarkInstanceStandby("old", nil, epoch), types.ErrCodeConflict)
		must(t, tx.MarkInstanceActive("old", nil, epoch))
		next := carrier("new", "owner")
		expectCode(t, tx.CreateInstance(next), types.ErrCodeConflict)
		must(t, tx.MarkInstanceReleasing("old", epoch))
		must(t, tx.CreateInstance(next))
		ledger, err := tx.ComputeCapacityLedger()
		must(t, err)
		if ledger.Committed.DiskBytes != 8<<20 {
			t.Fatal("replacement hid releasing disk")
		}
		must(t, tx.MarkInstanceReleased("old", epoch))
		expectCode(t, tx.MarkInstanceReleasing("old", epoch), types.ErrCodeConflict)
		live, err := tx.GetLiveInstanceForSandbox("owner")
		must(t, err)
		if live.ID != "new" {
			t.Fatal("wrong owner")
		}
		return nil
	}))
}

func TestRecoveryRetainsCrossedTargetAndReleasesPreEffectKey(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "ledger.db")
	s := openTestStore(t, path)
	req := IdempotencyRecord{
		Namespace:   "a",
		Key:         "k",
		Op:          "create",
		RequestHash: []byte("first"),
		TargetID:    "box1",
		CreatedAt:   epoch,
		UpdatedAt:   epoch,
	}
	must(t, s.WriteTx(ctx, func(tx Tx) error {
		_, reserved, err := tx.ReserveIdempotency(req)
		must(t, err)
		if !reserved {
			t.Fatal("reservation failed")
		}
		different := req
		different.RequestHash = []byte("other")
		_, _, err = tx.ReserveIdempotency(different)
		expectCode(t, err, types.ErrCodeConflict)
		must(t, tx.DeletePreEffectIdempotency("a", "k"))
		_, reserved, err = tx.ReserveIdempotency(different)
		must(t, err)
		if !reserved {
			t.Fatal("key not released")
		}
		must(t, tx.MarkIdempotencyCrossedEffect("a", "k", epoch))
		expectCode(t, tx.DeletePreEffectIdempotency("a", "k"), types.ErrCodeConflict)
		different.Namespace = "b"
		_, reserved, err = tx.ReserveIdempotency(different)
		must(t, err)
		if !reserved {
			t.Fatal("namespace collision")
		}
		return tx.CompleteIdempotency(CompleteIdempotencyUpdate{
			Namespace:    "b",
			Key:          "k",
			ResponseJSON: []byte(`{"ok":true}`),
			UpdatedAt:    epoch,
		})
	}))
	must(t, s.Close())
	s = openTestStore(t, path)
	must(t, s.WriteTx(ctx, func(tx Tx) error {
		n, err := tx.SealCrossedEffectIdempotency(epoch.Add(time.Second))
		must(t, err)
		if n != 1 {
			t.Fatal("wrong recovery set")
		}
		req.RequestHash = []byte("other")
		req.TargetID = "replacement"
		old, reserved, err := tx.ReserveIdempotency(req)
		must(t, err)
		if reserved || old.TargetID != "box1" || old.Phase != IdempotencyOutcomeUnknown || old.ErrorCode != types.ErrCodeOutcomeUnknown {
			t.Fatal("unknown outcome replayed")
		}
		done, err := tx.GetIdempotency("b", "k")
		must(t, err)
		if done.Phase != IdempotencyCompleted || len(done.ResponseJSON) == 0 {
			t.Fatal("lost completed response")
		}
		return nil
	}))
}

func TestResumeDetachesSleepSourceBeforePhysicalCollection(t *testing.T) {
	s := newTestStore(t)
	must(t, s.WriteTx(t.Context(), func(tx Tx) error {
		must(t, tx.CreateSandbox(box("parent")))
		pending, err := tx.SetSandboxPending(SandboxPendingUpdate{
			Namespace:        "a",
			SandboxID:        "parent",
			ExpectedRevision: 1,
			PendingOp:        PendingOpPause,
			UpdatedAt:        epoch,
		})
		must(t, err)
		if pending.Sandbox.Revision != 1 {
			t.Fatal("intent consumed revision")
		}
		_, err = tx.RenewSandbox(RenewSandboxUpdate{
			Namespace:        "a",
			SandboxID:        "parent",
			ExpectedRevision: 1,
			UpdatedAt:        epoch,
		})
		expectCode(t, err, types.ErrCodeConflict)
		must(t, tx.CreateSnapshot(capture("sleep", "parent")))
		transition := SandboxTransitionUpdate{
			Namespace:        "a",
			SandboxID:        "parent",
			ExpectedRevision: 1,
			NextState:        types.SandboxStatePaused,
			SleepSnapshotID:  "sleep",
			UpdatedAt:        epoch,
		}
		paused, err := tx.CommitSandboxTransition(transition)
		must(t, err)
		if paused.PendingOp != PendingOpNone || paused.Sandbox.Revision != 2 {
			t.Fatal("pause did not atomically clear intent")
		}
		expectCode(t, tx.MarkInternalSnapshotDeleting("sleep", epoch), types.ErrCodeConflict)
		vm := carrier("vm", "parent")
		vm.SourceSnapshotID = "sleep"
		must(t, tx.CreateInstance(vm))
		transition.NextState = types.SandboxStateRunning
		transition.SleepSnapshotID = ""
		transition.ExpectedRevision = 2
		_, err = tx.CommitSandboxTransition(transition)
		must(t, err)
		must(t, tx.MarkInternalSnapshotDeleting("sleep", epoch))
		expectCode(t, tx.DeleteSnapshotRecord("sleep"), types.ErrCodeConflict)
		must(t, tx.CreateSnapshot(capture("next", "parent")))
		ledger, err := tx.ComputeCapacityLedger()
		must(t, err)
		if ledger.SnapshotDiskBytes != 146 {
			t.Fatal("lost outstanding sleep storage")
		}
		must(t, tx.MarkInstanceReleasing("vm", epoch))
		must(t, tx.MarkInstanceReleased("vm", epoch))
		return tx.DeleteSnapshotRecord("sleep")
	}))
}

func TestFilteredCursorDoesNotSkipMatchesAcrossBatches(t *testing.T) {
	s := newTestStore(t)
	ctx := t.Context()
	must(t, s.WriteTx(ctx, func(tx Tx) error {
		for i := range 130 {
			rec := box(fmt.Sprintf("box-%03d", i))
			if i == 0 || i == 129 {
				rec.Sandbox.Labels = map[string]string{
					"empty": "",
				}
			}
			must(t, tx.CreateSandbox(rec))
		}
		return nil
	}))
	must(t, s.ReadTx(ctx, func(r Reader) error {
		req := types.ListSandboxesRequest{
			Limit:  1,
			States: []types.SandboxState{types.SandboxStateRunning},
			Labels: map[string]string{
				"empty": "",
			},
		}
		for _, id := range []string{"box-000", "box-129"} {
			rows, next, err := r.ListSandboxes("a", req)
			must(t, err)
			if len(rows) != 1 || rows[0].Sandbox.ID != id {
				t.Fatalf("missing %s", id)
			}
			req.Cursor = next
		}
		if req.Cursor != "" {
			t.Fatal("spurious next page")
		}
		return nil
	}))
}
