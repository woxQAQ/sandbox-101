package core

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

func persistedBox(t *testing.T, s *Service, id string) store.SandboxRecord {
	t.Helper()
	var rec store.SandboxRecord
	sourceOK(t, s.db.ReadTx(t.Context(), func(r store.Reader) error {
		var err error
		rec, err = r.GetSandbox("a", id)
		return err
	}))
	if rec.PendingOp != store.PendingOpNone {
		t.Fatalf("left pending %s on %s", rec.PendingOp, id)
	}
	return rec
}

func (h *lifecycleHost) checkTransition(t *testing.T, box types.Sandbox, state types.SandboxState, rev uint64) store.SandboxRecord {
	t.Helper()
	rec := persistedBox(t, h.service, box.ID)
	if box.State != state || box.Revision != rev || rec.Sandbox.State != state || rec.Sandbox.Revision != rev {
		t.Fatalf("want %s rev %d, returned %s rev %d, stored %s rev %d", state, rev, box.State, box.Revision, rec.Sandbox.State, rec.Sandbox.Revision)
	}
	return rec
}

func coldSandbox(t *testing.T, s *Service, h *lifecycleHost, req types.CreateSandboxRequest) types.Sandbox {
	t.Helper()
	box, err := s.CreateSandbox(t.Context(), "a", "cold", req)
	sourceOK(t, err)
	h.checkTransition(t, box, types.SandboxStateRunning, 1)
	h.expect(t, "prepare", "start", "bind", "clock", "reseed", "activate")
	if box.Source != req.Source || box.Shape != req.Shape || h.activation.CAPEM != h.ping.CAPEM || h.activation.SandboxID != box.ID {
		t.Fatal("cold launch lost boot or activation inputs")
	}
	return box
}

func access(id string) WorkloadAccessRequest {
	return WorkloadAccessRequest{
		Namespace: "a",
		SandboxID: id,
		Action:    types.ActionSessionOpen,
	}
}

func liveTicket(t *testing.T, s *Service, h *lifecycleHost, id string) *WorkloadTicket {
	t.Helper()
	ticket, err := s.AcquireWorkloadTicket(t.Context(), access(id))
	sourceOK(t, err)
	t.Cleanup(ticket.Release)
	checkTicket(t, ticket, h, id)
	h.streams = append(h.streams, ticket)
	return ticket
}

func checkTicket(t *testing.T, ticket *WorkloadTicket, h *lifecycleHost, id string) {
	t.Helper()
	b := h.binding
	if ticket.Context.Err() != nil || ticket.SandboxID != id || b.SandboxID != id || b.Namespace != "a" {
		t.Fatal("ticket or binding is inactive or belongs to another sandbox")
	}
	if ticket.InstanceID != b.InstanceID || ticket.VsockSocketPath != b.Endpoint.SocketPath {
		t.Fatalf("ticket for %s/%s does not reach live binding %s/%s", ticket.SandboxID, ticket.InstanceID, b.SandboxID, b.InstanceID)
	}
}

func pauseBox(t *testing.T, s *Service, h *lifecycleHost, box types.Sandbox) store.SandboxRecord {
	t.Helper()
	paused, err := s.PauseSandbox(t.Context(), "a", "pause", types.PauseSandboxRequest{
		SandboxID:        box.ID,
		ExpectedRevision: box.Revision,
	})
	sourceOK(t, err)
	h.expect(t, "revoke", "freeze", "pause", "save", "seal", "destroy", "remove-volume")
	h.streams = nil
	rec := h.checkTransition(t, paused, types.SandboxStatePaused, box.Revision+1)
	if rec.SleepSnapshotID == "" {
		t.Fatal("paused without a sleep snapshot")
	}
	return rec
}

func TestLifecycleRunning(t *testing.T) {
	s, h, req := newLifecycle(t)
	ctx := t.Context()
	box := coldSandbox(t, s, h, req)
	stream := liveTicket(t, s, h, box.ID)
	before := persistedBox(t, s, box.ID)
	capacity := s.ledger.Snapshot()
	policy := types.EgressSpec{
		AllowedHosts: []string{"api.example.com"},
	}
	renew := types.RenewSandboxRequest{
		SandboxID:        box.ID,
		ExpectedRevision: 2,
		TTLSeconds:       7200,
	}
	update := types.SetEgressRequest{
		SandboxID:        box.ID,
		ExpectedRevision: 2,
		Egress:           policy,
	}
	_, err := s.RenewSandbox(ctx, "a", "stale-renew", renew)
	sourceCode(t, err, types.ErrCodeConflict)
	_, err = s.SetEgress(ctx, "a", "stale-update", update)
	sourceCode(t, err, types.ErrCodeConflict)
	_, err = s.PauseSandbox(ctx, "a", "stale-pause", types.PauseSandboxRequest{
		SandboxID:        box.ID,
		ExpectedRevision: 2,
	})
	sourceCode(t, err, types.ErrCodeConflict)
	sourceCode(t, s.DestroySandbox(ctx, "a", "stale-destroy", types.DestroySandboxRequest{
		SandboxID:        box.ID,
		ExpectedRevision: 2,
	}), types.ErrCodeConflict)
	if !reflect.DeepEqual(before, persistedBox(t, s, box.ID)) || capacity != s.ledger.Snapshot() {
		t.Fatal("CAS rejection mutated sandbox or capacity")
	}
	checkTicket(t, stream, h, box.ID)
	h.expect(t)
	renew.ExpectedRevision = 1
	renewed, err := s.RenewSandbox(ctx, "a", "renew", renew)
	sourceOK(t, err)
	rec := h.checkTransition(t, renewed, types.SandboxStateRunning, 2)
	if !renewed.ExpiresAt.After(box.ExpiresAt) || rec.TTLSeconds != renew.TTLSeconds || !rec.Sandbox.ExpiresAt.Equal(renewed.ExpiresAt) {
		t.Fatal("renewal did not persist lease extension")
	}
	h.expect(t)
	changed, err := s.SetEgress(ctx, "a", "update", update)
	sourceOK(t, err)
	rec = h.checkTransition(t, changed, types.SandboxStateRunning, 3)
	h.expect(t, "update")
	if h.update.SandboxID != box.ID || h.update.InstanceID != stream.InstanceID || !slices.Equal(h.update.Egress.AllowedHosts, policy.AllowedHosts) || !slices.Equal(rec.Sandbox.AllowedHosts, policy.AllowedHosts) {
		t.Fatal("running policy and live binding diverged")
	}
	checkTicket(t, stream, h, box.ID)
	liveTicket(t, s, h, box.ID)
	destroyRunning(t, s, h, changed)
}

func destroyRunning(t *testing.T, s *Service, h *lifecycleHost, box types.Sandbox) {
	t.Helper()
	ctx := t.Context()
	req := types.DestroySandboxRequest{
		SandboxID:        box.ID,
		ExpectedRevision: box.Revision,
	}
	sourceOK(t, s.DestroySandbox(ctx, "a", "destroy", req))
	h.expect(t, "revoke", "destroy", "remove-volume")
	dead := persistedBox(t, s, box.ID)
	if dead.Sandbox.State != types.SandboxStateDestroyed || dead.Sandbox.Revision != box.Revision+1 || s.ledger.Snapshot().Committed.VCPUs != 0 {
		t.Fatal("destroy did not terminate and release the instance")
	}
	sourceCode(t, s.DestroySandbox(ctx, "a", "stale-after-destroy", req), types.ErrCodeConflict)
	req.ExpectedRevision = dead.Sandbox.Revision
	sourceOK(t, s.DestroySandbox(ctx, "a", "again", req))
	_, err := s.AcquireWorkloadTicket(ctx, access(box.ID))
	sourceCode(t, err, types.ErrCodeConflict)
	if !reflect.DeepEqual(dead, persistedBox(t, s, box.ID)) {
		t.Fatal("repeated destroy mutated tombstone")
	}
	h.expect(t)
}

func TestLifecycleSleepPolicyAndResume(t *testing.T) {
	s, h, req := newLifecycle(t)
	ctx := t.Context()
	req.Lifecycle.WakeOnAccess = false
	box := coldSandbox(t, s, h, req)
	old := liveTicket(t, s, h, box.ID)
	paused := pauseBox(t, s, h, box)
	wake := access(box.ID)
	wake.AllowWakeOnAccess = true
	_, err := s.AcquireWorkloadTicket(ctx, wake)
	sourceCode(t, err, types.ErrCodeConflict)
	resume := types.ResumeSandboxRequest{
		SandboxID:        box.ID,
		ExpectedRevision: 1,
	}
	_, err = s.ResumeSandbox(ctx, "a", "stale", resume)
	sourceCode(t, err, types.ErrCodeConflict)
	if !reflect.DeepEqual(paused, persistedBox(t, s, box.ID)) {
		t.Fatal("rejected wake modified paused sandbox")
	}
	h.expect(t)
	policy := h.sealedPolicy(t)
	changed, err := s.SetEgress(ctx, "a", "offline", types.SetEgressRequest{
		SandboxID:        box.ID,
		ExpectedRevision: 2,
		Egress:           policy,
	})
	sourceOK(t, err)
	rec := h.checkTransition(t, changed, types.SandboxStatePaused, 3)
	if rec.SleepSnapshotID != paused.SleepSnapshotID || !bytes.Equal(rec.SealedBlob, policy.SealedBlob) {
		t.Fatal("offline update lost snapshot or credentials")
	}
	h.expect(t)
	resume.ExpectedRevision = 3
	running, err := s.ResumeSandbox(ctx, "a", "resume", resume)
	sourceOK(t, err)
	rec = h.checkTransition(t, running, types.SandboxStateRunning, 4)
	h.expect(t, "clone", "restore", "bind", "resume", "clock", "reseed", "activate")
	ticket := liveTicket(t, s, h, box.ID)
	if ticket.InstanceID == old.InstanceID || !h.activation.ResetWorkloads || h.activation.ResetIdentity || !reflect.DeepEqual(h.binding.Egress, policy) {
		t.Fatal("resume reused instance, reset identity, or lost hygiene or egress policy")
	}
	dir, err := h.Layout().SnapshotDir(paused.SleepSnapshotID)
	sourceOK(t, err)
	if rec.SleepSnapshotID != "" {
		t.Fatal("resume retained sleep snapshot ownership")
	}
	// The restored instance pins memory-ranges until its physical release.
	sourceOK(t, s.ReclaimDeletingSources(ctx))
	_, err = os.Stat(dir)
	sourceOK(t, err)
	sourceOK(t, s.db.ReadTx(ctx, func(r store.Reader) error {
		snap, err := r.GetInternalSnapshot(paused.SleepSnapshotID)
		if err != nil {
			return err
		}
		if snap.Snapshot.State != types.SnapshotStateDeleting {
			return errors.New("sleep snapshot is still reusable")
		}
		return nil
	}))
	destroyRunning(t, s, h, running)
	if _, err = os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("sleep snapshot survived instance release: %v", err)
	}
}

func TestLifecycleSnapshotSources(t *testing.T) {
	s, h, req := newLifecycle(t)
	ctx := t.Context()
	parent := coldSandbox(t, s, h, req)
	snap, err := s.CaptureSnapshot(ctx, "a", "capture", types.CaptureSnapshotRequest{
		SandboxID: parent.ID,
	})
	sourceOK(t, err)
	h.expect(t, "freeze", "pause", "save", "seal", "resume", "thaw")
	paused := pauseBox(t, s, h, parent)
	req.Source = types.SandboxSource{
		Kind: types.SandboxSourceSnapshot,
		ID:   paused.SleepSnapshotID,
	}
	capacity := s.ledger.Snapshot()
	_, err = s.CreateSandbox(ctx, "a", "hidden", req)
	sourceCode(t, err, types.ErrCodeNotFound)
	req.Source.ID = snap.ID
	_, err = s.CreateSandbox(ctx, "other", "foreign", req)
	sourceCode(t, err, types.ErrCodeNotFound)
	wrong := req
	wrong.Shape.VCPUs++
	_, err = s.CreateSandbox(ctx, "a", "shape", wrong)
	sourceCode(t, err, types.ErrCodeInvalidInput)
	h.fingerprint = "different-host"
	_, err = s.CreateSandbox(ctx, "a", "incompatible", req)
	sourceCode(t, err, types.ErrCodeIncompatible)
	h.fingerprint = snap.CompatFingerprint
	h.expect(t)
	if capacity != s.ledger.Snapshot() {
		t.Fatal("rejected snapshot creation consumed capacity")
	}
	child, err := s.CreateSandbox(ctx, "a", "child", req)
	sourceOK(t, err)
	h.expect(t, "clone", "restore", "bind", "resume", "clock", "reseed", "activate")
	h.checkTransition(t, child, types.SandboxStateRunning, 1)
	if child.Source != req.Source || child.Shape != snap.Shape {
		t.Fatal("snapshot source or shape changed")
	}
	if !h.activation.ResetIdentity || !h.activation.ResetWorkloads || h.activation.SandboxID != child.ID {
		t.Fatal("snapshot child did not receive independent identity and workload reset")
	}
	liveTicket(t, s, h, child.ID)
	sourceCode(t, s.DeleteSnapshot(ctx, "a", "referenced", types.DeleteSnapshotRequest{
		SnapshotID: snap.ID,
	}), types.ErrCodeConflict)
}

func TestLifecycleConcurrentWake(t *testing.T) {
	s, h, req := newLifecycle(t)
	box := coldSandbox(t, s, h, req)
	old := liveTicket(t, s, h, box.ID)
	pauseBox(t, s, h, box)
	wake := access(box.ID)
	_, err := s.AcquireWorkloadTicket(t.Context(), wake)
	sourceCode(t, err, types.ErrCodeForbidden)
	wake.AllowWakeOnAccess = true
	foreign := wake
	foreign.Namespace = "other"
	_, err = s.AcquireWorkloadTicket(t.Context(), foreign)
	sourceCode(t, err, types.ErrCodeNotFound)
	h.expect(t)
	const n = 16
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	start := make(chan struct{})
	var group, ready sync.WaitGroup
	ready.Add(n)
	results := make([]admissionResult, n)
	for i := range results {
		group.Go(func() {
			ready.Done()
			<-start
			results[i].ticket, results[i].err = s.AcquireWorkloadTicket(ctx, wake)
		})
	}
	ready.Wait()
	close(start)
	group.Wait()
	h.expect(t, "clone", "restore", "bind", "resume", "clock", "reseed", "activate")
	for _, r := range results {
		sourceOK(t, r.err)
		defer r.ticket.Release()
		checkTicket(t, r.ticket, h, box.ID)
		if r.ticket.InstanceID == old.InstanceID {
			t.Fatal("wake admitted old instance")
		}
		h.streams = append(h.streams, r.ticket)
	}
	running, err := s.GetSandbox(ctx, "a", box.ID)
	sourceOK(t, err)
	h.checkTransition(t, running, types.SandboxStateRunning, 3)
	destroyRunning(t, s, h, running)
}

func TestLifecycleCorruptSleepSnapshot(t *testing.T) {
	s, h, req := newLifecycle(t)
	box := coldSandbox(t, s, h, req)
	paused := pauseBox(t, s, h, box)
	before := s.ledger.Snapshot()
	dir, err := h.Layout().SnapshotDir(paused.SleepSnapshotID)
	sourceOK(t, err)
	// Preserve size and read-only mode so only content verification catches corruption.
	path := filepath.Join(dir, "memory-ranges")
	data, err := os.ReadFile(path)
	sourceOK(t, err)
	data[0] ^= 1
	sourceOK(t, os.Chmod(path, 0o600))
	sourceOK(t, os.WriteFile(path, data, 0o600))
	sourceOK(t, os.Chmod(path, 0o400))
	_, err = s.ResumeSandbox(t.Context(), "a", "corrupt", types.ResumeSandboxRequest{
		SandboxID:        box.ID,
		ExpectedRevision: paused.Sandbox.Revision,
	})
	sourceCode(t, err, types.ErrCodeIncompatible)
	h.expect(t)
	sourceOK(t, h.closed(box.ID))
	if before != s.ledger.Snapshot() || !reflect.DeepEqual(paused, persistedBox(t, s, box.ID)) {
		t.Fatal("failed verification changed paused state or capacity")
	}
}

func TestLifecycleInterruptedActivation(t *testing.T) {
	s, h, req := newLifecycle(t)
	box := coldSandbox(t, s, h, req)
	paused := pauseBox(t, s, h, box)
	before := s.ledger.Snapshot()
	resume := types.ResumeSandboxRequest{
		SandboxID:        box.ID,
		ExpectedRevision: paused.Sandbox.Revision,
	}
	h.activateErr = context.DeadlineExceeded
	_, err := s.ResumeSandbox(t.Context(), "a", "interrupted", resume)
	sourceCode(t, err, types.ErrCodeOutcomeUnknown)
	h.expect(t, "clone", "restore", "bind", "resume", "clock", "reseed", "activate", "revoke", "destroy", "remove-volume")
	sourceOK(t, h.closed(box.ID))
	after := persistedBox(t, s, box.ID)
	if after.Sandbox.State != types.SandboxStatePaused || after.SleepSnapshotID != paused.SleepSnapshotID || before != s.ledger.Snapshot() {
		t.Fatal("failed activation leaked the new instance or lost the recovery snapshot")
	}
	h.activateErr = nil
	_, err = s.ResumeSandbox(t.Context(), "a", "interrupted", resume)
	sourceCode(t, err, types.ErrCodeOutcomeUnknown)
	if types.ToAPIError(err, "").TargetID != box.ID {
		t.Fatal("replay lost the recovery target")
	}
	h.expect(t)
}

func TestLifecycleBindFailure(t *testing.T) {
	s, h, req := newLifecycle(t)
	before := s.ledger.Snapshot()
	h.bindErr = types.NewError(types.ErrCodeUnavailable, "bind", "", nil)
	_, err := s.CreateSandbox(t.Context(), "a", "retry", req)
	sourceCode(t, err, types.ErrCodeUnavailable)
	h.expect(t, "prepare", "start", "bind", "revoke", "destroy", "remove-volume")
	sourceOK(t, h.closed(h.binding.SandboxID))
	if before != s.ledger.Snapshot() {
		t.Fatal("failed bind leaked capacity")
	}
	h.bindErr = nil
	box, err := s.CreateSandbox(t.Context(), "a", "retry", req)
	sourceOK(t, err)
	h.checkTransition(t, box, types.SandboxStateRunning, 1)
	liveTicket(t, s, h, box.ID)
}

func (h *lifecycleHost) sealedPolicy(t *testing.T) types.EgressSpec {
	t.Helper()
	host := "git.example.com"
	bundle := types.SecretBundle{
		Rules: []types.SecretRule{
			{
				Host:   host,
				Kind:   types.SecretInjectionHeader,
				Header: "X-Token",
				Value:  "test",
			},
		},
	}
	blob, err := types.SealSecretBundle(h.ping.PublicKey, bundle, []byte("a"))
	sourceOK(t, err)
	return types.EgressSpec{
		AllowedHosts: []string{host},
		SealedBlob:   blob,
	}
}
