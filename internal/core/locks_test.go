package core

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
)

func TestSandboxLockHandoffAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		table := NewSandboxLockTable()
		acquire := func(id string) func() {
			release, err := table.Acquire(t.Context(), id)
			if err != nil {
				t.Fatal(err)
			}
			return release
		}
		first := acquire("a")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		waiting := make(chan error, 1)
		go func() {
			_, err := table.Acquire(ctx, "a")
			waiting <- err
		}()
		synctest.Wait()
		acquire("b")()
		cancel()
		if err := <-waiting; !errors.Is(err, context.Canceled) {
			t.Fatalf("waiting acquire: %v", err)
		}

		next := make(chan func(), 1)
		go func() {
			release, err := table.Acquire(t.Context(), "a")
			if err != nil {
				t.Error(err)
			}
			next <- release
		}()
		synctest.Wait()
		if len(next) != 0 {
			t.Fatal("canceled waiter split the lock")
		}
		first()
		second := <-next
		first()
		second()
		if _, err := table.Acquire(ctx, "a"); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled acquire: %v", err)
		}
		if len(table.locks) != 0 {
			t.Fatal("unreferenced locks retained")
		}
	})
}

func admitStream(t *testing.T, gate *AdmissionGate, id string) *WorkloadTicket {
	t.Helper()
	ticket, err := gate.Admit(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ticket.Release)
	return ticket
}

type admissionResult struct {
	ticket *WorkloadTicket
	err    error
}

func heldAdmission(t *testing.T, ctx context.Context, gate *AdmissionGate) <-chan admissionResult {
	t.Helper()
	result := make(chan admissionResult, 1)
	go func() {
		ticket, err := gate.Admit(ctx, "s")
		result <- admissionResult{ticket, err}
	}()
	synctest.Wait()
	if len(result) != 0 {
		t.Fatal("admission bypassed Capture hold")
	}
	return result
}

func TestAdmissionCaptureResumeAndCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := NewAdmissionGate()
		gate.Open("i", "/vsock")
		active := admitStream(t, gate, "s")
		resume := gate.HoldNewAdmissions()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		canceled := heldAdmission(t, ctx, gate)
		waiting := heldAdmission(t, t.Context(), gate)
		cancel()
		if r := <-canceled; !errors.Is(r.err, context.Canceled) || r.ticket != nil {
			t.Fatalf("canceled admission: %+v", r)
		}
		if active.Context.Err() != nil || len(waiting) != 0 {
			t.Fatal("cancellation affected independent streams")
		}
		resume()
		r := <-waiting
		if r.err != nil || r.ticket.InstanceID != "i" || r.ticket.VsockSocketPath != "/vsock" || r.ticket.SandboxID != "s" {
			t.Fatalf("resumed admission: %+v", r)
		}
		r.ticket.Release()
		if r.ticket.Context.Err() == nil || active.Context.Err() != nil || len(gate.current.streams) != 1 {
			t.Fatal("release did not isolate the resumed stream")
		}
	})
}

func TestAdmissionSeverAcrossReopen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := NewAdmissionGate()
		gate.Open("old", "/old")
		active := admitStream(t, gate, "s")
		staleResume := gate.HoldNewAdmissions()
		old := heldAdmission(t, t.Context(), gate)
		gate.CloseAndSever()
		if active.Context.Err() == nil {
			t.Fatal("sever returned with a live stream")
		}
		gate.Open("new", "/new")
		resume := gate.HoldNewAdmissions()
		fresh := heldAdmission(t, t.Context(), gate)
		staleResume()
		synctest.Wait()
		if len(fresh) != 0 {
			t.Fatal("old resume released new hold")
		}
		if r := <-old; r.err == nil || r.ticket != nil {
			t.Fatal("waiter crossed instance boundary")
		}
		resume()
		r := <-fresh
		if r.err != nil || r.ticket.InstanceID != "new" {
			t.Fatalf("new admission: %+v", r)
		}
		r.ticket.Release()
	})
}

func TestAdmissionResumeRacingSever(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := NewAdmissionGate()
		gate.Open("i", "/vsock")
		resume := gate.HoldNewAdmissions()
		waiting := heldAdmission(t, t.Context(), gate)
		go resume()
		gate.CloseAndSever()
		r := <-waiting
		// Either the waiter lost admission, or sever had to observe its registration.
		if r.ticket == nil {
			if r.err == nil {
				t.Fatal("missing admission result")
			}
			return
		}
		defer r.ticket.Release()
		if r.err != nil || r.ticket.Context.Err() == nil {
			t.Fatal("stream escaped concurrent sever")
		}
	})
}

func TestAdmissionRegistryShutdown(t *testing.T) {
	r := NewAdmissionRegistry()
	removed := r.GetOrCreate("a")
	removed.Open("old", "/old")
	old := admitStream(t, removed, "a")
	r.CloseAndRemove("a")
	if _, ok := r.Get("a"); ok || old.Context.Err() == nil {
		t.Fatal("removed gate still active")
	}
	a, b := r.GetOrCreate("a"), r.GetOrCreate("b")
	a.Open("first", "/a")
	b.Open("second", "/b")
	first, second := admitStream(t, a, "a"), admitStream(t, b, "b")
	r.CloseAll()
	if first.Context.Err() == nil || second.Context.Err() == nil {
		t.Fatal("shutdown left active streams")
	}
	for _, gate := range []*AdmissionGate{removed, a, b, r.GetOrCreate("late")} {
		gate.Open("late", "/late")
		if _, ok := gate.InstanceID(); ok {
			t.Fatal("retired gate reopened")
		}
		if ticket, err := gate.Admit(t.Context(), "late"); ticket != nil || err == nil {
			t.Fatal("admitted after shutdown")
		}
	}
	r.CloseAll()
}
