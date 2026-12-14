package fake

import (
	"context"
	"net"
	"sync"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host"
)

type vmGuestState struct {
	state          string // "running" | "frozen"
	opID           string
	freezeGen      uint64
	lastGen        uint64
	retiredOps     map[string]bool
	manualQuiesced bool
	active         bool
}

func newVMGuestState(restore, restoreUnfrozen bool) *vmGuestState {
	if restore && !restoreUnfrozen {
		return &vmGuestState{
			state:      "frozen",
			opID:       "restored",
			freezeGen:  1,
			lastGen:    1,
			retiredOps: map[string]bool{},
		}
	}
	return &vmGuestState{
		state:      "running",
		retiredOps: map[string]bool{},
	}
}

func (s *vmGuestState) freezeSnapshot() host.GuestFreeze {
	if s.state == "frozen" {
		return host.GuestFreeze{
			Frozen:    true,
			OpID:      s.opID,
			FreezeGen: s.freezeGen,
		}
	}
	return host.GuestFreeze{
		Frozen:    false,
		FreezeGen: s.lastGen,
	}
}

// Guest simulates the in-guest sandbox-agent over in-memory pipes, tracks
// per-VM WorkloadLatch state, and supports adversarial fault injection for
// dropped replies, delayed frames, and uncertain outcomes.
type Guest struct {
	Mu              sync.Mutex
	Activations     []host.GuestActivation
	Execs           []string
	Freezes         []string
	Thaws           []host.GuestThawRequest
	ClockSyncs      []string
	RestoreUnfrozen bool
	OnEffect        func(op string)
	Before          func(op string, resource host.Resource) error
	BeforeCtx       func(ctx context.Context, op string, resource host.Resource) error
	AfterFreeze     func(ctx context.Context, resource host.Resource, opID string, out host.GuestFreeze) error
	AfterThaw       func(ctx context.Context, resource host.Resource, req host.GuestThawRequest, out host.GuestFreeze) error
	OnConnect       func(ctx context.Context, resource host.Resource) (net.Conn, error)
	OnForward       func(ctx context.Context, resource host.Resource, port int) (net.Conn, error)
	Peers           []net.Conn
	vms             map[string]*vmGuestState
}

func (g *Guest) vmLocked(resource host.Resource) *vmGuestState {
	if g.vms == nil {
		g.vms = map[string]*vmGuestState{}
	}
	st, ok := g.vms[resource.VMID]
	if !ok {
		st = newVMGuestState(resource.RestoreDir != "", g.RestoreUnfrozen)
		g.vms[resource.VMID] = st
	}
	return st
}

// InitVM initializes per-VM latch state when the fake backend launches or restores a VM.
func (g *Guest) InitVM(resource host.Resource, restore bool) {
	g.Mu.Lock()
	defer g.Mu.Unlock()
	if g.vms == nil {
		g.vms = map[string]*vmGuestState{}
	}
	g.vms[resource.VMID] = newVMGuestState(restore, g.RestoreUnfrozen)
}

// VerifyRestoredFrozen mirrors SystemAgent(..., restore=true) verifying ping reports frozen==true.
func (g *Guest) VerifyRestoredFrozen(resource host.Resource) error {
	g.Mu.Lock()
	defer g.Mu.Unlock()
	st := g.vmLocked(resource)
	if st.state != "frozen" {
		return errs.Fail(host.ErrIncompatible, "fake.guest.restore_not_frozen")
	}
	return nil
}

// FreezeState returns the current simulated WorkloadLatch state for vmID.
func (g *Guest) FreezeState(vmID string) host.GuestFreeze {
	g.Mu.Lock()
	defer g.Mu.Unlock()
	if g.vms == nil {
		return host.GuestFreeze{}
	}
	st, ok := g.vms[vmID]
	if !ok {
		return host.GuestFreeze{}
	}
	return st.freezeSnapshot()
}

// ForceFrozen sets vmID directly into Frozen state for crash-recovery tests.
func (g *Guest) ForceFrozen(vmID, opID string, gen uint64) {
	g.Mu.Lock()
	defer g.Mu.Unlock()
	if g.vms == nil {
		g.vms = map[string]*vmGuestState{}
	}
	st := g.vms[vmID]
	if st == nil {
		st = newVMGuestState(false, false)
		g.vms[vmID] = st
	}
	st.state = "frozen"
	st.opID = opID
	st.freezeGen = gen
	if gen > st.lastGen {
		st.lastGen = gen
	}
}

func (g *Guest) effectCtx(ctx context.Context, name string, resource host.Resource) error {
	if g.OnEffect != nil {
		g.OnEffect("guest." + name)
	}
	if g.Before != nil {
		if err := g.Before(name, resource); err != nil {
			return err
		}
	}
	if g.BeforeCtx != nil {
		if err := g.BeforeCtx(ctx, name, resource); err != nil {
			return err
		}
	}
	return nil
}

func (g *Guest) Info(ctx context.Context, resource host.Resource) error {
	if err := g.effectCtx(ctx, "info", resource); err != nil {
		return err
	}
	g.Mu.Lock()
	defer g.Mu.Unlock()
	st := g.vmLocked(resource)
	if !st.active || st.manualQuiesced || st.state == "frozen" {
		return errs.Fail(host.ErrConflict, "fake.guest.info.not_ready")
	}
	return nil
}

func (g *Guest) Activate(ctx context.Context, resource host.Resource, activation host.GuestActivation) (host.GuestFreeze, error) {
	if err := g.effectCtx(ctx, "activate", resource); err != nil {
		return host.GuestFreeze{}, err
	}
	g.Mu.Lock()
	defer g.Mu.Unlock()
	st := g.vmLocked(resource)
	if !activation.KeepFrozen && st.state == "frozen" {
		return st.freezeSnapshot(), errs.Fail(host.ErrConflict, "fake.guest.activate.frozen")
	}
	st.active = true
	if activation.KeepFrozen {
		st.manualQuiesced = st.state != "frozen"
	} else {
		st.manualQuiesced = false
	}
	g.Activations = append(g.Activations, activation)
	return st.freezeSnapshot(), nil
}

func (g *Guest) Freeze(ctx context.Context, resource host.Resource, opID string) (host.GuestFreeze, error) {
	if err := g.effectCtx(ctx, "freeze", resource); err != nil {
		return host.GuestFreeze{}, err
	}
	g.Mu.Lock()
	g.Freezes = append(g.Freezes, opID)
	st := g.vmLocked(resource)
	if st.retiredOps[opID] {
		snap := st.freezeSnapshot()
		g.Mu.Unlock()
		return snap, errs.Fail(host.ErrConflict, "fake.guest.freeze.retired")
	}
	var out host.GuestFreeze
	switch {
	case st.state == "frozen" && st.opID == opID:
		out = st.freezeSnapshot()
	case st.state == "frozen" && st.opID == "template-prepare":
		st.opID = opID
		out = st.freezeSnapshot()
	case st.state == "frozen":
		snap := st.freezeSnapshot()
		g.Mu.Unlock()
		return snap, errs.Fail(host.ErrConflict, "fake.guest.freeze.conflict")
	default:
		st.lastGen++
		st.state = "frozen"
		st.opID = opID
		st.freezeGen = st.lastGen
		out = st.freezeSnapshot()
	}
	afterHook := g.AfterFreeze
	g.Mu.Unlock()

	if afterHook != nil {
		if err := afterHook(ctx, resource, opID, out); err != nil {
			return host.GuestFreeze{}, err
		}
	}
	return out, nil
}

func (g *Guest) Thaw(ctx context.Context, resource host.Resource, req host.GuestThawRequest) (host.GuestFreeze, error) {
	if err := g.effectCtx(ctx, "thaw", resource); err != nil {
		return host.GuestFreeze{}, err
	}
	g.Mu.Lock()
	g.Thaws = append(g.Thaws, req)
	st := g.vmLocked(resource)
	var out host.GuestFreeze
	var err error
	switch {
	case req.Abort:
		switch {
		case st.state == "running":
			st.retiredOps[req.OpID] = true
			out = host.GuestFreeze{
				Frozen:    false,
				FreezeGen: st.lastGen,
			}
		case st.state == "frozen" && st.opID == req.OpID:
			gen := st.freezeGen
			st.state = "running"
			st.opID = ""
			st.retiredOps[req.OpID] = true
			out = host.GuestFreeze{
				Frozen:    false,
				FreezeGen: gen,
			}
		default:
			st.retiredOps[req.OpID] = true
			out = st.freezeSnapshot()
			err = errs.Fail(host.ErrConflict, "fake.guest.thaw.abort_conflict")
		}
	case req.Reclaim:
		switch {
		case st.state == "frozen" && st.freezeGen == req.FreezeGen:
			oldOp := st.opID
			gen := st.freezeGen
			st.state = "running"
			st.opID = ""
			if oldOp != "" {
				st.retiredOps[oldOp] = true
			}
			out = host.GuestFreeze{
				Frozen:    false,
				FreezeGen: gen,
			}
		case st.state == "running" && req.FreezeGen > 0 && st.lastGen == req.FreezeGen:
			out = host.GuestFreeze{
				Frozen:    false,
				FreezeGen: req.FreezeGen,
			}
		default:
			out = st.freezeSnapshot()
			err = errs.Fail(host.ErrConflict, "fake.guest.thaw.reclaim_conflict")
		}
	default:
		switch {
		case st.state == "frozen" && st.opID == req.OpID && st.freezeGen == req.FreezeGen:
			gen := st.freezeGen
			st.state = "running"
			st.opID = ""
			st.retiredOps[req.OpID] = true
			out = host.GuestFreeze{
				Frozen:    false,
				FreezeGen: gen,
			}
		case st.state == "running" && st.retiredOps[req.OpID] && st.lastGen == req.FreezeGen:
			out = host.GuestFreeze{
				Frozen:    false,
				FreezeGen: req.FreezeGen,
			}
		default:
			out = st.freezeSnapshot()
			err = errs.Fail(host.ErrConflict, "fake.guest.thaw.conflict")
		}
	}
	afterHook := g.AfterThaw
	g.Mu.Unlock()

	if err != nil {
		return out, err
	}
	if afterHook != nil {
		if hookErr := afterHook(ctx, resource, req, out); hookErr != nil {
			return host.GuestFreeze{}, hookErr
		}
	}
	return out, nil
}

func (g *Guest) SyncClock(ctx context.Context, resource host.Resource) error {
	if err := g.effectCtx(ctx, "clock_sync", resource); err != nil {
		return err
	}
	g.Mu.Lock()
	g.ClockSyncs = append(g.ClockSyncs, resource.VMID)
	g.Mu.Unlock()
	return nil
}

func (g *Guest) PrepareTemplate(ctx context.Context, resource host.Resource) error {
	if err := g.effectCtx(ctx, "prepare", resource); err != nil {
		return err
	}
	g.Mu.Lock()
	defer g.Mu.Unlock()
	st := g.vmLocked(resource)
	st.manualQuiesced = true
	if st.state != "frozen" {
		st.lastGen++
		st.state = "frozen"
		st.opID = "template-prepare"
		st.freezeGen = st.lastGen
	}
	return nil
}

func (g *Guest) Exec(ctx context.Context, resource host.Resource, command string) error {
	if err := g.effectCtx(ctx, "exec", resource); err != nil {
		return err
	}
	g.Mu.Lock()
	g.Execs = append(g.Execs, command)
	g.Mu.Unlock()
	return nil
}

func (g *Guest) Connect(ctx context.Context, resource host.Resource) (net.Conn, error) {
	if err := g.effectCtx(ctx, "connect", resource); err != nil {
		return nil, err
	}
	if g.OnConnect != nil {
		return g.OnConnect(ctx, resource)
	}
	one, two := net.Pipe()
	g.Mu.Lock()
	g.Peers = append(g.Peers, two)
	g.Mu.Unlock()
	return one, nil
}

func (g *Guest) Forward(ctx context.Context, resource host.Resource, port int) (net.Conn, error) {
	if g.OnEffect != nil {
		g.OnEffect("guest.forward")
	}
	if g.OnForward != nil {
		return g.OnForward(ctx, resource, port)
	}
	return g.Connect(ctx, resource)
}

func (g *Guest) Close() {
	g.Mu.Lock()
	defer g.Mu.Unlock()
	for _, conn := range g.Peers {
		_ = conn.Close()
	}
}
