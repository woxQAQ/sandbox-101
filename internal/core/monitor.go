package core

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

// InstanceFailureHandler runs with the watch context, canceled by Unwatch or Close.
type InstanceFailureHandler func(ctx context.Context, sandboxID, instanceID, reason string)

// InstanceMonitor tracks the current execution of each running sandbox.
type InstanceMonitor struct {
	rt        runtime.Manager
	interval  time.Duration
	onFailure InstanceFailureHandler
	mu        sync.Mutex
	watches   map[string]*instanceWatch // nil after Close
	workers   sync.WaitGroup
}

type instanceWatch struct {
	id     string
	cancel context.CancelFunc
}

const livenessFailure = "instance liveness verification failed"

func NewInstanceMonitor(rt runtime.Manager, interval time.Duration, onFailure InstanceFailureHandler) *InstanceMonitor {
	if interval <= 0 {
		interval = DefaultMonitorInterval
	}
	return &InstanceMonitor{
		rt:        rt,
		interval:  interval,
		onFailure: onFailure,
		watches:   make(map[string]*instanceWatch),
	}
}

// Watch replaces any previous watch for sandboxID.
func (m *InstanceMonitor) Watch(sandboxID string, inst store.InstanceRecord) {
	m.watch(context.Background(), sandboxID, inst)
}

func (m *InstanceMonitor) watch(previous context.Context, sandboxID string, inst store.InstanceRecord) {
	receipt, _ := decodeReceipt(inst)
	m.mu.Lock()
	defer m.mu.Unlock()
	// A successful recheck must not resurrect a superseded watch.
	if m.watches == nil || previous.Err() != nil {
		return
	}
	if old := m.watches[sandboxID]; old != nil {
		old.cancel()
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := &instanceWatch{
		id:     inst.ID,
		cancel: cancel,
	}
	m.watches[sandboxID] = w
	m.workers.Go(func() {
		defer cancel()
		m.probe(ctx, sandboxID, w.id, receipt)
		m.mu.Lock()
		if m.watches[sandboxID] == w {
			delete(m.watches, sandboxID)
		}
		m.mu.Unlock()
	})
}

func (m *InstanceMonitor) probe(ctx context.Context, sandboxID, instanceID string, receipt *runtime.InstanceReceipt) {
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if instanceRunning(ctx, m.rt, receipt) {
				continue
			}
			if ctx.Err() == nil {
				m.onFailure(ctx, sandboxID, instanceID, livenessFailure)
			}
			return
		}
	}
}

func verifyReceipt(inst store.InstanceRecord, receipt *runtime.InstanceReceipt) error {
	if receipt == nil {
		return errors.New("missing VMM receipt")
	}
	if err := receipt.Validate(); err != nil {
		return err
	}
	if receipt.InstanceID != inst.ID || receipt.CgroupPath != inst.CgroupPath || receipt.BootID != inst.BootID {
		return errors.New("VMM receipt does not match reservation")
	}
	return nil
}

func decodeReceipt(inst store.InstanceRecord) (*runtime.InstanceReceipt, error) {
	var receipt runtime.InstanceReceipt
	if err := json.Unmarshal(inst.Receipt, &receipt); err != nil {
		return nil, err
	}
	if err := verifyReceipt(inst, &receipt); err != nil {
		return nil, err
	}
	return &receipt, nil
}

func instanceRunning(ctx context.Context, rt runtime.Manager, receipt *runtime.InstanceReceipt) bool {
	if receipt == nil || ctx.Err() != nil {
		return false
	}
	probe, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	result, err := rt.VerifyAndAdopt(probe, *receipt)
	return err == nil && result.State == runtime.VMStateRunning
}

// Unwatch never joins the worker. Its callback may be waiting for L2 or
// calling Unwatch itself.
func (m *InstanceMonitor) Unwatch(sandboxID, instanceID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if w := m.watches[sandboxID]; w != nil && w.id == instanceID {
		delete(m.watches, sandboxID)
		w.cancel()
	}
}

// Close prevents new watches and waits for all probes and callbacks to exit.
func (m *InstanceMonitor) Close() {
	m.mu.Lock()
	for _, w := range m.watches {
		w.cancel()
	}
	m.watches = nil
	m.mu.Unlock()
	m.workers.Wait()
}

// HandleInstanceFailure serializes failure signals with lifecycle transitions.
func (s *Service) HandleInstanceFailure(ctx context.Context, sandboxID, instanceID, reason string) error {
	unlock, err := s.locks.Acquire(ctx, sandboxID)
	if err != nil {
		return err
	}
	defer unlock()
	var box store.SandboxRecord
	var inst store.InstanceRecord
	err = s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		box, err = r.GetSandboxByID(sandboxID)
		if err != nil || box.Sandbox.State != types.SandboxStateRunning {
			return err
		}
		inst, err = r.GetLiveInstanceForSandbox(sandboxID)
		return err
	})
	if isMissing(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if inst.State != store.InstanceStateActive || inst.ID != instanceID {
		return nil
	}
	// Capture can pause vCPUs or interrupt a control ping. Only a probe
	// under L2 observes the VM after the parent has been thawed.
	if reason == livenessFailure {
		if receipt, err := decodeReceipt(inst); err == nil && instanceRunning(ctx, s.cfg.Runtime, receipt) {
			s.monitor.watch(ctx, sandboxID, inst)
			return nil
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.failRunning(ctx, box.Sandbox, inst.ID, reason)
}

// failRunning requires L2. The failed transition clears any pending operation
// in the same commit that advances the revision.
func (s *Service) failRunning(ctx context.Context, b types.Sandbox, instanceID, reason string) error {
	// Unwatch can cancel the very callback driving this transition.
	base := context.WithoutCancel(ctx)
	s.monitor.Unwatch(b.ID, instanceID)
	s.gates.GetOrCreate(b.ID).CloseAndSever()
	s.autoRenew.Forget(b.ID)
	revoke, cancel := context.WithTimeout(base, 10*time.Second)
	_, revokeErr := s.cfg.Egress.RevokeEgress(revoke, protocol.RevokeEgressRequest{
		SandboxID:  b.ID,
		InstanceID: instanceID,
	})
	cancel()

	// Even if the proxy is unreachable, remove the VM's transport and keep
	// capacity charged until physical teardown is confirmed.
	cleanup, cancel := context.WithTimeout(base, time.Minute)
	defer cancel()
	now := s.cfg.Clock()
	err := s.ledger.write(cleanup, s.db, nil, func(tx store.Tx) error {
		if err := tx.MarkInstanceReleasing(instanceID, now); err != nil {
			return err
		}
		_, err := tx.CommitSandboxTransition(store.SandboxTransitionUpdate{
			Namespace:        b.Namespace,
			SandboxID:        b.ID,
			ExpectedRevision: b.Revision,
			NextState:        types.SandboxStateFailed,
			FailureReason:    reason,
			UpdatedAt:        now,
		})
		return err
	})
	if err != nil {
		return errors.Join(revokeErr, err)
	}
	return errors.Join(revokeErr, s.TeardownReleasingInstance(cleanup, store.InstanceRecord{
		ID: instanceID,
	}))
}
