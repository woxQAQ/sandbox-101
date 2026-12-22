package core

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// Service is the concrete Engine implementation coordinating store, storage,
// runtime, and silo-egress IPC.
type Service struct {
	cfg       Config
	db        *store.Store
	locks     *SandboxLockTable
	teardowns *SandboxLockTable // independent per-instance locks, acquired after sandbox locks
	gates     *AdmissionRegistry
	idem      *IdempotencyCoordinator
	imports   *ImportCoalescer
	pullQuota *PullQuota
	ledger    *CapacityLedger
	images    sync.Mutex // guards only sub-millisecond catalog commit/DB publish against shared-layer reclamation
	snapshots sync.Mutex // serializes deletion and collection independently of OCI unpack

	monitor    *InstanceMonitor
	wake       flights[struct{}]
	autoRenew  *AutoRenewTracker
	foreground atomic.Int64
	retries    releaseRetries
	standby    *standbyCache

	ownsStore bool
	closeOnce sync.Once
	closeErr  error
}

var _ Engine = (*Service)(nil)

// NewService initializes accounting before any reservations can be made.
func NewService(cfg Config) (*Service, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg.defaults()
	ctx := context.Background()
	ownsStore := cfg.Store == nil
	if ownsStore {
		db, err := store.Open(ctx, store.Config{
			Path:         cfg.StorePath,
			BusyTimeout:  cfg.StoreBusyTimeout,
			ReadPoolSize: cfg.StoreReadPoolSize,
		})
		if err != nil {
			return nil, err
		}
		cfg.Store = db
	}
	policy := standbyPolicy{
		MaxPerTuple: cfg.StandbyMaxPerTuple,
		TotalMax:    cfg.StandbyTotalMax,
		IdleTTL:     cfg.StandbyIdleTTL,
		HeatWindow:  cfg.StandbyHeatWindow,
	}
	s := &Service{
		cfg:       cfg,
		db:        cfg.Store,
		ownsStore: ownsStore,
		locks:     NewSandboxLockTable(),
		teardowns: NewSandboxLockTable(),
		gates:     NewAdmissionRegistry(),
		idem:      NewIdempotencyCoordinator(cfg.Store, cfg.Clock),
		imports:   NewImportCoalescer(),
		pullQuota: NewPullQuota(cfg.Pull.MaxConcurrentPulls, cfg.Pull.MaxConcurrentPullsPerNamespace),
		ledger:    NewCapacityLedger(cfg.TotalCapacity),
		autoRenew: NewAutoRenewTracker(cfg.AutoRenewThrottle, cfg.Clock),
		standby:   newStandbyCache(policy, cfg.Clock),
	}
	if err := s.ledger.load(ctx, s.db); err != nil {
		return nil, errors.Join(err, s.Close())
	}
	now := cfg.Clock()
	err := s.writeTx(ctx, func(tx store.Tx) error {
		// A fresh database has no node row. Preserve draining and the last boot
		// identity on restart until startup reconciliation has examined them.
		_, err := tx.GetNodeState()
		if isMissing(err) {
			return tx.UpsertNodeState(store.NodeState{
				UpdatedAt: now,
			})
		}
		return err
	})
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
	s.monitor = NewInstanceMonitor(cfg.Runtime, cfg.MonitorInterval, func(ctx context.Context, sandboxID, instanceID, reason string) {
		_ = s.HandleInstanceFailure(ctx, sandboxID, instanceID, reason)
	})
	return s, nil
}

// GetNodeStatus includes preemptible standby in schedulable capacity, but
// excludes instances already in releasing until physical removal succeeds.
func (s *Service) GetNodeStatus(ctx context.Context) (types.NodeStatus, error) {
	var status types.NodeStatus
	cutoff := s.cfg.Clock().Add(-s.cfg.StuckReleasingAge)
	err := s.db.ReadTx(ctx, func(r store.Reader) error {
		state, err := r.GetNodeState()
		if err != nil {
			return err
		}
		status.Draining = state.Draining
		releasing, err := r.ListReleasingInstances(-1)
		if err != nil {
			return err
		}
		for _, inst := range releasing {
			if !inst.UpdatedAt.After(cutoff) {
				status.StuckReleasingCount++
			}
		}
		return nil
	})
	if err != nil {
		return types.NodeStatus{}, err
	}
	fingerprint, err := s.cfg.Runtime.CompatFingerprint()
	if err != nil {
		return types.NodeStatus{}, types.NewError(types.ErrCodeUnavailable, "node.fingerprint", "", err)
	}
	ping, err := s.cfg.Egress.Ping(ctx)
	if err != nil {
		return types.NodeStatus{}, types.NewError(types.ErrCodeUnavailable, "node.egress", "", err)
	}
	capacity := s.ledger.Snapshot()
	status.Healthy = ping.Ready && ping.AuditHealthy
	status.Arch = s.cfg.HostArch
	status.CompatFingerprint = fingerprint
	status.EgressPublicKey = ping.PublicKey
	status.TotalCapacity = capacity.Total
	status.AvailableCapacity = capacity.Available
	return status, nil
}

// writeTx runs a write transaction through the capacity ledger so any
// capacity-affecting store mutation refreshes the in-memory ledger
// automatically without callers needing to know SQL aggregation rules.
func (s *Service) writeTx(ctx context.Context, fn func(tx store.Tx) error) error {
	return s.ledger.write(ctx, s.db, nil, fn)
}

// commitCapacity runs a write transaction that consumes an in-flight
// reservation and enforces the node capacity ceiling before committing.
func (s *Service) commitCapacity(ctx context.Context, res *Reservation, fn func(tx store.Tx) error) error {
	return s.ledger.write(ctx, s.db, res, fn)
}

// SetDraining invalidates standby in the same transaction as the node flag.
func (s *Service) SetDraining(ctx context.Context, req types.SetDrainingRequest) (types.NodeStatus, error) {
	now := s.cfg.Clock()
	err := s.writeTx(ctx, func(tx store.Tx) error {
		state, err := tx.GetNodeState()
		if err != nil {
			return err
		}
		state.Draining = req.Draining
		state.UpdatedAt = now
		if err := tx.UpsertNodeState(state); err != nil {
			return err
		}
		if req.Draining {
			_, err = tx.MarkAllStandbyReleasing(now)
		}
		return err
	})
	if err != nil {
		return types.NodeStatus{}, err
	}
	if req.Draining {
		if err := s.releaseStandby(ctx, ""); err != nil {
			return types.NodeStatus{}, err
		}
	}
	return s.GetNodeStatus(ctx)
}

// releaseStandby drains invalidated cache entries for one image or, with an
// empty digest, the whole node. Blocked instances remain charged for retry.
func (s *Service) releaseStandby(ctx context.Context, digest string) error {
	var releasing []store.InstanceRecord
	if err := s.db.ReadTx(ctx, func(r store.Reader) error {
		var err error
		releasing, err = r.ListReleasingInstances(-1)
		return err
	}); err != nil {
		return err
	}
	var failures error
	for _, inst := range releasing {
		if inst.SandboxID != "" || (digest != "" && inst.ImageDigest != digest) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return errors.Join(failures, err)
		}
		attempt, cancel := context.WithTimeout(ctx, s.cfg.StandbyPreemptTimeout)
		err := s.TeardownReleasingInstance(attempt, inst)
		cancel()
		if err != nil && !errors.Is(err, runtime.ErrReleaseBlocked) && !errors.Is(err, context.DeadlineExceeded) {
			failures = errors.Join(failures, err)
		}
	}
	return errors.Join(failures, ctx.Err())
}

// Close stops liveness monitoring, severs admission and closes only an owned store.
func (s *Service) Close() error {
	s.closeOnce.Do(func() {
		if s.monitor != nil {
			s.monitor.Close()
		}
		s.gates.CloseAll()
		if s.ownsStore {
			s.closeErr = s.db.Close()
		}
	})
	return s.closeErr
}
