package gc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"

	image "github.com/woxQAQ/haven/image"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/machine"
	"github.com/woxQAQ/haven/store"
	"github.com/woxQAQ/haven/supply"
)

// Collector inventories retained roots and coordinates independently
// proved child collectors within the original frozen batch and deadline.
// Unknown roots or child outcomes retain their existing responsibility.
type Collector struct {
	store                store.Handle
	ctx                  context.Context
	admissionGate        workflow.AdmissionGate
	imageArtifactsMu     *sync.Mutex
	nodeIdempotencyLocks *workflow.KeyedLocks[string]
	inventoryMu          sync.Mutex
	collectionLocks      workflow.KeyedLocks[string]
	dispatcher           *workflow.Dispatcher
	proofs               machine.SnapshotProofs
	operationMonitor     *workflow.Monitor
	images               *image.Images
	supply               *supply.SupplyCleanup
	snapshots            *machine.SnapshotDeletion
	raw                  *machine.CaptureCleanup
	warmTargets          []supply.WarmTarget
	faultPoint           func(string) error
}

type CollectorDependencies struct {
	ImageArtifactsMu     *sync.Mutex
	NodeIdempotencyLocks *workflow.KeyedLocks[string]
	AdmissionGate        workflow.AdmissionGate
	Dispatcher           *workflow.Dispatcher
	Proofs               machine.SnapshotProofs
	OperationMonitor     *workflow.Monitor
	Images               *image.Images
	Supply               *supply.SupplyCleanup
	Snapshots            *machine.SnapshotDeletion
	Raw                  *machine.CaptureCleanup
	WarmTargets          []supply.WarmTarget
}

func NewCollector(state *store.State, dependencies CollectorDependencies, fault func(string) error) *Collector {
	return &Collector{
		store:                state.Handle(),
		ctx:                  dependencies.Dispatcher.Context(),
		admissionGate:        dependencies.AdmissionGate,
		imageArtifactsMu:     dependencies.ImageArtifactsMu,
		nodeIdempotencyLocks: dependencies.NodeIdempotencyLocks,
		dispatcher:           dependencies.Dispatcher,
		proofs:               dependencies.Proofs,
		operationMonitor:     dependencies.OperationMonitor,
		images:               dependencies.Images,
		supply:               dependencies.Supply,
		snapshots:            dependencies.Snapshots,
		raw:                  dependencies.Raw,
		warmTargets:          dependencies.WarmTargets,
		faultPoint:           fault,
	}
}

func (c *Collector) fault(point string) error {
	if c.faultPoint != nil {
		return c.faultPoint(point)
	}
	return nil
}

func (c *Collector) Resume(id string) (bool, error) {
	if c.store.ManualRecovery {
		return false, fmt.Errorf("%w: manual recovery mode cannot resume collection", errs.ErrManualRecovery)
	}
	step, err := Load(c.ctx, c.store.Database, id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if workflow.IsTerminal(step.Status) {
		return true, nil
	}
	unlock := c.collectionLocks.Lock(id)
	defer unlock()
	step, err = Load(c.ctx, c.store.Database, id)
	if err != nil {
		return true, err
	}
	return true, c.run(step)
}
