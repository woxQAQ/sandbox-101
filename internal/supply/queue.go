package supply

import (
	"slices"
	"sync"
)

// WarmQueue indexes verified refill IDs for this process. Ownership and
// generation proofs are read in the transaction that claims or retires a VM.
type WarmQueue struct {
	mu           sync.Mutex
	refills      map[string][]string
	poolByRefill map[string]string
}

// NewWarmQueue builds an empty ready index for the current process.
func NewWarmQueue() *WarmQueue {
	return &WarmQueue{
		refills:      make(map[string][]string),
		poolByRefill: make(map[string]string),
	}
}

// publish indexes a committed refill if the current pool still has room.
func (q *WarmQueue) publish(refillID string, target WarmTarget) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, exists := q.poolByRefill[refillID]; exists {
		return
	}
	key := refillPoolKey(target.TenantID, target.SnapshotID)
	if len(q.refills[key]) >= target.Target {
		return
	}
	q.poolByRefill[refillID] = key
	q.refills[key] = append(q.refills[key], refillID)
}

// candidates copies one pool's refill IDs in publication order.
func (q *WarmQueue) candidates(tenantID, snapshotID string) []string {
	if q == nil {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return slices.Clone(q.refills[refillPoolKey(tenantID, snapshotID)])
}

// remove drops a refill after its selection or retirement commits.
func (q *WarmQueue) remove(refillID string) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	key, exists := q.poolByRefill[refillID]
	if !exists {
		return
	}
	delete(q.poolByRefill, refillID)
	ids := q.refills[key]
	i := slices.Index(ids, refillID)
	ids = slices.Delete(ids, i, i+1)
	if len(ids) == 0 {
		delete(q.refills, key)
	} else {
		q.refills[key] = ids
	}
}
