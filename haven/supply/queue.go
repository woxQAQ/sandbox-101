package supply

import "sync"

// WarmQueue is the process-local ready index for warm members. The durable
// identity is the refill step, its clone generation and the warm VM reference;
// a restart retires unclaimed members and refills from configuration.
type WarmQueue struct {
	mu      sync.Mutex
	members map[string][]queuedWarm
	seen    map[string]bool
}

type queuedWarm struct {
	Refill string
	Member PoolReservation
}

// NewWarmQueue builds an empty ready index for the current process.
func NewWarmQueue() *WarmQueue {
	return &WarmQueue{
		members: map[string][]queuedWarm{},
		seen:    map[string]bool{},
	}
}

// Publish appends one verified member. Publishing the same refill twice is a
// no-op, so recovery and retries cannot duplicate a candidate.
func (q *WarmQueue) Publish(refill string, member PoolReservation) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.seen[refill] {
		return
	}
	q.seen[refill] = true
	key := refillPoolKey(member.TenantID, member.SnapshotID)
	q.members[key] = append(q.members[key], queuedWarm{Refill: refill, Member: member})
}

// Candidates copies the current candidates for one pool key in publication order.
func (q *WarmQueue) Candidates(tenantID, snapshotID string) []queuedWarm {
	if q == nil {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	source := q.members[refillPoolKey(tenantID, snapshotID)]
	return append([]queuedWarm(nil), source...)
}

// Remove drops one member after selection or retirement.
func (q *WarmQueue) Remove(refill string) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.seen[refill] {
		return
	}
	delete(q.seen, refill)
	for key, items := range q.members {
		kept := items[:0]
		for _, item := range items {
			if item.Refill != refill {
				kept = append(kept, item)
			}
		}
		if len(kept) == 0 {
			delete(q.members, key)
		} else {
			q.members[key] = kept
		}
	}
}
