package sandbox

import "sync"

// SnapshotPins protects snapshots from deletion while an in-process clone or
// restore is actively reading their files. Because Haven is a single-process
// writer, an in-flight pin vanishes automatically on process crash.
type SnapshotPins struct {
	mu     sync.Mutex
	counts map[string]int
}

// Acquire increments the in-memory pin count for snapshotID and returns a
// release function.
func (p *SnapshotPins) Acquire(snapshotID string) func() {
	p.mu.Lock()
	if p.counts == nil {
		p.counts = make(map[string]int)
	}
	p.counts[snapshotID]++
	p.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			p.mu.Lock()
			p.counts[snapshotID]--
			if p.counts[snapshotID] <= 0 {
				delete(p.counts, snapshotID)
			}
			p.mu.Unlock()
		})
	}
}

// Pinned reports whether snapshotID currently has any active in-process readers.
func (p *SnapshotPins) Pinned(snapshotID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.counts[snapshotID] > 0
}
