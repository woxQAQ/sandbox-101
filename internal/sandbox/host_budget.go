package sandbox

import (
	"context"

	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
)

// HostBound represents host disk bytes, memory MiB, and vCPUs.
type HostBound struct {
	Bytes     int64
	MemoryMiB int64
	CPUs      int64
}

// FitsDisk reports whether a new allocation fits after held bytes and safety margin.
func (held HostBound) FitsDisk(freeBytes, safetyBytes, needBytes int64) bool {
	return held.Bytes <= freeBytes &&
		safetyBytes <= freeBytes-held.Bytes &&
		needBytes >= 0 &&
		needBytes <= freeBytes-held.Bytes-safetyBytes
}

// HostUsage aggregates active node resource usage from durable vms, snapshots,
// images, and image_caches rows.
func HostUsage(ctx context.Context, db store.DBTX) (HostBound, error) {
	row, err := dbgen.New(db).HostUsage(ctx)
	return HostBound{
		Bytes:     row.Bytes,
		MemoryMiB: row.MemoryMib,
		CPUs:      row.Vcpus,
	}, err
}
