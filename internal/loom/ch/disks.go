//go:build linux

package ch

import (
	"errors"
	"fmt"

	"github.com/woxQAQ/haven/internal/loom/erofs"
)

// DiskRateLimiterOptions configures per-disk virtio-blk rate limiting.
// Zero values fall back to conservative defaults (64 MiB / 1000 IOPS per 100 ms).
type DiskRateLimiterOptions struct {
	BandwidthBytes int64
	Ops            int64
	RefillTimeMs   int64
}

func (o DiskRateLimiterOptions) rateLimiterConfig() *rateLimiterConfig {
	bw := o.BandwidthBytes
	if bw <= 0 {
		bw = 64 << 20
	}
	ops := o.Ops
	if ops <= 0 {
		ops = 1000
	}
	refill := o.RefillTimeMs
	if refill <= 0 {
		refill = 100
	}
	return &rateLimiterConfig{
		Bandwidth: &tokenBucket{
			Size:       bw,
			RefillTime: refill,
		},
		Ops: &tokenBucket{
			Size:       ops,
			RefillTime: refill,
		},
	}
}

func cloudDisks(bindings []erofs.ImageBinding, limiterOpts DiskRateLimiterOptions) []diskConfig {
	limiter := limiterOpts.rateLimiterConfig()
	disks := make([]diskConfig, 0, len(bindings)+1)
	for i, binding := range bindings {
		id := "root"
		if i > 0 {
			id = fmt.Sprintf("data-%04d", i-1)
		}
		disks = append(disks, diskConfig{
			ID:          id,
			Path:        binding.GuestPath,
			ReadOnly:    true,
			Serial:      binding.Serial,
			ImageType:   "Raw",
			NumQueues:   1,
			RateLimiter: limiter,
		})
	}
	return append(disks, diskConfig{
		ID:          "upper",
		Path:        "/disks/upper.raw",
		Serial:      "sandbox-write",
		ImageType:   "Raw",
		NumQueues:   1,
		RateLimiter: limiter,
	})
}

func validateSnapshotDisks(saved, expected []diskConfig) error {
	if len(saved) != len(expected) {
		return errors.New("snapshot disk count differs from image materialization")
	}
	for i, disk := range saved {
		want := expected[i]
		if disk.ID != want.ID || disk.Path != want.Path || disk.Serial != want.Serial ||
			disk.ReadOnly != want.ReadOnly ||
			disk.ImageType != want.ImageType ||
			disk.NumQueues != want.NumQueues {
			return fmt.Errorf("snapshot disk %d differs from image materialization", i)
		}
	}
	return nil
}
