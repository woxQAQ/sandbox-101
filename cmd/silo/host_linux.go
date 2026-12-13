//go:build linux

package main

import (
	"runtime"

	"golang.org/x/sys/unix"
)

func resolveHostLimits(cfg *ServeConfig) error {
	if cfg.MaxMemoryMiB == 0 {
		var memory unix.Sysinfo_t
		if err := unix.Sysinfo(&memory); err != nil {
			return err
		}
		unit := uint64(memory.Unit)
		if unit == 0 {
			unit = 1
		}
		cfg.MaxMemoryMiB = int64((memory.Totalram * unit / 5 * 4) >> 20)
	}
	if cfg.MaxVCPUs == 0 {
		cfg.MaxVCPUs = runtime.NumCPU()
	}
	return nil
}
