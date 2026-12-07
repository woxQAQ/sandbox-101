//go:build linux

package ch

import (
	"errors"
	"path/filepath"

	"github.com/woxQAQ/silo/internal/host/storage"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
)

func (b *CloudHypervisor) verifyCOWMappings(r hosttypes.Resource) error {
	process, alive, err := b.process(r)
	if err != nil {
		return err
	}
	if !alive {
		return errors.New("restored VMM exited before COW verification")
	}
	backing, err := storage.ResolveCOWBacking(filepath.Join(r.RestoreDir, "memory-ranges"))
	if err != nil {
		return err
	}
	if err = storage.VerifyCOWProcessMappings(process.PID, backing); err != nil {
		return err
	}
	start, _, err := procStart(process.PID)
	if err != nil || start != process.StartTime {
		return errors.New("VMM identity changed during COW verification")
	}
	return nil
}
