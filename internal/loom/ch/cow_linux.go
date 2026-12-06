//go:build linux

package ch

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/haven/internal/loom/storage"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
)

func (b *CloudHypervisor) verifyCOWMappings(r loomtypes.Resource) error {
	process, alive, err := b.process(r)
	if err != nil {
		return err
	}
	if !alive {
		return errors.New("restored VMM exited before COW verification")
	}
	var backing unix.Stat_t
	if err = unix.Stat(filepath.Join(r.RestoreDir, "memory-ranges"), &backing); err != nil {
		return err
	}
	maps, err := os.Open(fmt.Sprintf("/proc/%d/maps", process.PID))
	if err != nil {
		return err
	}
	defer func() {
		_ = maps.Close()
	}()
	if err = storage.VerifyCOWFileMappings(maps, &backing, uint64(backing.Size)); err != nil {
		return err
	}
	start, _, err := procStart(process.PID)
	if err != nil || start != process.StartTime {
		return errors.New("VMM identity changed during COW verification")
	}
	return nil
}
