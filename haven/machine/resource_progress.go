package machine

import (
	"github.com/woxQAQ/haven/loom"
)

func fileIdentity(device, inode, mode int64) loom.FileIdentity {
	return loom.FileIdentity{
		Device: uint64(device),
		Inode:  uint64(inode),
		Mode:   uint32(mode),
	}
}
