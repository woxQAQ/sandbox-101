package storage

import (
	"os"

	"github.com/woxQAQ/haven/internal/fsutil"
)

// FileIdentity pins an observed inode and mode.
type FileIdentity = fsutil.FileIdentity

func IdentityOf(info os.FileInfo) FileIdentity {
	return fsutil.IdentityOf(info)
}

func ValidResourceID(id, prefix string) bool {
	return fsutil.ValidResourceID(id, prefix)
}
