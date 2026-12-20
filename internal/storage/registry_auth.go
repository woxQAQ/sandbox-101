package storage

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/types"
)

// ValidateRegistryAuthFile checks the optional credential file at startup.
// Rotation can change the inode, so each pull repeats the check on its own fd.
func ValidateRegistryAuthFile(path string) error {
	if path == "" {
		return nil
	}
	f, err := openRegistryAuth(path)
	if err != nil {
		return err
	}
	return f.Close()
}

func openRegistryAuth(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.EACCES) || errors.Is(err, unix.ENXIO) {
			return nil, invalidRegistry("auth_file")
		}
		return nil, types.NewError(types.ErrCodeUnavailable, "registry.auth_file", "", nil)
	}
	if err := checkRegistryAuth(int(f.Fd())); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

func checkRegistryAuth(fd int) error {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return types.NewError(types.ErrCodeUnavailable, "registry.auth_file", "", nil)
	}
	if int(st.Uid) != os.Geteuid() || (st.Mode != unix.S_IFREG|0o400 && st.Mode != unix.S_IFREG|0o600) {
		return invalidRegistry("auth_file")
	}
	_, err := unix.Fgetxattr(fd, "system.posix_acl_access", nil)
	switch err {
	case unix.ENODATA, unix.ENOTSUP:
		return nil
	case nil:
		return invalidRegistry("auth_file")
	default:
		return types.NewError(types.ErrCodeUnavailable, "registry.auth_file", "", nil)
	}
}
