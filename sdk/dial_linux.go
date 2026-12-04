package sdk

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// dialUnix connects to a local Unix domain socket by anchoring its parent
// directory via O_PATH so deep socket paths never exceed sockaddr_un limits.
func dialUnix(ctx context.Context, path string) (net.Conn, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || filepath.Base(path) == "/" {
		return nil, fmt.Errorf("unix socket path must be absolute and clean")
	}
	descriptor, err := unix.Open(filepath.Dir(path), unix.O_PATH|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	directory := os.NewFile(uintptr(descriptor), "socket-parent")
	defer func() {
		_ = directory.Close()
	}()
	short := fmt.Sprintf("/proc/self/fd/%d/%s", descriptor, filepath.Base(path))
	return (&net.Dialer{}).DialContext(ctx, "unix", short)
}
