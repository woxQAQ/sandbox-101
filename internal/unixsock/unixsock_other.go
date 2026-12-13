//go:build !linux

package unixsock

import (
	"context"
	"net"
	"os"
)

func peerUID(_ net.Conn) (uint32, bool) {
	return 0, false
}

func socketOwner(_ string) (Owner, error) {
	return Owner{}, ErrUnsupported
}

func chownOwned(_ string, _ os.FileInfo, _ os.FileMode, _ Owner) error {
	return ErrUnsupported
}

func dial(_ context.Context, _ string) (net.Conn, error) {
	return nil, ErrUnsupported
}

func listen(_ string) (*net.UnixListener, error) {
	return nil, ErrUnsupported
}

func listenOwned(_ context.Context, _ string, _ OwnedOptions) (*OwnedListener, error) {
	return nil, ErrUnsupported
}

func listenPrivate(_ string) (*OwnedListener, error) {
	return nil, ErrUnsupported
}
