// Package unixsock anchors Unix domain socket bind, dial, ownership, and
// SO_PEERCRED operations at an opened parent descriptor so deep runtime paths
// stay within sockaddr_un limits without following symlinks. Non-Linux builds
// return [ErrUnsupported].
package unixsock

import (
	"context"
	"errors"
	"net"
	"os"
	"sync"
	"time"
)

var (
	// ErrNotSocket reports that an anchored path does not refer to a Unix socket.
	ErrNotSocket = errors.New("unix socket required")
	// ErrIdentityChanged reports that a socket's inode, type, or permissions no
	// longer match the expected descriptor.
	ErrIdentityChanged = errors.New("unix socket identity changed")
	// ErrUnsupported reports operations that require Linux kernel support.
	ErrUnsupported = errors.New("unixsock unsupported on this platform")
)

// Owner identifies the kernel UID and GID owning a Unix domain socket inode.
type Owner struct {
	UID uint32
	GID uint32
}

// OwnedOptions configures stale-socket recovery, parent ownership checks, and
// post-bind hardening for ListenOwned.
type OwnedOptions struct {
	// RequirePrivateParent creates the parent directory (0700) if missing and
	// requires it to be a non-symlink directory owned by the current euid with
	// no group/other write bits.
	RequirePrivateParent bool
	// ProbeTimeout bounds the dial probe used to verify a preexisting socket is dead.
	// Defaults to 250ms when nonpositive.
	ProbeTimeout time.Duration
	// RecoverStale authorizes attempting dead-socket recovery on an existing socket entry.
	// Returning false (or leaving it nil) fails closed when path already exists.
	RecoverStale func(path string, info os.FileInfo) bool
	// Prepare runs after the new socket inode is anchored and locked to mode 0600,
	// before ListenOwned returns. Failing Prepare closes and unlinks the new socket.
	Prepare func(path string, info os.FileInfo) error
}

// OwnedListener wraps a bound Unix listener with its canonical address and an
// idempotent Close that removes path only if the directory entry still refers to
// the original socket inode.
type OwnedListener struct {
	*net.UnixListener

	path     string
	identity os.FileInfo
	once     sync.Once
	closeErr error
}

// Addr returns the canonical socket path rather than the temporary descriptor name.
func (l *OwnedListener) Addr() net.Addr {
	return &net.UnixAddr{
		Name: l.path,
		Net:  "unix",
	}
}

// Close closes the underlying listener once and removes the socket entry only when
// its inode still matches the bound listener.
func (l *OwnedListener) Close() error {
	l.once.Do(func() {
		l.closeErr = l.UnixListener.Close()
		current, err := os.Lstat(l.path)
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		if err != nil {
			l.closeErr = errors.Join(l.closeErr, err)
			return
		}
		if !os.SameFile(l.identity, current) {
			return
		}
		if err = os.Remove(l.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			l.closeErr = errors.Join(l.closeErr, err)
		}
	})
	return l.closeErr
}

// PeerUID returns the kernel-authenticated peer UID (via SO_PEERCRED) for a
// Unix domain socket connection.
func PeerUID(conn net.Conn) (uint32, bool) {
	return peerUID(conn)
}

// SocketOwner anchors path without following symlinks, verifies it is a Unix
// socket, and returns its owning UID and GID.
func SocketOwner(path string) (Owner, error) {
	return socketOwner(path)
}

// ChownOwned anchors path without following symlinks, verifies it is still the
// exact Unix socket inode described by expected with permission bits mode, and
// transfers ownership to owner without following symlinks.
func ChownOwned(path string, expected os.FileInfo, mode os.FileMode, owner Owner) error {
	return chownOwned(path, expected, mode, owner)
}

// Dial connects to the Unix domain socket at path using an anchored parent descriptor.
func Dial(ctx context.Context, path string) (net.Conn, error) {
	return dial(ctx, path)
}

// Listen binds a Unix domain socket at path without automatic unlink on Close.
// The caller must remove the canonical entry only after verifying its original inode.
func Listen(path string) (*net.UnixListener, error) {
	return listen(path)
}

// ListenOwned binds a mode-0600 Unix domain socket at canonical path, optionally
// recovering a verified dead stale socket and anchoring permissions without
// following symlinks.
func ListenOwned(ctx context.Context, path string, opts OwnedOptions) (*OwnedListener, error) {
	return listenOwned(ctx, path, opts)
}

// ListenPrivate opens a private mode-0600 Unix listener owned by the current euid
// inside a privately controlled parent directory, recovering dead sockets owned by
// the same user.
func ListenPrivate(path string) (*OwnedListener, error) {
	return listenPrivate(path)
}
