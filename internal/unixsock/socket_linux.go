// Package unixsock anchors Linux Unix socket operations at an opened parent
// directory, so deep runtime paths do not consume sockaddr_un's 108-byte path budget.
package unixsock

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

var (
	// ErrNotSocket reports that an anchored path does not refer to a Unix socket.
	ErrNotSocket = errors.New("unix socket required")
	// ErrIdentityChanged reports that a socket's inode, type, or permissions no
	// longer match the expected descriptor.
	ErrIdentityChanged = errors.New("unix socket identity changed")
)

// Owner identifies the kernel UID and GID owning a Unix domain socket inode.
type Owner struct {
	UID uint32
	GID uint32
}

// PeerUID returns the kernel-authenticated peer UID (via SO_PEERCRED) for a
// Unix domain socket connection.
func PeerUID(conn net.Conn) (uint32, bool) {
	socket, ok := conn.(syscall.Conn)
	if !ok {
		return 0, false
	}
	raw, err := socket.SyscallConn()
	if err != nil {
		return 0, false
	}
	var peer *unix.Ucred
	var peerErr error
	if err = raw.Control(func(fd uintptr) {
		peer, peerErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	}); err != nil || peerErr != nil || peer == nil {
		return 0, false
	}
	return peer.Uid, true
}

// SocketOwner anchors path without following symlinks, verifies it is a Unix
// socket, and returns its owning UID and GID.
func SocketOwner(path string) (Owner, error) {
	fd, err := unix.Open(path, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return Owner{}, err
	}
	defer func() {
		_ = unix.Close(fd)
	}()
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil {
		return Owner{}, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFSOCK {
		return Owner{}, ErrNotSocket
	}
	return Owner{
		UID: st.Uid,
		GID: st.Gid,
	}, nil
}

// ChownOwned anchors path without following symlinks, verifies it is still the
// exact Unix socket inode described by expected with permission bits mode, and
// transfers ownership to owner via fchownat(AT_EMPTY_PATH).
func ChownOwned(path string, expected os.FileInfo, mode os.FileMode, owner Owner) error {
	fd, err := unix.Open(path, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	anchorFile := os.NewFile(uintptr(fd), "owned-socket")
	defer func() {
		_ = anchorFile.Close()
	}()
	actual, err := anchorFile.Stat()
	if err != nil {
		return err
	}
	if actual.Mode()&os.ModeSocket == 0 || !os.SameFile(expected, actual) || actual.Mode().Perm() != mode {
		return ErrIdentityChanged
	}
	return unix.Fchownat(fd, "", int(owner.UID), int(owner.GID), unix.AT_EMPTY_PATH|unix.AT_SYMLINK_NOFOLLOW)
}

func anchor(path string) (*os.File, string, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || filepath.Base(path) == "/" {
		return nil, "", fmt.Errorf("unix socket path must be absolute and clean")
	}
	descriptor, err := unix.Open(filepath.Dir(path), unix.O_PATH|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, "", err
	}
	directory := os.NewFile(uintptr(descriptor), "socket-parent")
	return directory, fmt.Sprintf("/proc/self/fd/%d/%s", descriptor, filepath.Base(path)), nil
}

// Dial connects to the Unix domain socket at path using an anchored parent descriptor.
func Dial(ctx context.Context, path string) (net.Conn, error) {
	directory, short, err := anchor(path)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = directory.Close()
	}()
	return (&net.Dialer{}).DialContext(ctx, "unix", short)
}

// Listen binds a Unix domain socket at path without automatic unlink on Close.
// The caller must remove the canonical entry only after verifying its original inode.
func Listen(path string) (*net.UnixListener, error) {
	directory, short, err := anchor(path)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = directory.Close()
	}()
	listener, err := net.ListenUnix("unix", &net.UnixAddr{
		Name: short,
		Net:  "unix",
	})
	if err != nil {
		return nil, err
	}
	listener.SetUnlinkOnClose(false)
	return listener, nil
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

// ListenOwned binds a mode-0600 Unix domain socket at canonical path, optionally
// recovering a verified dead stale socket and anchoring permissions through
// /proc/self/fd without following symlinks.
func ListenOwned(ctx context.Context, path string, opts OwnedOptions) (*OwnedListener, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || filepath.Base(path) == "/" {
		return nil, fmt.Errorf("unix socket path must be absolute and clean")
	}
	if opts.RequirePrivateParent {
		if err := ensurePrivateParent(filepath.Dir(path)); err != nil {
			return nil, err
		}
	}
	if err := recoverStaleSocket(ctx, path, opts); err != nil {
		return nil, err
	}
	socket, err := Listen(path)
	if err != nil {
		return nil, err
	}
	identity, err := os.Lstat(path)
	if err != nil {
		_ = socket.Close()
		return nil, err
	}
	owned := &OwnedListener{
		UnixListener: socket,
		path:         path,
		identity:     identity,
	}
	if err := hardenOwnedSocket(owned, opts); err != nil {
		_ = owned.Close()
		return nil, err
	}
	return owned, nil
}

func ensurePrivateParent(parent string) error {
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return err
	}
	directory, err := os.Lstat(parent)
	if err != nil {
		return err
	}
	owner, ok := directory.Sys().(*syscall.Stat_t)
	if !ok || !directory.IsDir() || directory.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("socket parent directory is not privately controlled")
	}
	if directory.Mode().Perm()&0o022 != 0 || owner.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("socket parent directory is not privately controlled")
	}
	return nil
}

func recoverStaleSocket(ctx context.Context, path string, opts OwnedOptions) error {
	previous, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if previous.Mode()&os.ModeSocket == 0 || opts.RecoverStale == nil || !opts.RecoverStale(path, previous) {
		return fmt.Errorf("unix socket path already exists or has unknown owner")
	}
	timeout := opts.ProbeTimeout
	if timeout <= 0 {
		timeout = 250 * time.Millisecond
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	conn, dialErr := Dial(probeCtx, path)
	cancel()
	if conn != nil {
		_ = conn.Close()
	}
	if dialErr == nil {
		return fmt.Errorf("unix socket already serves requests")
	}
	if !errors.Is(dialErr, syscall.ECONNREFUSED) && !errors.Is(dialErr, os.ErrNotExist) {
		return dialErr
	}
	current, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !os.SameFile(previous, current) {
		return fmt.Errorf("unix socket identity changed")
	}
	return os.Remove(path)
}

func hardenOwnedSocket(owned *OwnedListener, opts OwnedOptions) error {
	fd, err := unix.Open(owned.path, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	anchorFile := os.NewFile(uintptr(fd), "owned-socket")
	defer func() {
		_ = anchorFile.Close()
	}()
	current, err := anchorFile.Stat()
	if err != nil || current.Mode()&os.ModeSocket == 0 || !os.SameFile(owned.identity, current) {
		return fmt.Errorf("unix socket identity changed after bind")
	}
	// proc's descriptor link targets this exact inode even if the directory entry
	// changes. O_NOFOLLOW above prevents chmod of a replacement symlink target.
	if err = os.Chmod("/proc/self/fd/"+strconv.Itoa(fd), 0o600); err != nil {
		return err
	}
	if opts.Prepare != nil {
		if err = opts.Prepare(owned.path, current); err != nil {
			return err
		}
	}
	if final, err := os.Lstat(owned.path); err != nil || !os.SameFile(owned.identity, final) {
		return fmt.Errorf("unix socket identity changed during setup")
	}
	return nil
}

// ListenPrivate opens a private mode-0600 Unix listener owned by the current euid
// inside a privately controlled parent directory, recovering dead sockets owned by
// the same user.
func ListenPrivate(path string) (*OwnedListener, error) {
	return ListenOwned(context.Background(), path, OwnedOptions{
		RequirePrivateParent: true,
		ProbeTimeout:         250 * time.Millisecond,
		RecoverStale: func(_ string, info os.FileInfo) bool {
			stat, ok := info.Sys().(*syscall.Stat_t)
			return ok && info.Mode().Perm() == 0o600 && stat.Uid == uint32(os.Geteuid())
		},
	})
}

// Addr returns the canonical socket path rather than the temporary O_PATH descriptor name.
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
