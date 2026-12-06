package api

import (
	"context"
	"net"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

type localPeerKey struct{}

// LocalPeerContext authenticates the kernel-supplied Unix peer UID (root or the
// daemon's own effective UID), independent of HTTP headers. Pass it as http.Server.ConnContext
// on the local management socket.
func LocalPeerContext(ctx context.Context, conn net.Conn) context.Context {
	socket, ok := conn.(syscall.Conn)
	if !ok {
		return ctx
	}
	raw, err := socket.SyscallConn()
	if err != nil {
		return ctx
	}
	var peer *unix.Ucred
	var peerErr error
	if err = raw.Control(func(fd uintptr) {
		peer, peerErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	}); err != nil || peerErr != nil || peer == nil {
		return ctx
	}
	if peer.Uid != 0 && peer.Uid != uint32(os.Geteuid()) {
		return ctx
	}
	return context.WithValue(ctx, localPeerKey{}, true)
}

func authorizedLocalPeer(ctx context.Context) bool {
	value, _ := ctx.Value(localPeerKey{}).(bool)
	return value
}
