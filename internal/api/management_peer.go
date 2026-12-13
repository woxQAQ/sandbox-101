package api

import (
	"context"
	"net"
	"os"

	"github.com/woxQAQ/silo/internal/unixsock"
)

type localPeerKey struct{}

// LocalPeerContext authenticates the kernel-supplied Unix peer UID (root or the
// daemon's own effective UID), independent of HTTP headers. Pass it as http.Server.ConnContext
// on the local management socket.
func LocalPeerContext(ctx context.Context, conn net.Conn) context.Context {
	uid, ok := unixsock.PeerUID(conn)
	if !ok {
		return ctx
	}
	if uid != 0 && uid != uint32(os.Geteuid()) {
		return ctx
	}
	return context.WithValue(ctx, localPeerKey{}, true)
}

func authorizedLocalPeer(ctx context.Context) bool {
	value, _ := ctx.Value(localPeerKey{}).(bool)
	return value
}
