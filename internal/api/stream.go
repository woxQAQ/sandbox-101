package api

import (
	"context"
	"net"
)

// BridgeConn relays bytes bidirectionally between an upgraded HTTP client
// connection and a guest Workload vsock connection with CloseWrite half-close
// propagation. When ctx is canceled (for example, by AdmissionGate.CloseAndSever),
// both connections are closed immediately so no active stream outlives leaving
// running state.
func BridgeConn(ctx context.Context, client, backend net.Conn) error {
	panic("unimplemented")
}

// HandshakeOpenPort executes the host-side protocol.NewPortForwardFrame
// handshake on a freshly dialed Workload vsock connection before exposing raw
// TCP bytes to a port:open client. It returns (true, nil) when the guest
// confirms ready=true, (false, nil) when the guest reports the target port is
// refused/not listening (allowing the handler to send 101 Switching Protocols
// with X-Silo-Port-Status: refused and close cleanly), or a non-nil error on
// transport or protocol failure.
func HandshakeOpenPort(ctx context.Context, vsockConn net.Conn, port uint16) (bool, error) {
	panic("unimplemented")
}
