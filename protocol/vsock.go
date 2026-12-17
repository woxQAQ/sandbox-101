package protocol

import (
	"context"
	"net"
)

// MaxVsockHandshakeLineBytes bounds the single-line "OK <port>\n" response
// read from Cloud Hypervisor's hybrid-vsock UDS multiplexer.
const MaxVsockHandshakeLineBytes = 128

// DialVsockPort dials Cloud Hypervisor's host-side hybrid-vsock UDS at
// socketPath, performs the "CONNECT <port>\n" -> "OK <u32_local_port>\n"
// handshake within ctx's deadline, clears the handshake deadline, and returns
// the raw guest stream (used by runtime for ControlVsockPort=2046 and api for
// WorkloadVsockPort=2048).
func DialVsockPort(ctx context.Context, socketPath string, port uint32) (net.Conn, error) {
	panic("unimplemented")
}

// VsockListenerPath returns the host-side UDS listener path ("<socketPath>_<port>")
// dialed by Cloud Hypervisor when the guest connects to (HostVsockCID=2, port),
// such as EgressHTTPVsockPort (2049) and EgressSOCKS5VsockPort (2050).
func VsockListenerPath(socketPath string, port uint32) (string, error) {
	panic("unimplemented")
}
