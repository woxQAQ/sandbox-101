package protocol

import (
	"context"
	"errors"
	"io"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"time"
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
	if err := validateVsockEndpoint(socketPath, port); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("vsock dial failed")
	}
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	err = connectVsock(conn, port)
	// Transfer ownership only after cancellation can no longer close the stream.
	if !stop() || ctx.Err() != nil {
		err = ctx.Err()
	}
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func connectVsock(conn net.Conn, port uint32) error {
	if _, err := io.WriteString(conn, "CONNECT "+strconv.FormatUint(uint64(port), 10)+"\n"); err != nil {
		return errors.New("vsock connect failed")
	}
	// Reading only through LF keeps coalesced guest bytes on the original
	// UnixConn, including for half-close and splice users.
	var line [MaxVsockHandshakeLineBytes]byte
	for i := range line {
		if _, err := io.ReadFull(conn, line[i:i+1]); err != nil {
			return errors.New("incomplete vsock response")
		}
		if line[i] != '\n' {
			continue
		}
		local, ok := strings.CutPrefix(string(line[:i]), "OK ")
		if _, err := strconv.ParseUint(local, 10, 32); !ok || err != nil {
			return errors.New("invalid vsock response")
		}
		if err := conn.SetDeadline(time.Time{}); err != nil {
			return errors.New("vsock deadline reset failed")
		}
		return nil
	}
	return errors.New("oversized vsock response")
}

func validateVsockEndpoint(path string, port uint32) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || strings.ContainsRune(path, 0) || path == "/" {
		return errors.New("invalid vsock socket path")
	}
	if port == 0 {
		return errors.New("invalid vsock endpoint")
	}
	return nil
}

// VsockListenerPath returns the host-side UDS listener path ("<socketPath>_<port>")
// dialed by Cloud Hypervisor when the guest connects to (HostVsockCID=2, port),
// such as EgressHTTPVsockPort (2049) and EgressSOCKS5VsockPort (2050).
func VsockListenerPath(socketPath string, port uint32) (string, error) {
	if err := validateVsockEndpoint(socketPath, port); err != nil {
		return "", err
	}
	return socketPath + "_" + strconv.FormatUint(uint64(port), 10), nil
}
