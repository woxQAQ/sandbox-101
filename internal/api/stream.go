package api

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/woxQAQ/silo/internal/core"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

// BridgeConn relays bytes bidirectionally between an upgraded HTTP client
// connection and a guest Workload vsock connection with CloseWrite half-close
// propagation. When ctx is canceled (for example, by AdmissionGate.CloseAndSever),
// both connections are closed immediately so no active stream outlives leaving
// running state.
func BridgeConn(ctx context.Context, client, backend net.Conn) error {
	return bridge(ctx, client, backend, client)
}

func bridge(ctx context.Context, client, backend net.Conn, input io.Reader) error {
	closeBoth := func() {
		_ = client.Close()
		_ = backend.Close()
	}
	defer closeBoth()
	if err := ctx.Err(); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, closeBoth)
	defer stop()
	done := make(chan error, 2)
	pump := func(dst net.Conn, src io.Reader) {
		_, err := io.Copy(dst, src)
		if err == nil {
			if cw, ok := dst.(interface{ CloseWrite() error }); ok {
				err = cw.CloseWrite()
			} else {
				err = dst.Close()
			}
		}
		done <- err
	}
	go pump(backend, input)
	go pump(client, backend)
	first := <-done
	if first != nil {
		closeBoth()
	}
	second := <-done
	if err := ctx.Err(); err != nil {
		return err
	}
	if first != nil {
		return first
	}
	return second
}

// HandshakeOpenPort executes the host-side protocol.NewPortForwardFrame
// handshake on a freshly dialed Workload vsock connection before exposing raw
// TCP bytes to a port:open client. It returns (true, nil) when the guest
// confirms ready=true, (false, nil) when the guest reports the target port is
// refused/not listening (allowing the handler to send 101 Switching Protocols
// with X-Silo-Port-Status: refused and close cleanly), or a non-nil error on
// transport or protocol failure.
func HandshakeOpenPort(ctx context.Context, vsockConn net.Conn, port uint16) (bool, error) {
	req, err := protocol.NewPortForwardFrame(rand.Text(), port)
	if err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	stop := context.AfterFunc(ctx, func() {
		_ = vsockConn.Close()
	})
	defer stop()
	if err := protocol.WriteFrame(vsockConn, req); err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return false, err
	}
	reply, err := protocol.ReadFrame(vsockConn)
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if err != nil {
		return false, err
	}
	if reply.ID != req.ID || reply.Method != req.Method || len(reply.Data) != 0 {
		return false, errors.New("invalid port reply")
	}
	// The guest sends a terminal failure on loopback connect errors. It
	// cannot supply an engine error or any text for the public response.
	if reply.Error != "" && reply.EOF {
		return false, nil
	}
	ready, ok := reply.Params["ready"].(bool)
	if !ok || reply.Error != "" || reply.EOF || len(reply.Params) != 1 {
		return false, errors.New("invalid port status")
	}
	return ready, nil
}

func (h *BusinessHandler) stream(w http.ResponseWriter, r *request) (any, error) {
	if err := r.parse(); err != nil {
		return nil, err
	}
	if r.ProtoMajor != 1 || r.ProtoMinor != 1 || !strings.EqualFold(r.Header.Get("Upgrade"), UpgradeProtocol) || len(r.Header.Values("Upgrade")) != 1 {
		return nil, invalid
	}
	upgrade := false
	for part := range strings.SplitSeq(strings.Join(r.Header.Values("Connection"), ","), ",") {
		if strings.EqualFold(strings.TrimSpace(part), "upgrade") {
			upgrade = true
		}
	}
	if !upgrade {
		return nil, invalid
	}
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		return nil, types.NewError(types.ErrCodeUnavailable, "api.upgrade", "", nil)
	}
	access := core.WorkloadAccessRequest{
		Namespace:         r.cap.Namespace,
		SandboxID:         r.PathValue("id"),
		Port:              r.port,
		Action:            types.ActionSessionOpen,
		AllowWakeOnAccess: r.cap.AllowWakeOnAccess,
		AllowAutoRenew:    r.cap.AllowAutoRenew,
	}
	if r.port != 0 {
		access.Action = types.ActionPortOpen
	}
	if err := access.Validate(); err != nil {
		return nil, err
	}
	ticket, err := h.cfg.Engine.AcquireWorkloadTicket(r.Context(), access)
	if err != nil {
		return nil, err
	}
	defer ticket.Release()
	ctx := ticket.Context
	if err := ctx.Err(); err != nil {
		return nil, unavailable(err)
	}
	backend, err := h.cfg.DialVsock(ctx, ticket.VsockSocketPath, protocol.WorkloadVsockPort)
	if err != nil {
		return nil, unavailable(err)
	}
	defer func() {
		_ = backend.Close()
	}()
	headers := w.Header().Clone()
	headers.Set("Connection", "Upgrade")
	headers.Set("Upgrade", UpgradeProtocol)
	headers.Set(HeaderStreamStatus, StreamStatusReady)
	if r.port != 0 {
		handshake, cancel := context.WithTimeout(ctx, 10*time.Second)
		ready, err := HandshakeOpenPort(handshake, backend, r.port)
		cancel()
		if err != nil {
			return nil, unavailable(err)
		}
		headers.Set(HeaderPortStatus, PortStatusReady)
		if !ready {
			headers.Set(HeaderPortStatus, PortStatusRefused)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, unavailable(err)
	}
	return nil, switchProtocols(ctx, hijacker, backend, headers)
}

// Once hijacked, the only valid error response is to close the connection.
func switchProtocols(ctx context.Context, hijacker http.Hijacker, backend net.Conn, headers http.Header) error {
	client, rw, err := hijacker.Hijack()
	if err != nil {
		return unavailable(err)
	}
	defer func() {
		_ = client.Close()
	}()
	stop := context.AfterFunc(ctx, func() {
		_ = client.Close()
	})
	defer stop()
	if ctx.Err() != nil {
		return nil
	}
	_, err = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	if err != nil || headers.Write(rw) != nil {
		return nil
	}
	if _, err = rw.WriteString("\r\n"); err != nil || rw.Flush() != nil {
		return nil
	}
	if headers.Get(HeaderPortStatus) != PortStatusRefused {
		// Only drain read-ahead through net/http. Reading EOF through its
		// connReader cancels the ticket on a client write-side half-close.
		prefix := io.LimitReader(rw.Reader, int64(rw.Reader.Buffered()))
		_ = bridge(ctx, client, backend, io.MultiReader(prefix, client))
	}
	return nil
}

func unavailable(err error) error {
	return types.NewError(types.ErrCodeUnavailable, "api.workload", "", err)
}
