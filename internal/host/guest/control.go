package guest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/woxQAQ/silo/internal/unixsock"
	"github.com/woxQAQ/silo/protocol"
)

// dial connects an explicitly selected host portal. Authorization and portal
// selection belong to the caller; tenant relays must always select portWorkload.
func dial(ctx context.Context, socket string, port int) (net.Conn, error) {
	if port < 1 || port > 65535 {
		return nil, errors.New("invalid guest portal")
	}
	conn, err := unixsock.Dial(ctx, socket)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(5 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = conn.SetDeadline(deadline)
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stop()
	if _, err = fmt.Fprintf(conn, "CONNECT %d\n", port); err != nil {
		_ = conn.Close()
		return nil, err
	}
	var line []byte
	var one [1]byte
	for len(line) < 128 {
		if _, err = io.ReadFull(conn, one[:]); err != nil {
			_ = conn.Close()
			return nil, err
		}
		line = append(line, one[0])
		if one[0] == '\n' {
			break
		}
	}
	// Cloud Hypervisor's vsock Unix muxer replies "OK <host_local_port>\n"
	// where <host_local_port> is a u32 ephemeral local port (e.g. >= 1<<30),
	// not the requested guest port.
	fields := strings.Fields(string(line))
	if len(line) == 0 || line[len(line)-1] != '\n' || len(fields) != 2 || fields[0] != "OK" {
		_ = conn.Close()
		return nil, errors.New("guest portal handshake rejected")
	}
	if _, err = strconv.ParseUint(fields[1], 10, 32); err != nil {
		_ = conn.Close()
		return nil, errors.New("guest portal handshake rejected")
	}
	if err = conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

// controlRequest is one correlated control frame. Portal authorization and
// durable mutation identities remain the caller's responsibility.
type controlRequest struct {
	ID       string
	Method   string
	Params   map[string]any
	ParamsFn func() map[string]any
}

type preWriteError struct {
	err error
}

func (e preWriteError) Error() string {
	return e.err.Error()
}

func (e preWriteError) Unwrap() error {
	return e.err
}

// control performs one bounded, correlated control exchange. Diagnostics
// contain no guest-provided text or request values. An error cannot prove that a
// mutation did not happen unless it occurred before writing the request frame.
func control(ctx context.Context, socket string, port int, call controlRequest) (map[string]any, error) {
	id, method := call.ID, call.Method
	conn, err := dial(ctx, socket, port)
	if err != nil {
		return nil, preWriteError{
			err: err,
		}
	}
	defer func() {
		_ = conn.Close()
	}()
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stop()
	params := call.Params
	if call.ParamsFn != nil {
		params = call.ParamsFn()
	}
	request := &protocol.Frame{
		ID:     id,
		Method: method,
		Params: params,
		EOF:    true,
	}
	if err = protocol.WriteFrame(conn, request); err != nil {
		return nil, err
	}
	output := 0
	for {
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			return nil, err
		}
		if frame.ID != id {
			return nil, errors.New("uncorrelated guest response")
		}
		result := frame.Params
		if result == nil {
			result = map[string]any{}
		}
		if frame.Error != "" {
			return result, fmt.Errorf("guest %s control request failed", method)
		}
		output += len(frame.Data)
		if output > 1<<20 {
			return nil, errors.New("guest control output exceeds limit")
		}
		if frame.EOF {
			return result, nil
		}
	}
}
