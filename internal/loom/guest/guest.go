package guest

import (
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"time"

	"github.com/woxQAQ/haven/protocol"
)

// Guest vsock portal ports matching guest/agent/src/server.rs.
const (
	PortAdmin    = 2046
	PortSystem   = 2047
	PortWorkload = 2048
)

// SystemAgent verifies the System portal on the explicit vsock endpoint. On
// restore it also reseeds the kernel and synchronizes time before returning.
func SystemAgent(ctx context.Context, socket, instance string, restore bool) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	call := func(method string, params map[string]any, data []byte) error {
		var conn net.Conn
		var err error
		for {
			attempt, stop := context.WithTimeout(ctx, time.Second)
			// CH exposes its Unix socket before the guest has a listener. A
			// rejected CONNECT closes that connection; retry only this setup,
			// before sending a control request or accepting any reply.
			conn, err = Dial(attempt, socket, PortSystem)
			stop()
			if err == nil {
				break
			}
			t := time.NewTimer(50 * time.Millisecond)
			select {
			case <-ctx.Done():
				t.Stop()
				return fmt.Errorf("agent %s connect: %w", method, ctx.Err())
			case <-t.C:
			}
		}
		defer func() {
			_ = conn.Close()
		}()
		deadline, _ := ctx.Deadline()
		_ = conn.SetDeadline(deadline)
		id := instance + "/sys-" + rand.Text()
		if err = protocol.WriteFrame(
			conn,
			&protocol.Frame{
				ID:     id,
				Method: method,
				Params: params,
				Data:   data,
				EOF:    true,
			},
		); err != nil {
			return err
		}
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			return err
		}
		if frame.ID != id || !frame.EOF {
			return fmt.Errorf("uncorrelated or nonterminal system agent reply")
		}
		if frame.Error != "" {
			return fmt.Errorf("agent %s: %s", method, frame.Error)
		}
		if method == "ping" {
			if frame.Params == nil || frame.Params["protocol"] != float64(1) || frame.Params["portal"] != "system" {
				return fmt.Errorf("incompatible system agent portal")
			}
		}
		return nil
	}
	if err := call("ping", nil, nil); err != nil {
		return err
	}
	if restore {
		entropy := make([]byte, 64)
		if _, err := rand.Read(entropy); err != nil {
			return err
		}
		if err := call("reseed", nil, entropy); err != nil {
			return err
		}
		now := time.Now()
		if err := call(
			"clock_sync",
			map[string]any{
				"unix_seconds": now.Unix(),
				"nanoseconds":  now.Nanosecond(),
			},
			nil,
		); err != nil {
			return err
		}
	}
	return nil
}
