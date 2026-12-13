package guest

import (
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"time"

	"github.com/woxQAQ/silo/protocol"
)

// Guest vsock portal ports matching guest/agent/src/main.rs.
const (
	portControl  = 2046
	portWorkload = 2048
)

type controlAgent struct {
	socket   string
	instance string
}

func (a controlAgent) dialControl(ctx context.Context, method string) (net.Conn, error) {
	for {
		attempt, stop := context.WithTimeout(ctx, time.Second)
		// CH exposes its Unix socket before the guest has a listener. A
		// rejected CONNECT closes that connection; retry only this setup,
		// before sending a control request or accepting any reply.
		conn, err := dial(attempt, a.socket, portControl)
		stop()
		if err == nil {
			return conn, nil
		}
		t := time.NewTimer(50 * time.Millisecond)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, fmt.Errorf("agent %s connect: %w", method, ctx.Err())
		case <-t.C:
		}
	}
}

func (a controlAgent) call(ctx context.Context, method string, params map[string]any, data []byte) error {
	conn, err := a.dialControl(ctx, method)
	if err != nil {
		return err
	}
	defer func() {
		_ = conn.Close()
	}()
	deadline, _ := ctx.Deadline()
	_ = conn.SetDeadline(deadline)
	id := a.instance + "/sys-" + rand.Text()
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
		if frame.Params == nil || frame.Params["protocol"] != float64(1) || frame.Params["portal"] != "control" {
			return fmt.Errorf("incompatible control agent portal")
		}
	}
	return nil
}

// SystemAgent verifies the Control portal on the explicit vsock endpoint. On
// restore it also reseeds the kernel and synchronizes time before returning.
func SystemAgent(ctx context.Context, socket, instance string, restore bool) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	agent := controlAgent{
		socket:   socket,
		instance: instance,
	}
	if err := agent.call(ctx, "ping", nil, nil); err != nil {
		return err
	}
	if restore {
		entropy := make([]byte, 64)
		if _, err := rand.Read(entropy); err != nil {
			return err
		}
		if err := agent.call(ctx, "reseed", nil, entropy); err != nil {
			return err
		}
		now := time.Now()
		if err := agent.call(
			ctx,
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
