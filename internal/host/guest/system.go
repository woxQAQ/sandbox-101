package guest

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/store/snapshot"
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

func (a controlAgent) call(ctx context.Context, method string, paramsFn func() map[string]any, data []byte) (map[string]any, error) {
	conn, err := a.dialControl(ctx, method)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = conn.Close()
	}()
	deadline, _ := ctx.Deadline()
	_ = conn.SetDeadline(deadline)
	id := a.instance + "/sys-" + rand.Text()
	var params map[string]any
	if paramsFn != nil {
		params = paramsFn()
	}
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
		return nil, err
	}
	frame, err := protocol.ReadFrame(conn)
	if err != nil {
		return nil, err
	}
	if frame.ID != id || !frame.EOF {
		return nil, fmt.Errorf("uncorrelated or nonterminal system agent reply")
	}
	if frame.Error != "" {
		return nil, fmt.Errorf("agent %s: %s", method, frame.Error)
	}
	if method == "ping" {
		if frame.Params == nil || frame.Params["protocol"] != float64(1) || frame.Params["portal"] != "control" {
			return nil, fmt.Errorf("incompatible control agent portal")
		}
	}
	return frame.Params, nil
}

func hasFeature(raw any, want string) bool {
	list, ok := raw.([]any)
	if !ok {
		return false
	}
	for _, entry := range list {
		if name, ok := entry.(string); ok && name == want {
			return true
		}
	}
	return false
}

// SystemAgent verifies the Control portal on the explicit vsock endpoint. On
// restore it dynamically verifies the workload freezer feature and frozen==true
// before reseeding the kernel and synchronizing time with a post-dial timestamp.
func SystemAgent(ctx context.Context, socket, instance string, restore bool) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	agent := controlAgent{
		socket:   socket,
		instance: instance,
	}
	pingParams, err := agent.call(ctx, "ping", nil, nil)
	if err != nil {
		return err
	}
	if restore {
		if !hasFeature(pingParams["features"], snapshot.GuestFeatureWorkloadFreezer) {
			return errs.Fail(host.ErrIncompatible, "guest.system.missing_workload_freezer")
		}
		frozen, _ := pingParams["frozen"].(bool)
		if !frozen {
			return errs.Fail(host.ErrIncompatible, "guest.system.restore_not_frozen",
				slog.Any("state", pingParams["state"]),
			)
		}
		entropy := make([]byte, 64)
		if _, err := rand.Read(entropy); err != nil {
			return err
		}
		if _, err := agent.call(ctx, "reseed", nil, entropy); err != nil {
			return err
		}
		if _, err := agent.call(
			ctx,
			"clock_sync",
			func() map[string]any {
				now := time.Now()
				return map[string]any{
					"unix_seconds": now.Unix(),
					"nanoseconds":  now.Nanosecond(),
				}
			},
			nil,
		); err != nil {
			return err
		}
	}
	return nil
}
