package guest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"net"
	"path/filepath"

	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/protocol"
)

// Client uses the Control and Workload portals on the exact candidate's
// vsock socket. It does not infer readiness or publish sandbox state.
type Client struct{}

func requestID(prefix string) string {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		panic(err)
	}
	return prefix + hex.EncodeToString(nonce[:])
}

// Socket returns the endpoint for an already verified resource; it proves no ownership.
func Socket(resource hosttypes.Resource) string {
	return filepath.Join(resource.RunDir, "io", "vsock")
}

type guestCommand struct {
	Method string
	Params map[string]any
}

func guestControl(ctx context.Context, resource hosttypes.Resource, port int, command guestCommand) (map[string]any, error) {
	method, params := command.Method, command.Params
	result, err := control(ctx, Socket(resource), port, controlRequest{
		ID:     requestID("rpc-"),
		Method: method,
		Params: params,
	})
	if err == nil {
		return result, nil
	}
	// Guest codes remain protocol data. Only the host boundary translates them
	// into host-domain outcomes; no HTTP status or API error crosses here.
	var reason error
	switch result["error_code"] {
	case "conflict", "quiesced":
		reason = hosttypes.ErrConflict
	case "resource_exhausted":
		reason = hosttypes.ErrExhausted
	case "not_found":
		reason = hosttypes.ErrIncompatible
	case "invalid":
		if method == "exec" {
			reason = hosttypes.ErrInvalid
		}
	}
	if reason != nil {
		return result, errs.Mark(err, reason, "guest.control", slog.String("method", method))
	}
	return result, errs.Wrap(err, "guest.control", slog.String("method", method))
}

func (Client) Info(ctx context.Context, resource hosttypes.Resource) error {
	result, err := guestControl(ctx, resource, portWorkload, guestCommand{
		Method: "info",
		Params: map[string]any{},
	})
	if err != nil {
		return err
	}
	if result["portal"] != "workload" || result["protocol"] != float64(1) {
		return errs.Fail(hosttypes.ErrIncompatible, "guest.info.portal_mismatch")
	}
	return nil
}

func (Client) Activate(ctx context.Context, resource hosttypes.Resource, activation Activation) error {
	env := map[string]any{}
	for key, value := range activation.Env {
		env[key] = value
	}
	_, err := guestControl(ctx, resource, portControl, guestCommand{
		Method: "activate",
		Params: map[string]any{
			"sandbox_id":     activation.SandboxID,
			"hostname":       activation.Hostname,
			"reset_identity": activation.ResetIdentity,
			"env":            env,
			"network":        activation.Network,
			"ca_pem":         activation.CAPEM,
		},
	})
	return err
}

func (Client) PrepareTemplate(ctx context.Context, resource hosttypes.Resource) error {
	result, err := guestControl(ctx, resource, portControl, guestCommand{
		Method: "prepare_template",
		Params: map[string]any{},
	})
	if err != nil {
		return err
	}
	if result["prepared"] != true || result["quiescent"] != true {
		return errs.Fail(hosttypes.ErrConflict, "guest.prepare_template.unconfirmed")
	}
	return nil
}

func (Client) Exec(ctx context.Context, resource hosttypes.Resource, command string) error {
	result, err := guestControl(ctx, resource, portWorkload, guestCommand{
		Method: "exec",
		Params: map[string]any{
			"command": command,
		},
	})
	if err != nil {
		if errors.Is(err, hosttypes.ErrConflict) || errors.Is(err, hosttypes.ErrExhausted) || errors.Is(err, hosttypes.ErrIncompatible) || errors.Is(err, hosttypes.ErrInvalid) {
			return err
		}
		return errs.Uncertain(err, "guest.exec.unconfirmed")
	}
	code, ok := result["exit_code"].(float64)
	if !ok {
		return errs.NewUncertain("guest.exec.missing_exit_status")
	}
	if code != 0 {
		return errs.Fail(hosttypes.ErrWarmupFailed, "guest.exec.nonzero_exit", slog.Int("exit_code", int(code)))
	}
	return nil
}

func (Client) Connect(ctx context.Context, resource hosttypes.Resource) (net.Conn, error) {
	return dial(ctx, Socket(resource), portWorkload)
}

func (client Client) Forward(ctx context.Context, resource hosttypes.Resource, port int) (net.Conn, error) {
	if port < 1 || port > 65535 {
		return nil, errs.Fail(hosttypes.ErrInvalid, "guest.forward.invalid_port", slog.Int("port", port))
	}
	conn, err := client.Connect(ctx, resource)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stop()
	id := requestID("forward-")
	err = protocol.WriteFrame(conn, &protocol.Frame{
		ID:     id,
		Method: "port_forward",
		Params: map[string]any{
			"port": port,
		},
		EOF: true,
	})
	if err == nil {
		var reply *protocol.Frame
		reply, err = protocol.ReadFrame(conn)
		if err == nil && (reply.ID != id || reply.Error != "" || reply.Params["ready"] != true) {
			err = errs.NewUncertain("guest.forward.unconfirmed", slog.Int("port", port))
		}
	}
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}
