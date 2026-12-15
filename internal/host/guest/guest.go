// Package guest implements host-to-guest Control (2046) and Workload (2048)
// vsock RPC cooperation for Cloud Hypervisor VMs.
package guest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"math"
	"net"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/protocol"
)

var _ host.GuestAgent = Client{}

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

type guestCommand struct {
	Method   string
	Params   map[string]any
	ParamsFn func() map[string]any
}

func guestControl(ctx context.Context, resource host.Resource, port int, command guestCommand) (map[string]any, error) {
	method := command.Method
	result, err := control(ctx, host.GuestSocket(resource), port, controlRequest{
		ID:       requestID("rpc-"),
		Method:   method,
		Params:   command.Params,
		ParamsFn: command.ParamsFn,
	})
	if err == nil {
		return result, nil
	}
	// Guest codes remain protocol data. Only the host boundary translates them
	// into host-domain outcomes; no HTTP status or API error crosses here.
	var reason error
	switch result["error_code"] {
	case "conflict", "quiesced":
		reason = host.ErrConflict
	case "resource_exhausted":
		reason = host.ErrExhausted
	case "not_found":
		reason = host.ErrIncompatible
	case "unauthorized":
		if method == "freeze" || method == "thaw" {
			reason = host.ErrIncompatible
		}
	case "invalid":
		if method == "exec" || method == "freeze" || method == "thaw" {
			reason = host.ErrInvalid
		}
	}
	if reason != nil {
		return result, errs.Mark(err, reason, "guest.control", slog.String("method", method))
	}
	return result, errs.Wrap(err, "guest.control", slog.String("method", method))
}

func parseFreezeResult(result map[string]any) (host.GuestFreeze, bool) {
	if result == nil {
		return host.GuestFreeze{}, false
	}
	state, _ := result["state"].(string)
	frozen, hasFrozen := result["frozen"].(bool)
	opID, _ := result["op_id"].(string)
	var freezeGen uint64
	if raw, ok := result["freeze_gen"].(float64); ok && raw >= 0 && raw == math.Trunc(raw) {
		freezeGen = uint64(raw)
	}
	return host.GuestFreeze{
		State:     state,
		Frozen:    frozen,
		OpID:      opID,
		FreezeGen: freezeGen,
	}, hasFrozen
}

func isDefiniteGuestRejection(err error) bool {
	return errors.Is(err, host.ErrConflict) ||
		errors.Is(err, host.ErrExhausted) ||
		errors.Is(err, host.ErrIncompatible) ||
		errors.Is(err, host.ErrInvalid)
}

func (Client) Info(ctx context.Context, resource host.Resource) error {
	result, err := guestControl(ctx, resource, portWorkload, guestCommand{
		Method: "info",
		Params: map[string]any{},
	})
	if err != nil {
		return err
	}
	if result["portal"] != "workload" || result["protocol"] != float64(1) {
		return errs.Fail(host.ErrIncompatible, "guest.info.portal_mismatch")
	}
	active, _ := result["active"].(bool)
	quiesced, _ := result["quiesced"].(bool)
	frozen, hasFrozen := result["frozen"].(bool)
	state, hasState := result["state"].(string)
	notRunning := hasState && state != "running"
	if !hasFrozen {
		return errs.Fail(host.ErrIncompatible, "guest.info.missing_freezer")
	}
	if !active || quiesced || frozen || notRunning {
		return errs.Fail(host.ErrConflict, "guest.info.not_ready",
			slog.Bool("active", active),
			slog.Bool("quiesced", quiesced),
			slog.Bool("frozen", frozen),
			slog.String("state", state),
		)
	}
	return nil
}

func (Client) Activate(ctx context.Context, resource host.Resource, activation host.GuestActivation) (host.GuestFreeze, error) {
	env := map[string]any{}
	for key, value := range activation.Env {
		env[key] = value
	}
	result, err := guestControl(ctx, resource, portControl, guestCommand{
		Method: "activate",
		Params: map[string]any{
			"sandbox_id":     activation.SandboxID,
			"hostname":       activation.Hostname,
			"reset_identity": activation.ResetIdentity,
			"keep_frozen":    activation.KeepFrozen,
			"env":            env,
			"network":        activation.Network,
			"ca_pem":         activation.CAPEM,
		},
	})
	if err != nil {
		return host.GuestFreeze{}, err
	}
	freeze, hasFrozen := parseFreezeResult(result)
	if !hasFrozen {
		return host.GuestFreeze{}, errs.Fail(host.ErrIncompatible, "guest.activate.missing_freezer")
	}
	return freeze, nil
}

func (Client) Freeze(ctx context.Context, resource host.Resource, opID string) (host.GuestFreeze, error) {
	result, err := guestControl(ctx, resource, portControl, guestCommand{
		Method: "freeze",
		Params: map[string]any{
			"op_id": opID,
		},
	})
	freeze, hasFrozen := parseFreezeResult(result)
	if err != nil {
		if isDefiniteGuestRejection(err) {
			return freeze, err
		}
		var dialErr preWriteError
		if errors.As(err, &dialErr) && ctx.Err() == nil {
			return host.GuestFreeze{}, err
		}
		return freeze, errs.Uncertain(err, "guest.freeze.unconfirmed")
	}
	if !hasFrozen || !freeze.Frozen || freeze.FreezeGen == 0 {
		return freeze, errs.Fail(host.ErrIncompatible, "guest.freeze.unconfirmed")
	}
	return freeze, nil
}

func (Client) Thaw(ctx context.Context, resource host.Resource, req host.GuestThawRequest) (host.GuestFreeze, error) {
	params := map[string]any{}
	if req.OpID != "" {
		params["op_id"] = req.OpID
	}
	if req.FreezeGen > 0 || req.Mode == host.GuestThawReclaim {
		params["freeze_gen"] = req.FreezeGen
	}
	switch req.Mode {
	case host.GuestThawOwned:
	case host.GuestThawAbort:
		params["abort"] = true
	case host.GuestThawReclaim:
		params["reclaim"] = true
	default:
		return host.GuestFreeze{}, errs.Fail(host.ErrInvalid, "guest.thaw.invalid_mode")
	}
	result, err := guestControl(ctx, resource, portControl, guestCommand{
		Method: "thaw",
		Params: params,
	})
	freeze, hasFrozen := parseFreezeResult(result)
	if err != nil {
		if isDefiniteGuestRejection(err) {
			return freeze, err
		}
		return freeze, errs.Uncertain(err, "guest.thaw.unconfirmed")
	}
	notRunning := freeze.State != "" && freeze.State != "running"
	if !hasFrozen || freeze.Frozen || notRunning {
		return freeze, errs.NewUncertain("guest.thaw.still_frozen")
	}
	return freeze, nil
}

func (Client) SyncClock(ctx context.Context, resource host.Resource) error {
	_, err := guestControl(ctx, resource, portControl, guestCommand{
		Method: "clock_sync",
		ParamsFn: func() map[string]any {
			now := time.Now()
			return map[string]any{
				"unix_seconds": now.Unix(),
				"nanoseconds":  now.Nanosecond(),
			}
		},
	})
	return err
}

func (Client) PrepareTemplate(ctx context.Context, resource host.Resource) error {
	result, err := guestControl(ctx, resource, portControl, guestCommand{
		Method: "prepare_template",
		Params: map[string]any{},
	})
	if err != nil {
		return err
	}
	frozen, hasFrozen := result["frozen"].(bool)
	if !hasFrozen {
		return errs.Fail(host.ErrIncompatible, "guest.prepare_template.missing_freezer")
	}
	if result["prepared"] != true || result["quiescent"] != true || !frozen {
		return errs.Fail(host.ErrConflict, "guest.prepare_template.unconfirmed")
	}
	return nil
}

func (Client) Exec(ctx context.Context, resource host.Resource, command string) error {
	result, err := guestControl(ctx, resource, portWorkload, guestCommand{
		Method: "exec",
		Params: map[string]any{
			"command": command,
		},
	})
	if err != nil {
		if isDefiniteGuestRejection(err) {
			return err
		}
		return errs.Uncertain(err, "guest.exec.unconfirmed")
	}
	code, ok := result["exit_code"].(float64)
	if !ok {
		return errs.NewUncertain("guest.exec.missing_exit_status")
	}
	if code != 0 {
		return errs.Fail(host.ErrWarmupFailed, "guest.exec.nonzero_exit", slog.Int("exit_code", int(code)))
	}
	return nil
}

func (Client) Connect(ctx context.Context, resource host.Resource) (net.Conn, error) {
	return dial(ctx, host.GuestSocket(resource), portWorkload)
}

func (client Client) Forward(ctx context.Context, resource host.Resource, port int) (net.Conn, error) {
	if port < 1 || port > 65535 {
		return nil, errs.Fail(host.ErrInvalid, "guest.forward.invalid_port", slog.Int("port", port))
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
