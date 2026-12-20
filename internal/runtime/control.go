package runtime

import (
	"context"
	"crypto/rand"
	"errors"
	"maps"
	"time"

	"github.com/woxQAQ/silo/protocol"
)

var errControlResponse = errors.New("invalid guest control response")

// Each call owns one stream. A timed-out mutation may have taken effect, so
// we never retry it or reuse the stream for another operation.
func controlRPC(ctx context.Context, receipt InstanceReceipt, req *protocol.Frame, dst any) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	conn, err := protocol.DialVsockPort(ctx, receipt.Endpoints.VsockSocketPath, protocol.ControlVsockPort)
	if err != nil {
		return err
	}
	defer func() {
		_ = conn.Close()
	}()
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stop()
	if err := protocol.WriteFrame(conn, req); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("guest control write failed")
	}
	resp, err := protocol.ReadFrame(conn)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// Transport and JSON errors can contain host paths or guest-controlled text.
	if err != nil || resp.ID != req.ID || resp.Method != req.Method || !resp.EOF {
		return errControlResponse
	}
	if resp.Error != "" {
		return errors.New("guest rejected control request")
	}
	if len(resp.Data) != 0 || protocol.DecodeParams(resp.Params, dst) != nil {
		return errControlResponse
	}
	// Control replies contain only scalars. Round-trip the exact field set
	// so missing or null fields cannot pass as false after FITHAW. The agent
	// sends an empty hostname even when the Go encoder omits it.
	if req.Method == protocol.MethodControlActivate && resp.Params["hostname"] == "" {
		delete(resp.Params, "hostname")
	}
	fields, err := protocol.EncodeParams(dst)
	if err != nil || !maps.Equal(fields, resp.Params) {
		return errControlResponse
	}
	return nil
}

func (m *CloudHypervisorManager) PingControl(ctx context.Context, receipt InstanceReceipt) (protocol.ControlPingResponse, error) {
	var resp protocol.ControlPingResponse
	if err := controlRPC(ctx, receipt, protocol.NewControlPingFrame(rand.Text()), &resp); err != nil {
		return protocol.ControlPingResponse{}, err
	}
	if resp.Protocol != protocol.ProtocolVersion || resp.Service != "sandbox-agent" || resp.Portal != "control" {
		return protocol.ControlPingResponse{}, errControlResponse
	}
	return resp, nil
}

func (m *CloudHypervisorManager) SyncClock(ctx context.Context, receipt InstanceReceipt, now time.Time) error {
	req, err := protocol.NewControlClockSyncFrame(rand.Text(), protocol.ControlClockSyncRequest{
		UnixSeconds: uint64(now.Unix()),
		Nanoseconds: uint32(now.Nanosecond()),
	})
	if err != nil {
		return err
	}
	return controlRPC(ctx, receipt, req, &struct{}{})
}

func (m *CloudHypervisorManager) ReseedCRNG(ctx context.Context, receipt InstanceReceipt, entropy []byte) (protocol.ControlReseedResponse, error) {
	req, err := protocol.NewControlReseedFrame(rand.Text(), entropy)
	if err != nil {
		return protocol.ControlReseedResponse{}, err
	}
	var resp protocol.ControlReseedResponse
	if err := controlRPC(ctx, receipt, req, &resp); err != nil {
		return protocol.ControlReseedResponse{}, err
	}
	if resp.EntropyBytes != len(entropy) || !resp.ReseedIoctl {
		return protocol.ControlReseedResponse{}, errControlResponse
	}
	return resp, nil
}

func (m *CloudHypervisorManager) ActivateGuest(ctx context.Context, receipt InstanceReceipt, activation protocol.ControlActivateRequest) (protocol.ControlActivateResponse, error) {
	req, err := protocol.NewControlActivateFrame(rand.Text(), activation)
	if err != nil {
		return protocol.ControlActivateResponse{}, err
	}
	var resp protocol.ControlActivateResponse
	if err := controlRPC(ctx, receipt, req, &resp); err != nil {
		return protocol.ControlActivateResponse{}, err
	}
	if resp.SandboxID != activation.SandboxID || resp.Generation == 0 || (activation.ResetIdentity && resp.Hostname != activation.Hostname) {
		return protocol.ControlActivateResponse{}, errControlResponse
	}
	return resp, nil
}

func (m *CloudHypervisorManager) QuiesceGuest(ctx context.Context, receipt InstanceReceipt, freezeFS bool) (protocol.ControlQuiesceResponse, error) {
	req, err := protocol.NewControlQuiesceFrame(rand.Text(), protocol.ControlQuiesceRequest{
		FreezeFilesystem: freezeFS,
	})
	if err != nil {
		return protocol.ControlQuiesceResponse{}, err
	}
	var resp protocol.ControlQuiesceResponse
	if err := controlRPC(ctx, receipt, req, &resp); err != nil {
		return protocol.ControlQuiesceResponse{}, err
	}
	idle := resp.InFlight == 0 && resp.RunningProcesses == 0 && resp.Sessions == 0
	if resp.Quiescent != idle || (freezeFS && !resp.Frozen) {
		return protocol.ControlQuiesceResponse{}, errControlResponse
	}
	return resp, nil
}

func (m *CloudHypervisorManager) UnquiesceGuest(ctx context.Context, receipt InstanceReceipt) (protocol.ControlUnquiesceResponse, error) {
	var resp protocol.ControlUnquiesceResponse
	if err := controlRPC(ctx, receipt, protocol.NewControlUnquiesceFrame(rand.Text()), &resp); err != nil {
		return protocol.ControlUnquiesceResponse{}, err
	}
	if resp.Quiescent || resp.Frozen {
		return protocol.ControlUnquiesceResponse{}, errControlResponse
	}
	return resp, nil
}
