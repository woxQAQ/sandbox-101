package core

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

// EgressClient is the local UDS IPC client seam used by core to control the
// independent unprivileged silo-egress process without importing internal/egress.
type EgressClient interface {
	Ping(ctx context.Context) (protocol.EgressPingResponse, error)
	BindEgress(ctx context.Context, req protocol.BindEgressRequest) (protocol.BindEgressResponse, error)
	UpdateEgress(ctx context.Context, req protocol.UpdateEgressRequest) (protocol.UpdateEgressResponse, error)
	RevokeEgress(ctx context.Context, req protocol.RevokeEgressRequest) (protocol.RevokeEgressResponse, error)
}

// UDSEgressClient talks to silo-egress over a local Unix domain socket using
// protocol/egress_ipc.go length-prefixed JSON framing.
type UDSEgressClient struct {
	socketPath string
	dialer     net.Dialer
}

var _ EgressClient = (*UDSEgressClient)(nil)

// NewUDSEgressClient constructs a local control IPC client targeting socketPath.
func NewUDSEgressClient(socketPath string, dialTimeout time.Duration) (*UDSEgressClient, error) {
	absolute := filepath.IsAbs(socketPath) && filepath.Clean(socketPath) == socketPath
	if !absolute || socketPath == "/" || strings.ContainsRune(socketPath, 0) || len(socketPath) >= len(syscall.RawSockaddrUnix{}.Path) {
		return nil, errors.New("invalid egress socket path")
	}
	if dialTimeout < 0 {
		return nil, errors.New("negative egress dial timeout")
	}
	return &UDSEgressClient{
		socketPath: socketPath,
		dialer: net.Dialer{
			Timeout: dialTimeout,
		},
	}, nil
}

// Ping queries silo-egress readiness, public sealing key, public CA PEM, audit
// health, and active instance bindings.
func (c *UDSEgressClient) Ping(ctx context.Context) (protocol.EgressPingResponse, error) {
	return egressCall[protocol.EgressPingResponse](ctx, c, protocol.EgressIPCPing, nil)
}

// BindEgress registers an instance's outbound allowlist, SealedBlob, and vsock
// endpoint in silo-egress prior to opening the Admission Gate.
func (c *UDSEgressClient) BindEgress(ctx context.Context, req protocol.BindEgressRequest) (protocol.BindEgressResponse, error) {
	return egressCall[protocol.BindEgressResponse](ctx, c, protocol.EgressIPCBind, req)
}

// UpdateEgress atomically swaps an instance's outbound policy in silo-egress
// memory and severs non-compliant live outbound flows.
func (c *UDSEgressClient) UpdateEgress(ctx context.Context, req protocol.UpdateEgressRequest) (protocol.UpdateEgressResponse, error) {
	return egressCall[protocol.UpdateEgressResponse](ctx, c, protocol.EgressIPCUpdate, req)
}

// RevokeEgress idempotently removes an instance binding and severs all active
// outbound flows before leaving running state.
func (c *UDSEgressClient) RevokeEgress(ctx context.Context, req protocol.RevokeEgressRequest) (protocol.RevokeEgressResponse, error) {
	return egressCall[protocol.RevokeEgressResponse](ctx, c, protocol.EgressIPCRevoke, req)
}

// Each exchange owns its connection so cancellation can interrupt either
// direction without affecting other calls. Mutations are never replayed.
func egressCall[T any](ctx context.Context, c *UDSEgressClient, method string, payload any) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	req, err := protocol.NewEgressIPCRequest(rand.Text(), method, payload)
	if err != nil {
		return zero, types.NewError(types.ErrCodeInvalidInput, method, "", err)
	}
	conn, err := c.dialer.DialContext(ctx, "unix", c.socketPath)
	if err != nil {
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		return zero, types.NewError(types.ErrCodeUnavailable, method, "", err)
	}
	defer func() {
		_ = conn.Close()
	}()
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stop()
	if err := protocol.WriteEgressIPCRequest(conn, req); err != nil {
		return zero, types.NewError(types.ErrCodeUnavailable, method, "", errors.Join(ctx.Err(), err))
	}

	// Once a complete mutation frame is sent, only a correlated reply can
	// establish its outcome.
	failure := types.ErrCodeOutcomeUnknown
	if method == protocol.EgressIPCPing {
		failure = types.ErrCodeUnavailable
	}
	resp, err := protocol.ReadEgressIPCResponse(conn)
	if err != nil {
		return zero, types.NewError(failure, method, "", errors.Join(ctx.Err(), err))
	}
	if resp.ID != req.ID {
		return zero, types.NewError(failure, method, "", errors.New("egress response ID mismatch"))
	}
	if remote := resp.Error; remote != nil {
		e := types.NewError(remote.Code, method, remote.Message, remote)
		e.TargetID = remote.TargetID
		e.RetryAfterMs = remote.RetryAfterMs
		return zero, e
	}
	var result T
	if err := protocol.DecodeEgressIPCPayload(resp.Payload, &result); err != nil {
		return zero, types.NewError(failure, method, "", err)
	}
	return result, nil
}
