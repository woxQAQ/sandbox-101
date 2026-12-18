package core

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

func egressSocket(t *testing.T) (*UDSEgressClient, *net.UnixListener) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ipc")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{
		Net:  "unix",
		Name: path,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = listener.Close()
	})
	if err := listener.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	client, err := NewUDSEgressClient(path, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return client, listener
}

func readEgressCall(t *testing.T, listener *net.UnixListener) (*net.UnixConn, *protocol.EgressIPCRequest) {
	t.Helper()
	conn, err := listener.AcceptUnix()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
	})
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	req, err := protocol.ReadEgressIPCRequest(conn)
	if err != nil {
		t.Fatal(err)
	}
	return conn, req
}

func TestUDSEgressFrameCorrelation(t *testing.T) {
	client, listener := egressSocket(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	request := protocol.UpdateEgressRequest{
		Namespace:  "tenant",
		SandboxID:  "s",
		InstanceID: "i",
	}
	type result struct {
		response protocol.UpdateEgressResponse
		err      error
	}
	call := func() <-chan result {
		done := make(chan result, 1)
		go func() {
			response, err := client.UpdateEgress(ctx, request)
			done <- result{response, err}
		}()
		return done
	}
	first := call()
	conn, req := readEgressCall(t, listener)
	var policy protocol.UpdateEgressRequest
	if err := protocol.DecodeEgressIPCPayload(req.Payload, &policy); err != nil {
		t.Fatal(err)
	}
	if req.Method != protocol.EgressIPCUpdate || policy.Namespace != request.Namespace || policy.SandboxID != request.SandboxID || policy.InstanceID != request.InstanceID {
		t.Fatal("update routed to wrong binding")
	}
	second := call()
	other, next := readEgressCall(t, listener)
	if req.ID == next.ID {
		t.Fatal("concurrent requests shared an ID")
	}
	reply := &protocol.EgressIPCResponse{
		ID:      req.ID,
		Payload: json.RawMessage(`{"updated":true,"severed_flows":7}`),
	}
	for _, peer := range []*net.UnixConn{other, conn} {
		if err := protocol.WriteEgressIPCResponse(peer, reply); err != nil {
			t.Fatal(err)
		}
	}
	if r := <-second; r.response.Updated || types.ToAPIError(r.err, "").Code != types.ErrCodeOutcomeUnknown {
		t.Fatalf("misdirected reply: %+v", r)
	}
	if r := <-first; r.err != nil || !r.response.Updated || r.response.SeveredFlows != 7 {
		t.Fatalf("correlated reply: %+v", r)
	}
}

func TestUDSEgressRemoteRejection(t *testing.T) {
	client, listener := egressSocket(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := client.BindEgress(ctx, protocol.BindEgressRequest{
			Namespace:  "tenant",
			SandboxID:  "s",
			InstanceID: "i",
			Endpoint: protocol.EgressVsockEndpoint{
				SocketPath: "/vsock",
				HTTPPort:   80,
				SOCKS5Port: 1080,
			},
		})
		done <- err
	}()
	conn, req := readEgressCall(t, listener)
	remote := types.NewError(types.ErrCodeConflict, "bind", "", nil).Public(req.ID)
	if err := protocol.WriteEgressIPCResponse(conn, &protocol.EgressIPCResponse{
		ID:    req.ID,
		Error: &remote,
	}); err != nil {
		t.Fatal(err)
	}
	if got := types.ToAPIError(<-done, ""); got.Code != remote.Code || got.Recovery != remote.Recovery {
		t.Fatalf("lost authoritative rejection: %+v", got)
	}
}

func TestUDSEgressCancelPendingRead(t *testing.T) {
	client, listener := egressSocket(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := client.Ping(ctx)
		done <- err
	}()
	conn, _ := readEgressCall(t, listener)
	cancel()
	if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("connection after cancellation: %v", err)
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("pending read: %v", err)
	}
}
