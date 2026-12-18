package api

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/core"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

type gatedEngine struct {
	core.Engine

	gate     *core.AdmissionGate
	released chan struct{}
}

func (e *gatedEngine) AcquireWorkloadTicket(ctx context.Context, req core.WorkloadAccessRequest) (*core.WorkloadTicket, error) {
	if req.Namespace != "tenant" || req.SandboxID != "parent" || req.Action != types.ActionPortOpen || req.Port != 8000 {
		return nil, forbidden
	}
	ticket, err := e.gate.Admit(ctx, req.SandboxID)
	if err != nil {
		return nil, err
	}
	release := ticket.Release
	ticket.Release = func() {
		release()
		close(e.released)
	}
	return ticket, nil
}

func portClient(t *testing.T, engine *gatedEngine, dial func(context.Context, string, uint32) (net.Conn, error)) *net.TCPConn {
	t.Helper()
	engine.gate.Open("instance", "/vsock")
	h, auth := signedHandler(t, BusinessConfig{
		Engine:    engine,
		DialVsock: dial,
	}, types.ActionPortOpen)
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	t.Cleanup(engine.gate.CloseAndSever)
	c, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c.Close()
	})
	c.SetDeadline(time.Now().Add(5 * time.Second))
	_, err = fmt.Fprintf(c, "GET /v1/sandboxes/parent/ports/8000 HTTP/1.1\r\nHost: silo\r\nAuthorization: %s\r\nConnection: keep-alive, Upgrade\r\nUpgrade: silo-v1\r\n\r\nfirst", auth)
	if err != nil {
		t.Fatal(err)
	}
	return c.(*net.TCPConn)
}

func TestGateSeversPendingAndActivePort(t *testing.T) {
	for _, phase := range []string{"dial", "handshake", "bridge"} {
		t.Run(phase, func(t *testing.T) {
			engine := &gatedEngine{
				gate:     core.NewAdmissionGate(),
				released: make(chan struct{}),
			}
			host, guest := net.Pipe()
			defer host.Close()
			defer guest.Close()
			guest.SetDeadline(time.Now().Add(5 * time.Second))
			started := make(chan struct{})
			client := portClient(t, engine, func(ctx context.Context, _ string, _ uint32) (net.Conn, error) {
				close(started)
				if phase == "dial" {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return host, nil
			})
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("dial never started")
			}
			reader := bufio.NewReader(client)
			if phase != "dial" {
				req, err := protocol.ReadFrame(guest)
				if err != nil {
					t.Fatal(err)
				}
				if phase == "bridge" {
					req.Params = map[string]any{
						"ready": true,
					}
					req.EOF = false
					if err := protocol.WriteFrame(guest, req); err != nil {
						t.Fatal(err)
					}
					resp, err := http.ReadResponse(reader, nil)
					if err != nil || resp.StatusCode != 101 {
						t.Fatalf("upgrade %v %v", resp, err)
					}
				}
			}
			engine.gate.CloseAndSever()
			select {
			case <-engine.released:
			case <-time.After(5 * time.Second):
				t.Fatal("ticket survived gate closure")
			}
			if phase == "bridge" {
				if _, err := reader.ReadByte(); err != io.EOF {
					t.Fatalf("client still open: %v", err)
				}
			} else {
				resp, err := http.ReadResponse(reader, nil)
				if err != nil || resp.StatusCode != 503 || resp.Header.Get("Upgrade") != "" {
					t.Fatalf("premature upgrade %v %v", resp, err)
				}
			}
		})
	}
}

func TestPortRefusalNeverBridgesClientBytes(t *testing.T) {
	engine := &gatedEngine{
		gate:     core.NewAdmissionGate(),
		released: make(chan struct{}),
	}
	host, guest := net.Pipe()
	defer host.Close()
	defer guest.Close()
	guest.SetDeadline(time.Now().Add(5 * time.Second))
	client := portClient(t, engine, func(context.Context, string, uint32) (net.Conn, error) {
		return host, nil
	})
	req, err := protocol.ReadFrame(guest)
	if err != nil {
		t.Fatal(err)
	}
	req.Error = "private guest diagnostics"
	req.Params = map[string]any{
		"error_code": "internal",
	}
	req.EOF = true
	if err := protocol.WriteFrame(guest, req); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(client)
	resp, err := http.ReadResponse(reader, nil)
	if err != nil || resp.StatusCode != 101 || resp.Header.Get(HeaderPortStatus) != PortStatusRefused {
		t.Fatalf("refused port escaped into engine errors: %v %v", resp, err)
	}
	if data, err := io.ReadAll(guest); err != nil || len(data) != 0 {
		t.Fatalf("forwarded client data after refusal: %q %v", data, err)
	}
	if data, err := io.ReadAll(reader); err != nil || len(data) != 0 {
		t.Fatalf("exposed guest diagnostics: %q %v", data, err)
	}
}

func TestPortUpgradePreservesReadAheadAndHalfClose(t *testing.T) {
	listener, err := net.ListenUnix("unix", &net.UnixAddr{
		Name: t.TempDir() + "/guest",
		Net:  "unix",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	listener.SetDeadline(time.Now().Add(5 * time.Second))
	engine := &gatedEngine{
		gate:     core.NewAdmissionGate(),
		released: make(chan struct{}),
	}
	client := portClient(t, engine, func(ctx context.Context, _ string, _ uint32) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", listener.Addr().String())
	})
	guest, err := listener.AcceptUnix()
	if err != nil {
		t.Fatal(err)
	}
	defer guest.Close()
	guest.SetDeadline(time.Now().Add(5 * time.Second))
	req, err := protocol.ReadFrame(guest)
	if err != nil {
		t.Fatal(err)
	}
	var port protocol.PortForwardRequest
	if protocol.DecodeParams(req.Params, &port) != nil || port.Port != 8000 {
		t.Fatal("client bytes displaced the authorized port")
	}
	var response bytes.Buffer
	req.Params = map[string]any{
		"ready": true,
	}
	req.EOF = false
	if err := protocol.WriteFrame(&response, req); err != nil {
		t.Fatal(err)
	}
	response.WriteString("banner")
	if _, err := response.WriteTo(guest); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(client)
	resp, err := http.ReadResponse(reader, nil)
	if err != nil || resp.StatusCode != 101 {
		t.Fatalf("upgrade %v %v", resp, err)
	}
	if err := client.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if b, err := io.ReadAll(guest); err != nil || string(b) != "first" {
		t.Fatalf("request %q %v", b, err)
	}
	if _, err := io.WriteString(guest, "tail"); err != nil {
		t.Fatal(err)
	}
	if err := guest.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if b, err := io.ReadAll(reader); err != nil || string(b) != "bannertail" {
		t.Fatalf("response %q %v", b, err)
	}
}
