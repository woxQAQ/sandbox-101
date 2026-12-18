package egress

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

func ipcConfig(t *testing.T) Config {
	dir := t.TempDir()
	return Config{
		ControlSocketPath: dir + "/ctl",
		KeyDir:            dir + "/keys",
		AuditLogPath:      dir + "/audit",
		AllowRoot:         true,
	}
}

func ipcDial(t *testing.T, path string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("unix", path, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
	})
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return conn
}

func startIPC(t *testing.T, cfg Config) (context.CancelFunc, <-chan error) {
	t.Helper()
	svc, err := NewService(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = svc.Close()
	})
	srv, err := NewServer(cfg, svc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = srv.Close()
	})
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ctx)
	}()
	return cancel, done
}

type ipcClient struct {
	net.Conn

	t *testing.T
}

func (c ipcClient) call(method string, payload any) *protocol.EgressIPCResponse {
	c.t.Helper()
	req, err := protocol.NewEgressIPCRequest("id_"+method, method, payload)
	if err != nil {
		c.t.Fatal(err)
	}
	if err := protocol.WriteEgressIPCRequest(c, req); err != nil {
		c.t.Fatal(err)
	}
	resp, err := protocol.ReadEgressIPCResponse(c)
	if err != nil {
		c.t.Fatal(err)
	}
	if resp.ID != req.ID {
		c.t.Fatalf("unexpected response ID %q", resp.ID)
	}
	return resp
}

func (c ipcClient) expect(method string, payload, dst any) {
	c.t.Helper()
	resp := c.call(method, payload)
	if resp.Error != nil {
		c.t.Fatal(resp.Error)
	}
	if err := protocol.DecodeEgressIPCPayload(resp.Payload, dst); err != nil {
		c.t.Fatal(err)
	}
}

func TestIPCBindingLifecycle(t *testing.T) {
	cfg := ipcConfig(t)
	startIPC(t, cfg)
	client := ipcClient{ipcDial(t, cfg.ControlSocketPath), t}
	bind := protocol.BindEgressRequest{
		Namespace:  "team",
		SandboxID:  "box",
		InstanceID: "vm",
		Endpoint: protocol.EgressVsockEndpoint{
			SocketPath: cfg.ControlSocketPath + "-vm",
			HTTPPort:   protocol.EgressHTTPVsockPort,
			SOCKS5Port: protocol.EgressSOCKS5VsockPort,
		},
	}
	var bound protocol.BindEgressResponse
	client.expect(protocol.EgressIPCBind, bind, &bound)
	var ping protocol.EgressPingResponse
	client.expect(protocol.EgressIPCPing, nil, &ping)
	if !bound.Bound || !ping.Ready || len(ping.Bindings) != 1 || ping.Bindings[0].InstanceID != bind.InstanceID {
		t.Fatal("binding missing from reconciliation")
	}
	update := protocol.UpdateEgressRequest{
		Namespace:  "private-canary",
		SandboxID:  "box",
		InstanceID: "vm",
	}
	resp := client.call(protocol.EgressIPCUpdate, update)
	wire, err := json.Marshal(resp)
	if err != nil || strings.Contains(string(wire), update.Namespace) {
		t.Fatal("invalid or unsanitized error response")
	}
	if resp.Error == nil || resp.Error.Code != types.ErrCodeNotFound || resp.Error.RequestID != resp.ID {
		t.Fatalf("unexpected cross-namespace result %+v", resp)
	}
	if resp.Error.Message != types.SanitizeText(resp.Error.Message) {
		t.Fatal("internal diagnostic crossed IPC boundary")
	}
	update.Namespace = bind.Namespace
	var updated protocol.UpdateEgressResponse
	client.expect(protocol.EgressIPCUpdate, update, &updated)
	var revoked protocol.RevokeEgressResponse
	client.expect(protocol.EgressIPCRevoke, protocol.RevokeEgressRequest{
		SandboxID:  "box",
		InstanceID: "vm",
	}, &revoked)
	ping = protocol.EgressPingResponse{}
	client.expect(protocol.EgressIPCPing, nil, &ping)
	if !updated.Updated || !revoked.Revoked || len(ping.Bindings) != 0 {
		t.Fatal("binding survived revocation or did not accept an authorized update")
	}
}

func TestIPCShutdownInterruptsPartialFrame(t *testing.T) {
	cfg := ipcConfig(t)
	cancel, done := startIPC(t, cfg)
	partial := ipcClient{ipcDial(t, cfg.ControlSocketPath), t}
	partial.expect(protocol.EgressIPCPing, nil, &protocol.EgressPingResponse{})
	if _, err := partial.Write([]byte{0, 0}); err != nil {
		t.Fatal(err)
	}
	malformed := ipcDial(t, cfg.ControlSocketPath)
	if _, err := malformed.Write([]byte{0xff, 0xff, 0xff, 0xff}); err != nil {
		t.Fatal(err)
	}
	if _, err := malformed.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("malformed frame did not close connection: %v", err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown blocked on incomplete frame")
	}
	if _, err := partial.Read(make([]byte, 1)); !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("partial client still connected: %v", err)
	}
	if _, err := os.Lstat(cfg.ControlSocketPath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("socket survived shutdown: %v", err)
	}
}

func TestIPCRejectsForeignUID(t *testing.T) {
	if os.Getenv("SILO_TEST_FOREIGN_PEER") == "1" {
		conn := ipcDial(t, "ctl")
		req, err := protocol.NewEgressIPCRequest("peer", protocol.EgressIPCPing, nil)
		if err != nil {
			t.Fatal(err)
		}
		err = protocol.WriteEgressIPCRequest(conn, req)
		if err == nil {
			_, err = protocol.ReadEgressIPCResponse(conn)
		}
		if !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) && !errors.Is(err, syscall.EPIPE) {
			t.Fatalf("unexpected result from foreign peer: %v", err)
		}
		return
	}
	if os.Geteuid() != 0 {
		t.Skip("changing the connecting process UID requires root")
	}
	cfg := ipcConfig(t)
	startIPC(t, cfg)
	// Retain group access so only SO_PEERCRED can prevent this ping.
	t.Chdir(filepath.Dir(cfg.ControlSocketPath))
	if err := os.Chmod(".", 0o710); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "/proc/self/exe", "-test.run=^TestIPCRejectsForeignUID$")
	cmd.Env = append(os.Environ(), "SILO_TEST_FOREIGN_PEER=1")
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Credential: &syscall.Credential{
			Uid: 65534,
			Gid: uint32(os.Getegid()),
		},
	}
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("foreign peer: %v %s", err, output)
	}
}

func TestIPCShutdownPreservesReplacement(t *testing.T) {
	cfg := ipcConfig(t)
	cancel, done := startIPC(t, cfg)
	path := cfg.ControlSocketPath
	if err := os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	replacement, err := listenUnix(path, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	cancel()
	if err := <-done; err != nil && !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatal(err)
	}
	ipcDial(t, path)
}

func TestUnixSocketPreservesPendingBind(t *testing.T) {
	path := t.TempDir() + "/pending"
	fd, err := syscall.Socket(syscall.AF_UNIX, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	if err := syscall.Bind(fd, &syscall.SockaddrUnix{
		Name: path,
	}); err != nil {
		t.Fatal(err)
	}
	// A normal stream dial gets ECONNREFUSED in the gap between bind and listen.
	if ln, err := listenUnix(path, 0o600); err == nil {
		ln.Close()
		t.Fatal("stole the socket before the first binder could listen")
	}
	if err := syscall.Listen(fd, 1); err != nil {
		t.Fatal(err)
	}
	ipcDial(t, path)
}

func TestUnixSocketReclamation(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/s"
	first, err := listenUnix(path, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	first.SetUnlinkOnClose(false)
	defer first.Close()
	if other, err := listenUnix(path, 0o600); err == nil {
		other.Close()
		t.Fatal("replaced a live listener")
	}
	ipcDial(t, path)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	// The proxy can create entries and traverse the instance directory but
	// cannot list it, including on restart after an unclean shutdown.
	if err := os.Chmod(dir, 0o300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(dir, 0o700)
	})
	ln, err := listenUnix(path, 0o660)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	info, err := os.Lstat(path)
	if err != nil || info.Mode().Perm() != 0o660 {
		t.Fatalf("incorrect replacement socket permissions: %v %v", info, err)
	}
	if err := os.WriteFile(dir+"/file", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(dir+"/missing", dir+"/link"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{dir + "/file", dir + "/link", dir} {
		before, err := os.Lstat(name)
		if err != nil {
			t.Fatal(err)
		}
		if ln, err := listenUnix(name, 0o600); err == nil {
			ln.Close()
			t.Fatalf("replaced %s", name)
		}
		after, err := os.Lstat(name)
		if err != nil || !os.SameFile(before, after) {
			t.Fatalf("damaged %s", name)
		}
	}
}
