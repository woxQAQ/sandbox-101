//go:build linux

package ch

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestClientTypedRequestsAndSCMRights(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "api.sock")
	ln, err := net.ListenUnix("unix", &net.UnixAddr{
		Name: socket,
		Net:  "unix",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	type capturedReq struct {
		method string
		path   string
		body   []byte
		fds    int
	}
	received := make(chan capturedReq, 8)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := ln.AcceptUnix()
			if err != nil {
				return
			}
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			buf := make([]byte, 64<<10)
			oob := make([]byte, unix.CmsgSpace(4*4))
			n, oobn, _, _, err := conn.ReadMsgUnix(buf, oob)
			if err != nil {
				_ = conn.Close()
				return
			}
			fdCount := 0
			if oobn > 0 {
				msgs, parseErr := unix.ParseSocketControlMessage(oob[:oobn])
				if parseErr == nil {
					for _, m := range msgs {
						fds, fdErr := unix.ParseUnixRights(&m)
						if fdErr == nil {
							fdCount += len(fds)
							for _, fd := range fds {
								_ = unix.Close(fd)
							}
						}
					}
				}
			}
			// Read any remaining body if header and body arrived in separate writes.
			reader := bufio.NewReader(io.MultiReader(bytesReader(buf[:n]), conn))
			req, err := http.ReadRequest(reader)
			if err != nil {
				_ = conn.Close()
				return
			}
			body, _ := io.ReadAll(req.Body)
			_ = req.Body.Close()
			received <- capturedReq{
				method: req.Method,
				path:   req.URL.Path,
				body:   body,
				fds:    fdCount,
			}
			switch req.URL.Path {
			case "/api/v1/vm.info":
				payload := `{"state":"Running","config":{"net":[{"id":"net0","fds":[9]}]}}`
				_, _ = fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(payload), payload)
			case "/api/v1/vm.pause":
				_, _ = io.WriteString(conn, "HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n\r\nnot found")
			default:
				_, _ = io.WriteString(conn, "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
			}
			_ = conn.Close()
		}
	}()

	client := chClient{
		SocketPath: socket,
		Timeout:    5 * time.Second,
	}
	ctx := context.Background()

	if err := client.ping(ctx); err != nil {
		t.Fatal(err)
	}
	req := <-received
	if req.method != http.MethodGet || req.path != "/api/v1/vmm.ping" || req.fds != 0 {
		t.Fatalf("unexpected ping request: %+v", req)
	}

	if err := client.vmCreate(ctx, vmConfig{
		CPUs: cpusConfig{
			BootVCPUs: 2,
			MaxVCPUs:  2,
		},
		Memory: memoryConfig{
			Size: 256 << 20,
		},
		Payload: payloadConfig{
			Kernel:    "/boot/kernel",
			Initramfs: "/boot/initramfs",
			Cmdline:   "console=hvc0",
		},
		Vsock: vsockConfig{
			ID:     "vsock0",
			CID:    3,
			Socket: "/run/vsock",
		},
		Rng: rngConfig{
			Src: "/dev/urandom",
		},
		Console: consoleConfig{
			Mode: "Null",
		},
		Serial: consoleConfig{
			Mode: "Null",
		},
	}); err != nil {
		t.Fatal(err)
	}
	req = <-received
	var decoded vmConfig
	if err := json.Unmarshal(req.body, &decoded); err != nil || decoded.CPUs.BootVCPUs != 2 || decoded.Console.Mode != "Null" {
		t.Fatalf("unexpected vm.create body: %s err=%v", req.body, err)
	}

	rPipe, wPipe, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer rPipe.Close()
	defer wPipe.Close()
	if err := client.vmAddNet(ctx, netConfig{
		ID:        "net0",
		MAC:       "02:00:00:00:00:02",
		NumQueues: 2,
		QueueSize: 256,
	}, int(rPipe.Fd())); err != nil {
		t.Fatal(err)
	}
	req = <-received
	if req.path != "/api/v1/vm.add-net" || req.fds != 1 {
		t.Fatalf("expected 1 SCM_RIGHTS fd on vm.add-net, got %+v", req)
	}

	info, err := client.vmInfo(ctx)
	if err != nil || info.State != "Running" || len(info.Config.Net) != 1 || info.Config.Net[0].ID != "net0" {
		t.Fatalf("unexpected vm.info result: %+v err=%v", info, err)
	}
	<-received

	if err := client.vmPause(ctx); !errors.Is(err, errCHNotFound) {
		t.Fatalf("expected errCHNotFound on 404, got %v", err)
	}
	<-received

	if err := client.vmShutdown(ctx); err != nil {
		t.Fatal(err)
	}
	req = <-received
	if req.method != http.MethodPut || req.path != "/api/v1/vm.shutdown" {
		t.Fatalf("unexpected vm.shutdown request: %+v", req)
	}

	_ = ln.Close()
	<-done
}

type sliceReader struct {
	data []byte
}

func bytesReader(b []byte) io.Reader {
	return &sliceReader{
		data: b,
	}
}

func (r *sliceReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}
