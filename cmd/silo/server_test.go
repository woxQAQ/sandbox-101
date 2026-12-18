package main

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Shutdown must drain ordinary HTTP requests and interrupt upgraded streams
// before returning ownership of the service to the caller.
func TestShutdownWithActiveUpgrade(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := DaemonConfig{
		AdminSocketPath:     filepath.Join(t.TempDir(), "admin.sock"),
		MaintenanceInterval: time.Hour,
		ShutdownTimeout:     3 * time.Second,
	}
	uds, err := cfg.listenAdmin()
	if err != nil {
		t.Fatal(err)
	}
	defer uds.Close()
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer tcp.Close()
	active := make(chan struct{})
	admin := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(active)
			<-ctx.Done()
			w.WriteHeader(http.StatusNoContent)
		}),
	}
	released := make(chan struct{})
	business := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, _, err := http.NewResponseController(w).Hijack()
			if err != nil {
				t.Error(err)
				cancel()
				return
			}
			defer close(released)
			defer conn.Close()
			cancel()
			_, _ = io.Copy(io.Discard, conn)
			<-r.Context().Done()
		}),
	}
	done := make(chan error, 1)
	go func() {
		done <- (daemon{
			cfg:    cfg,
			stderr: io.Discard,
		}).run(ctx, endpoint{admin, uds}, endpoint{business, tcp})
	}()
	local := sendRequest(t, uds)
	select {
	case <-active:
	case <-time.After(5 * time.Second):
		t.Fatal("admin did not accept request")
	}
	remote := sendRequest(t, tcp)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown blocked on upgraded connection")
	}
	select {
	case <-released:
	default:
		t.Fatal("service could close before stream release")
	}
	checkShutdown(t, local, remote, cfg.AdminSocketPath)
}

func checkShutdown(t *testing.T, local, remote net.Conn, socket string) {
	t.Helper()
	reply, err := http.ReadResponse(bufio.NewReader(local), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reply.Body.Close()
	if reply.StatusCode != http.StatusNoContent {
		t.Fatalf("admin response %s", reply.Status)
	}
	if _, err := remote.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("upgraded client: %v", err)
	}
	if _, err := os.Lstat(socket); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("admin socket left behind: %v", err)
	}
}

// A restart may reclaim a crashed daemon's socket, but a competing startup
// must leave the active listener reachable at the original path.
func TestAdminSocketOwnership(t *testing.T) {
	path := filepath.Join(t.TempDir(), "admin.sock")
	cfg := DaemonConfig{
		AdminSocketPath: path,
	}
	original, err := cfg.listenAdmin()
	if err != nil {
		t.Fatal(err)
	}
	original.SetUnlinkOnClose(false)
	defer original.Close()
	if competing, err := cfg.listenAdmin(); err == nil {
		competing.Close()
		t.Fatal("competing startup replaced a live socket")
	}
	client, err := net.DialTimeout("unix", path, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.Close()
	if err := original.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := cfg.listenAdmin()
	if err != nil {
		t.Fatal(err)
	}
	restarted.Close()
}

func sendRequest(t *testing.T, ln net.Listener) net.Conn {
	t.Helper()
	addr := ln.Addr()
	conn, err := net.DialTimeout(addr.Network(), addr.String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
	})
	if err := conn.SetDeadline(time.Now().Add(6 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	return conn
}
