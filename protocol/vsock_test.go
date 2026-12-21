package protocol_test

import (
	"context"
	"errors"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/silo/protocol"
)

func vsockPeer(t *testing.T, reply func(net.Conn)) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "v")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	t.Cleanup(func() {
		ln.Close()
		<-done
	})
	go func() {
		defer close(done)
		c, err := ln.Accept()
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		c.SetDeadline(time.Now().Add(5 * time.Second))
		const want = "CONNECT 70000\n"
		b := make([]byte, len(want))
		if _, err := io.ReadFull(c, b); err != nil || string(b) != want {
			t.Errorf("connect request %q, err %v", b, err)
			return
		}
		reply(c)
	}()
	return path
}

func TestVsockRejectsMalformedReplies(t *testing.T) {
	for _, line := range []string{
		"OK 4294967296\n",
		"OK +1\n",
		"OK  1\n",
		"OK 1\r\n",
		"OK 1 extra\n",
		"OK 1",
		"ERR private\n",
		"OK " + strings.Repeat("0", 124) + "1\n",
	} {
		path := vsockPeer(t, func(c net.Conn) {
			io.WriteString(c, line)
		})
		conn, err := protocol.DialVsockPort(t.Context(), path, 70000)
		if conn != nil || err == nil || strings.Contains(err.Error(), "private") {
			t.Fatalf("reply %q returned %v, %v", line, conn, err)
		}
	}
}

func TestVsockCancelDuringHandshake(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	path := vsockPeer(t, func(c net.Conn) {
		cancel()
		if _, err := c.Read(make([]byte, 1)); err != io.EOF {
			t.Errorf("expected peer close, got %v", err)
		}
	})
	if _, err := protocol.DialVsockPort(ctx, path, 70000); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestVsockEndpointConfinement(t *testing.T) {
	for _, path := range []string{"", "@abstract", "relative", "/run/../other", "/run/io\x00"} {
		if _, err := protocol.VsockListenerPath(path, 2049); err == nil {
			t.Fatalf("accepted unsafe UDS path %q", path)
		}
	}
	base := filepath.Join(t.TempDir(), "vsock")
	path, err := protocol.VsockListenerPath(base, protocol.EgressHTTPVsockPort)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	conn, err := net.Dial("unix", base+"_2049")
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
}
