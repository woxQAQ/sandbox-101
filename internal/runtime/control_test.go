package runtime

import (
	"bytes"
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

// Exercise a single exchange at the UDS boundary without a VMM or cgroup.
func controlPeer(t *testing.T, reply func(net.Conn, *protocol.Frame)) InstanceReceipt {
	t.Helper()
	path := filepath.Join(t.TempDir(), "private.sock")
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
		const connect = "CONNECT 2046\n"
		buf := make([]byte, len(connect))
		if _, err := io.ReadFull(c, buf); err != nil || string(buf) != connect {
			t.Errorf("control handshake %q, err %v", buf, err)
			return
		}
		io.WriteString(c, "OK 70000\n")
		f, err := protocol.ReadFrame(c)
		if err != nil || f.ID == "" || !f.EOF || f.Error != "" {
			t.Errorf("invalid control request %v, err %v", f, err)
			return
		}
		reply(c, f)
	}()
	return InstanceReceipt{
		Endpoints: Endpoints{
			VsockSocketPath: path,
		},
	}
}

func controlReply(t *testing.T, req *protocol.Frame, params any) *protocol.Frame {
	t.Helper()
	p, err := protocol.EncodeParams(params)
	if err != nil {
		t.Error(err)
	}
	return &protocol.Frame{
		ID:     req.ID,
		Method: req.Method,
		EOF:    true,
		Params: p,
	}
}

func TestControlRejectsUntrustedReplies(t *testing.T) {
	m := new(CloudHypervisorManager)
	ready := protocol.ControlPingResponse{
		Protocol: 1,
		Service:  "sandbox-agent",
		Portal:   "control",
	}
	peer := controlPeer(t, func(c net.Conn, req *protocol.Frame) {
		if req.Method != "ping" {
			t.Errorf("unexpected readiness request %q", req.Method)
		}
		protocol.WriteFrame(c, controlReply(t, req, ready))
	})
	if resp, err := m.PingControl(t.Context(), peer); err != nil || resp != ready {
		t.Fatalf("valid readiness response %+v, %v", resp, err)
	}
	for name, corrupt := range map[string]func(*protocol.Frame){
		"stale": func(f *protocol.Frame) {
			f.ID = "private"
		},
		"method": func(f *protocol.Frame) {
			f.Method = "private"
		},
		"partial": func(f *protocol.Frame) {
			f.EOF = false
		},
		"payload": func(f *protocol.Frame) {
			f.Data = []byte("private")
		},
		"failure": func(f *protocol.Frame) {
			f.Error = "private"
		},
		"extra": func(f *protocol.Frame) {
			f.Params["error_code"] = "private"
		},
		"workload": func(f *protocol.Frame) {
			f.Params["portal"] = "workload"
		},
		"version": func(f *protocol.Frame) {
			f.Params["protocol"] = 2
		},
		"service": func(f *protocol.Frame) {
			f.Params["service"] = "private"
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := controlPeer(t, func(c net.Conn, req *protocol.Frame) {
				f := controlReply(t, req, ready)
				corrupt(f)
				protocol.WriteFrame(c, f)
			})
			resp, err := m.PingControl(t.Context(), r)
			if err == nil || strings.Contains(err.Error(), "private") || resp != (protocol.ControlPingResponse{}) {
				t.Fatalf("unsafe result %+v, %v", resp, err)
			}
		})
	}
	r := InstanceReceipt{
		Endpoints: Endpoints{
			VsockSocketPath: filepath.Join(t.TempDir(), "private"),
		},
	}
	if _, err := m.PingControl(t.Context(), r); err == nil || strings.Contains(err.Error(), "private") {
		t.Fatalf("unsafe transport error %v", err)
	}
}

func TestControlHygiene(t *testing.T) {
	m := new(CloudHypervisorManager)
	ctx := t.Context()
	now := time.Unix(1<<54+1, 123456789)
	r := controlPeer(t, func(c net.Conn, req *protocol.Frame) {
		var ts protocol.ControlClockSyncRequest
		if err := protocol.DecodeParams(req.Params, &ts); err != nil || req.Method != "clock_sync" {
			t.Errorf("clock request %v, err %v", req, err)
		}
		if ts.UnixSeconds != uint64(now.Unix()) || ts.Nanoseconds != uint32(now.Nanosecond()) {
			t.Errorf("lost timestamp precision %+v", ts)
		}
		protocol.WriteFrame(c, controlReply(t, req, struct{}{}))
	})
	if err := m.SyncClock(ctx, r, now); err != nil {
		t.Fatal(err)
	}
	entropy := bytes.Repeat([]byte{0, 255}, 32)
	r = controlPeer(t, func(c net.Conn, req *protocol.Frame) {
		if req.Method != "reseed" || !bytes.Equal(req.Data, entropy) || len(req.Params) != 0 {
			t.Error("entropy must travel in the binary payload")
		}
		protocol.WriteFrame(c, controlReply(t, req, protocol.ControlReseedResponse{
			EntropyBytes: 32,
			ReseedIoctl:  true,
		}))
	})
	if _, err := m.ReseedCRNG(ctx, r, entropy); err == nil {
		t.Fatal("accepted partial entropy injection")
	}
	r = controlPeer(t, func(c net.Conn, req *protocol.Frame) {
		protocol.WriteFrame(c, controlReply(t, req, protocol.ControlReseedResponse{
			EntropyBytes: len(entropy),
			ReseedIoctl:  false,
		}))
	})
	if _, err := m.ReseedCRNG(ctx, r, entropy); !errors.Is(err, errControlResponse) {
		t.Fatalf("unconfirmed CRNG reseed returned %v", err)
	}
	activation := protocol.ControlActivateRequest{
		SandboxID:      "child",
		ResetIdentity:  true,
		Hostname:       "child",
		ResetWorkloads: true,
	}
	r = controlPeer(t, func(c net.Conn, req *protocol.Frame) {
		if req.Method != "activate" || req.Params["reset_workloads"] != true || req.Params["reset_identity"] != true {
			t.Error("missing activation reset")
		}
		protocol.WriteFrame(c, controlReply(t, req, protocol.ControlActivateResponse{
			SandboxID:  "child",
			Hostname:   "parent",
			Generation: 2,
		}))
	})
	if _, err := m.ActivateGuest(ctx, r, activation); err == nil {
		t.Fatal("accepted inherited hostname")
	}
	r = controlPeer(t, func(c net.Conn, req *protocol.Frame) {
		protocol.WriteFrame(c, controlReply(t, req, map[string]any{
			"sandbox_id": "child",
			"hostname":   "",
			"generation": 1,
		}))
	})
	if _, err := m.ActivateGuest(ctx, r, protocol.ControlActivateRequest{
		SandboxID: "child",
	}); err != nil {
		t.Fatalf("activation without identity reset failed %v", err)
	}
}

func TestControlFreezeAndThaw(t *testing.T) {
	m := new(CloudHypervisorManager)
	r := controlPeer(t, func(c net.Conn, req *protocol.Frame) {
		if req.Method != "quiesce" || req.Params["freeze_filesystem"] != true {
			t.Error("missing FIFREEZE request")
		}
		protocol.WriteFrame(c, controlReply(t, req, protocol.ControlQuiesceResponse{
			Frozen:   true,
			Sessions: 1,
		}))
	})
	if resp, err := m.QuiesceGuest(t.Context(), r, true); err != nil || !resp.Frozen || resp.Sessions != 1 {
		t.Fatalf("online freeze %+v, %v", resp, err)
	}
	r = controlPeer(t, func(c net.Conn, req *protocol.Frame) {
		protocol.WriteFrame(c, controlReply(t, req, protocol.ControlQuiesceResponse{
			Quiescent: true,
		}))
	})
	if _, err := m.QuiesceGuest(t.Context(), r, true); err == nil {
		t.Fatal("accepted unfrozen filesystem")
	}
	r = controlPeer(t, func(c net.Conn, req *protocol.Frame) {
		protocol.WriteFrame(c, controlReply(t, req, map[string]any{
			"quiescent": false,
			"frozen":    nil,
		}))
	})
	if _, err := m.UnquiesceGuest(t.Context(), r); err == nil {
		t.Fatal("accepted unconfirmed thaw")
	}
}

func TestControlCancelAfterRequest(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r := controlPeer(t, func(c net.Conn, req *protocol.Frame) {
		cancel()
		if _, err := c.Read(make([]byte, 1)); err != io.EOF {
			t.Errorf("expected stream close, got %v", err)
		}
	})
	if _, err := new(CloudHypervisorManager).PingControl(ctx, r); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
