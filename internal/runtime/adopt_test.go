package runtime

import (
	"bufio"
	"fmt"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/protocol"
)

func TestRefuseRootOrUnchangedCredentials(t *testing.T) {
	cfg := Config{
		RunDir:                "/run/silo",
		CgroupRoot:            "/sys/fs/cgroup/silo",
		CloudHypervisorBinary: "/bin/cloud-hypervisor",
		VMMUID:                1001,
		VMMGID:                1002,
	}
	if _, err := NewCloudHypervisorManager(cfg); err != nil {
		t.Fatal(err)
	}
	_, req, _ := snapshotFixture(t)
	launch := LauncherConfig{
		InstanceID:            req.InstanceID,
		Boot:                  req.Boot,
		CloudHypervisorBinary: cfg.CloudHypervisorBinary,
		NetNSPath:             "/host/netns",
		JailRootDir:           "/host/jail",
		RunIODir:              "/host/io",
		CaptureDir:            "/host/capture",
		VMMUID:                cfg.VMMUID,
		VMMGID:                cfg.VMMGID,
	}
	if err := launch.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, ids := range [][2]uint32{
		{0, 1002},
		{1001, 0},
		{math.MaxUint32, 1002},
		{1001, math.MaxUint32},
	} {
		cfg.VMMUID, cfg.VMMGID = ids[0], ids[1]
		launch.VMMUID, launch.VMMGID = ids[0], ids[1]
		if _, err := NewCloudHypervisorManager(cfg); err == nil || launch.Validate() == nil {
			t.Fatalf("accepted unsafe VMM credentials %v", ids)
		}
	}
}

func TestAdoptionRejectsReusedProcessIdentity(t *testing.T) {
	m, target := instanceDirs(t)
	start, err := processStart(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	boot, err := readBootID()
	if err != nil {
		t.Fatal(err)
	}
	r := InstanceReceipt{
		InstanceID:        target.InstanceID,
		PID:               os.Getpid(),
		BootID:            boot,
		StartTime:         start,
		RunDir:            target.RunDir,
		CgroupPath:        target.CgroupPath,
		NetNSPath:         target.NetNSPath,
		Endpoints:         instanceEndpoints(target.RunDir),
		CompatFingerprint: "test",
	}
	putCgroupFiles(t, target.CgroupPath, map[string]string{
		"cgroup.procs":  fmt.Sprintln(r.PID),
		"cgroup.events": "populated 1\n",
	})
	if err := m.verifyIdentity(r); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*InstanceReceipt){
		func(r *InstanceReceipt) {
			r.BootID = "previous"
		},
		func(r *InstanceReceipt) {
			r.StartTime++
		},
		func(r *InstanceReceipt) {
			r.PID++
		},
		func(r *InstanceReceipt) {
			r.Endpoints.APISocketPath = "/unrelated"
		},
		func(r *InstanceReceipt) {
			r.CgroupPath = filepath.Dir(r.CgroupPath)
		},
	} {
		stale := r
		mutate(&stale)
		if err := m.verifyIdentity(stale); err == nil {
			t.Fatal("accepted stale or redirected process receipt")
		}
	}
	if err := os.Symlink("/proc/self/ns/net", r.NetNSPath); err != nil {
		t.Fatal(err)
	}
	if err := m.verifyProcess(r); err == nil {
		t.Fatal("accepted host network namespace")
	}
}

// One UDS exchange exercises SO_PEERCRED and the real HTTP parser together.
func vmInfoSocket(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "api")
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
			return
		}
		defer c.Close()
		c.SetDeadline(time.Now().Add(3 * time.Second))
		req, err := http.ReadRequest(bufio.NewReader(c))
		if err != nil {
			return
		}
		defer req.Body.Close()
		if req.Method != "GET" || req.URL.Path != "/api/v1/vm.info" {
			t.Error("unexpected adoption request")
			return
		}
		fmt.Fprintf(c, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
	}()
	return path
}

func TestAdoptionRequiresVMMAndGuestHealth(t *testing.T) {
	m := new(CloudHypervisorManager)
	const paused = `{"state":"Paused","config":{}}`
	const running = `{"state":"Running","config":{}}`
	r := InstanceReceipt{
		PID: os.Getpid(),
	}
	for _, body := range []string{
		`{"state":"Paused"}`,
		`{"state":"Paused","config":{"net":[{}]}}`,
		`{"state":"Shutdown","config":{}}`,
		running,
	} {
		r.Endpoints.APISocketPath = vmInfoSocket(t, body)
		if _, err := m.verifyVMM(t.Context(), r); err == nil {
			t.Fatalf("accepted unhealthy VM %s", body)
		}
	}
	r.Endpoints.APISocketPath = vmInfoSocket(t, paused)
	r.PID++
	if _, err := m.verifyVMM(t.Context(), r); err == nil {
		t.Fatal("accepted a socket owned by another process")
	}
	r.PID--
	r.Endpoints.APISocketPath = vmInfoSocket(t, paused)
	if state, err := m.verifyVMM(t.Context(), r); err != nil || state != VMStatePaused {
		t.Fatalf("paused VM: %v, %v", state, err)
	}
	peer := controlPeer(t, func(c net.Conn, req *protocol.Frame) {
		protocol.WriteFrame(c, controlReply(t, req, protocol.ControlPingResponse{
			Protocol: protocol.ProtocolVersion,
			Portal:   "control",
			Service:  "sandbox-agent",
		}))
	})
	r.Endpoints.VsockSocketPath = peer.Endpoints.VsockSocketPath
	r.Endpoints.APISocketPath = vmInfoSocket(t, running)
	if state, err := m.verifyVMM(t.Context(), r); err != nil || state != VMStateRunning {
		t.Fatalf("healthy VM: %v, %v", state, err)
	}
}
