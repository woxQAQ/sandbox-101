package guestimage

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/fsx"
	"github.com/woxQAQ/silo/internal/host/guest"
	"github.com/woxQAQ/silo/internal/host/storage"
	"github.com/woxQAQ/silo/protocol"
)

// GuestVM drives one standalone Cloud Hypervisor VMM process directly over its
// HTTP API and virtio-vsock multiplex socket.
type GuestVM struct {
	Dir     string
	Vsock   string
	socket  string
	command *exec.Cmd
	client  *http.Client
	stopped bool
}

// Request describes one raw protocol RPC sent to a GuestVM vsock port.
type Request struct {
	Port   int
	Method string
	Params map[string]any
	Data   []byte
}

// StartVM launches a standalone Cloud Hypervisor process with API/vsock sockets
// placed in a short temp dir and registers automatic cleanup on t.
func StartVM(t *testing.T, hypervisor, dir string) *GuestVM {
	t.Helper()
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	sockets, err := os.MkdirTemp("", "sandbox-vm-")
	if err != nil {
		t.Fatal(err)
	}
	vm := &GuestVM{
		Dir:    dir,
		socket: filepath.Join(sockets, "api"),
		Vsock:  filepath.Join(sockets, "vsock"),
	}
	logFile, err := os.Create(filepath.Join(dir, "hypervisor.log"))
	if err != nil {
		t.Fatal(err)
	}
	vm.command = exec.Command(hypervisor, "--api-socket", vm.socket)
	vm.command.Stdout, vm.command.Stderr = logFile, logFile
	if err := vm.command.Start(); err != nil {
		t.Fatal(err)
	}
	_ = logFile.Close()
	t.Cleanup(func() {
		vm.Stop()
		_ = os.RemoveAll(sockets)
	})
	vm.client = &http.Client{
		Timeout: 45 * time.Second,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", vm.socket)
			},
		},
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(vm.socket); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("VMM API unavailable; inspect %s", dir)
		}
		time.Sleep(20 * time.Millisecond)
	}
	return vm
}

// Stop terminates the standalone Cloud Hypervisor process.
func (vm *GuestVM) Stop() {
	if !vm.stopped {
		vm.stopped = true
		vm.client.CloseIdleConnections()
		_ = vm.command.Process.Kill()
		_ = vm.command.Wait()
	}
}

// API sends a PUT request to Cloud Hypervisor's /api/v1/<endpoint>.
func (vm *GuestVM) API(t *testing.T, endpoint string, body any) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequest(http.MethodPut, "http://localhost/api/v1/"+endpoint, reader)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	response, err := vm.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = response.Body.Close()
	}()
	data, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil || response.StatusCode != http.StatusNoContent && response.StatusCode != http.StatusOK {
		t.Fatalf("%s: %d %s %v; artifacts %s", endpoint, response.StatusCode, data, err, vm.Dir)
	}
}

// Ready waits until the guest system agent reports healthy over vsock.
func (vm *GuestVM) Ready(t *testing.T, ctx context.Context, restored bool) {
	t.Helper()
	if err := guest.SystemAgent(ctx, vm.Vsock, "guest-image-fixture", restored); err != nil {
		t.Fatalf("real guest readiness: %v; inspect %s", err, vm.Dir)
	}
}

// TryRPC sends one protocol request to vm's vsock port and returns reply params,
// output, and any protocol error string without failing the test on protocol errors.
func (vm *GuestVM) TryRPC(t *testing.T, request Request) (map[string]any, string, string) {
	port, method, params, data := request.Port, request.Method, request.Params, request.Data
	t.Helper()
	conn, err := net.DialTimeout("unix", vm.Vsock, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = conn.Close()
	}()
	_ = conn.SetDeadline(time.Now().Add(45 * time.Second))
	if _, err := fmt.Fprintf(conn, "CONNECT %d\n", port); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	line, err := reader.ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "OK ") {
		t.Fatalf("vsock handshake %q: %v", line, err)
	}
	id := fmt.Sprintf("fixture-%d", time.Now().UnixNano())
	first := min(len(data), protocol.ChunkSize)
	if err := protocol.WriteFrame(conn, &protocol.Frame{
		ID:     id,
		Method: method,
		Params: params,
		Data:   data[:first],
		EOF:    first == len(data),
	}); err != nil {
		t.Fatal(err)
	}
	for offset := first; offset < len(data); {
		end := min(offset+protocol.ChunkSize, len(data))
		if err := protocol.WriteFrame(conn, &protocol.Frame{
			ID:   id,
			Data: data[offset:end],
			EOF:  end == len(data),
		}); err != nil {
			t.Fatal(err)
		}
		offset = end
	}
	var output strings.Builder
	for {
		frame, err := protocol.ReadFrame(reader)
		if err != nil {
			t.Fatalf("%s: %v; output %q; logs %s", method, err, output.String(), vm.Dir)
		}
		if frame.ID != id {
			t.Fatalf("%s: mismatched reply id %+v; output %q", method, frame, output.String())
		}
		output.Write(frame.Data)
		if frame.Error != "" {
			return frame.Params, output.String(), frame.Error
		}
		if frame.EOF {
			return frame.Params, output.String(), ""
		}
	}
}

// ProbeControlPing sends one Control 2046 ping without failing t on transient
// dial or EOF errors, allowing callers to poll across agent restarts.
func (vm *GuestVM) ProbeControlPing(ctx context.Context) (map[string]any, error) {
	conn, err := (&net.Dialer{
		Timeout: 2 * time.Second,
	}).DialContext(ctx, "unix", vm.Vsock)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = conn.Close()
	}()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := fmt.Fprintf(conn, "CONNECT %d\n", 2046); err != nil {
		return nil, err
	}
	reader := bufio.NewReader(conn)
	line, err := reader.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if !strings.HasPrefix(line, "OK ") {
		return nil, fmt.Errorf("vsock handshake %q", line)
	}
	id := fmt.Sprintf("probe-%d", time.Now().UnixNano())
	if err := protocol.WriteFrame(conn, &protocol.Frame{
		ID:     id,
		Method: "ping",
		Params: map[string]any{},
		EOF:    true,
	}); err != nil {
		return nil, err
	}
	frame, err := protocol.ReadFrame(reader)
	if err != nil {
		return nil, err
	}
	if frame.ID != id {
		return nil, fmt.Errorf("mismatched ping reply id %+v", frame)
	}
	if frame.Error != "" {
		return frame.Params, fmt.Errorf("ping error %s", frame.Error)
	}
	return frame.Params, nil
}

// RPC sends one protocol request to vm's vsock port and returns reply params and output.
func (vm *GuestVM) RPC(t *testing.T, request Request) (map[string]any, string) {
	t.Helper()
	params, output, errMsg := vm.TryRPC(t, request)
	if errMsg != "" {
		t.Fatalf("%s: protocol error %q params=%+v output=%q", request.Method, errMsg, params, output)
	}
	return params, output
}

// ThawReclaim releases a frozen guest workload cgroup using reclaim=true and the
// freeze_gen observed from activate/ping.
func (vm *GuestVM) ThawReclaim(t *testing.T, freezeGen uint64) {
	t.Helper()
	params, _ := vm.RPC(t, Request{
		Port:   2046,
		Method: "thaw",
		Params: map[string]any{
			"reclaim":    true,
			"freeze_gen": freezeGen,
		},
	})
	if frozen, ok := params["frozen"].(bool); !ok || frozen {
		t.Fatalf("thaw reclaim did not report frozen=false: %+v", params)
	}
}

// Exec runs a shell command via the guest workload portal and requires exit code 0.
func (vm *GuestVM) Exec(t *testing.T, command string) {
	t.Helper()
	params, out := vm.RPC(t, Request{
		Port:   2048,
		Method: "exec",
		Params: map[string]any{
			"command": command,
		},
	})
	if exit, ok := params["exit_code"].(float64); !ok || exit != 0 {
		t.Fatalf("guest command failed: %v output %q command:\n%s", params, out, command)
	}
	t.Log(strings.TrimSpace(out))
}

// FileRoundtrip writes a multi-chunk binary file via fs_write and verifies
// bit-exact preservation via fs_read.
func (vm *GuestVM) FileRoundtrip(t *testing.T) {
	t.Helper()
	content := bytes.Repeat([]byte("binary\x00data\n"), 16384)
	vm.RPC(t, Request{
		Port:   2048,
		Method: "fs_write",
		Params: map[string]any{
			"path": "/workspace/binary-roundtrip",
			"mode": 0o640,
		},
		Data: content,
	})
	_, got := vm.RPC(t, Request{
		Port:   2048,
		Method: "fs_read",
		Params: map[string]any{
			"path": "/workspace/binary-roundtrip",
		},
	})
	if !bytes.Equal([]byte(got), content) {
		t.Fatal("binary file changed during guest fs_write/fs_read roundtrip")
	}
}

// Capture freezes the guest workload cgroup, pauses vm, writes a Cloud Hypervisor
// snapshot plus disk copy, validates COW memory topology, resumes vm, and thaws
// the source workload.
func (vm *GuestVM) Capture(t *testing.T, upper, name string) string {
	t.Helper()
	capture := filepath.Join(vm.Dir, name)
	if err := os.Mkdir(capture, 0o700); err != nil {
		t.Fatal(err)
	}
	opID := "capture-" + name
	freezeParams, _ := vm.RPC(t, Request{
		Port:   2046,
		Method: "freeze",
		Params: map[string]any{
			"op_id": opID,
		},
	})
	if frozen, ok := freezeParams["frozen"].(bool); !ok || !frozen {
		t.Fatalf("freeze did not report frozen=true: %+v", freezeParams)
	}
	freezeGen, ok := freezeParams["freeze_gen"].(float64)
	if !ok || freezeGen <= 0 {
		t.Fatalf("freeze did not report positive freeze_gen: %+v", freezeParams)
	}
	vm.API(t, "vm.pause", nil)
	vm.API(t, "vm.snapshot", map[string]any{
		"destination_url": "file://" + capture,
	})
	if err := fsx.CopyFile(upper, filepath.Join(capture, "disk.raw"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := storage.ValidateCOWTopology(capture, 512<<20); err != nil {
		t.Fatal(err)
	}
	vm.API(t, "vm.resume", nil)
	thawParams, _ := vm.RPC(t, Request{
		Port:   2046,
		Method: "thaw",
		Params: map[string]any{
			"op_id":      opID,
			"freeze_gen": uint64(freezeGen),
		},
	})
	if frozen, ok := thawParams["frozen"].(bool); !ok || frozen {
		t.Fatalf("thaw did not report frozen=false: %+v", thawParams)
	}
	return capture
}

// RestoreVM restores a captured snapshot via CopyOnWrite, verifies private
// file-backed RAM mappings in /proc/PID/maps, and resumes the clone.
func RestoreVM(t *testing.T, hypervisor, dir, capture string) *GuestVM {
	t.Helper()
	vm := StartVM(t, hypervisor, dir)
	restore := filepath.Join(dir, "restore")
	if err := os.Mkdir(restore, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"config.json", "state.json"} {
		if err := fsx.CopyFile(filepath.Join(capture, name), filepath.Join(restore, name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	backing := filepath.Join(restore, "memory-ranges")
	if err := os.Link(filepath.Join(capture, "memory-ranges"), backing); err != nil {
		t.Fatal(err)
	}
	upper := filepath.Join(dir, "upper.raw")
	if err := fsx.CopyFile(filepath.Join(capture, "disk.raw"), upper, 0o600); err != nil {
		t.Fatal(err)
	}
	var config map[string]any
	file := filepath.Join(restore, "config.json")
	data, err := os.ReadFile(file)
	if err != nil || json.Unmarshal(data, &config) != nil {
		t.Fatalf("invalid native snapshot config: %v", err)
	}
	for _, value := range config["disks"].([]any) {
		disk := value.(map[string]any)
		if disk["serial"] == "sandbox-write" {
			disk["path"] = upper
		}
	}
	config["vsock"].(map[string]any)["socket"] = vm.Vsock
	config["serial"].(map[string]any)["file"] = filepath.Join(dir, "serial.log")
	data, err = json.Marshal(config)
	if err != nil || os.WriteFile(file, data, 0o600) != nil {
		t.Fatalf("write restore config: %v", err)
	}
	vm.API(t, "vm.restore", map[string]any{
		"source_url":          "file://" + restore,
		"memory_restore_mode": "CopyOnWrite",
		"prefault":            false,
		"resume":              false,
	})
	backingInfo, err := storage.ResolveCOWBacking(backing)
	if err != nil {
		t.Fatal(err)
	}
	maps, err := os.ReadFile(fmt.Sprintf("/proc/%d/maps", vm.command.Process.Pid))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "maps.txt"), maps, 0o600); err != nil {
		t.Fatal(err)
	}
	identity, _ := json.Marshal(map[string]any{
		"stat_device": backingInfo.StatDev,
		"maps_device": backingInfo.MapsDev,
		"inode":       backingInfo.MapsIno,
		"bytes":       backingInfo.Size,
	})
	if err := os.WriteFile(filepath.Join(dir, "backing.json"), identity, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := storage.VerifyCOWProcessMappings(vm.command.Process.Pid, backingInfo); err != nil {
		t.Fatalf("VMM did not retain private file-backed RAM: %v", err)
	}
	vm.API(t, "vm.resume", nil)
	return vm
}
