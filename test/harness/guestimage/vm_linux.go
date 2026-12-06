//go:build linux

package guestimage

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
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

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/haven/internal/fsutil"
	"github.com/woxQAQ/haven/internal/loom/guest"
	"github.com/woxQAQ/haven/internal/loom/storage"
	"github.com/woxQAQ/haven/protocol"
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

// RPC sends one protocol request to vm's vsock port and returns reply params and output.
func (vm *GuestVM) RPC(t *testing.T, request Request) (map[string]any, string) {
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
		if frame.ID != id || frame.Error != "" {
			t.Fatalf("%s: invalid/error reply %+v; output %q", method, frame, output.String())
		}
		output.Write(frame.Data)
		if frame.EOF {
			return frame.Params, output.String()
		}
	}
}

// Exec runs a shell command via the guest workload portal and requires exit code 0.
func (vm *GuestVM) Exec(t *testing.T, command string) {
	t.Helper()
	params, out := vm.RPC(t, Request{
		Port:   2048,
		Method: "exec",
		Params: map[string]any{"command": command},
	})
	if exit, ok := params["exit_code"].(float64); !ok || exit != 0 {
		t.Fatalf("guest command failed: %v output %q command:\n%s", params, out, command)
	}
	t.Log(strings.TrimSpace(out))
}

// TreeRoundtrip pushes a rich PAX archive (hardlink, setid, symlinks, binary xattr)
// into the guest, pulls it back, re-pushes it, and asserts bit-exact preservation.
func (vm *GuestVM) TreeRoundtrip(t *testing.T) {
	t.Helper()
	content := bytes.Repeat([]byte("binary\x00data\n"), 16384)
	xattr := []byte("binary\x00attribute\n\xff")
	mtime := time.Unix(1700000000, 123456789)
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	for _, header := range []*tar.Header{
		{Name: ".", Typeflag: tar.TypeDir, Mode: 0o750},
		{Name: "alias", Typeflag: tar.TypeLink, Linkname: "file", Mode: 0o6751},
		{
			Name:     "file",
			Typeflag: tar.TypeReg,
			Size:     int64(len(content)),
			Mode:     0o6751,
			PAXRecords: map[string]string{
				"LIBARCHIVE.xattr.user.fixture": base64.RawStdEncoding.EncodeToString(xattr),
			},
		},
		{Name: "link", Typeflag: tar.TypeSymlink, Linkname: "file", Mode: 0o777},
		{Name: "dangling", Typeflag: tar.TypeSymlink, Linkname: "missing", Mode: 0o777},
	} {
		header.Uid, header.Gid, header.ModTime, header.Format = 123, 456, mtime, tar.FormatPAX
		if err := writer.WriteHeader(header); err != nil {
			t.Fatal(err)
		}
		if header.Typeflag == tar.TypeReg {
			if _, err := writer.Write(content); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	vm.RPC(t, Request{
		Port:   2048,
		Method: "tree_push",
		Params: map[string]any{"path": "/workspace/tree-original"},
		Data:   archive.Bytes(),
	})
	_, pulled := vm.RPC(t, Request{
		Port:   2048,
		Method: "tree_pull",
		Params: map[string]any{"path": "/workspace/tree-original"},
	})
	reader := tar.NewReader(strings.NewReader(pulled))
	found := false
	for {
		header, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if header.Typeflag == tar.TypeReg {
			got, err := io.ReadAll(reader)
			if err != nil || !bytes.Equal(got, content) || header.Uid != 1000 || header.Gid != 1000 ||
				header.Mode != 0o6751 || !header.ModTime.Equal(mtime) {
				t.Fatalf("actual guest tree metadata/content mismatch: %+v: %v", header, err)
			}
			found = true
		}
	}
	if !found {
		t.Fatal("actual guest pull omitted regular file")
	}
	vm.RPC(t, Request{
		Port:   2048,
		Method: "tree_push",
		Params: map[string]any{"path": "/workspace/tree-copy"},
		Data:   []byte(pulled),
	})
	vm.Exec(t, `set -eu
export PATH=/bin
for tree in /workspace/tree-original /workspace/tree-copy; do
  [ "$(stat -c '%u:%g:%a' "$tree")" = '1000:1000:750' ]
  [ "$(stat -c '%u:%g:%a' "$tree/file")" = '1000:1000:6751' ]
  [ "$(stat -c %i "$tree/file")" = "$(stat -c %i "$tree/alias")" ]
  [ "$(readlink "$tree/link")" = file ]
  [ "$(readlink "$tree/dangling")" = missing ]
  getfattr --only-values -n user.fixture "$tree/file" 2>/dev/null >"$tree/xattr-value"
done
printf 'guest-tree-roundtrip-ok\n'
`)
	_, copied := vm.RPC(t, Request{
		Port:   2048,
		Method: "fs_read",
		Params: map[string]any{"path": "/workspace/tree-copy/file"},
	})
	if !bytes.Equal([]byte(copied), content) {
		t.Fatal("binary file changed during guest tree roundtrip")
	}
	_, raw := vm.RPC(t, Request{
		Port:   2048,
		Method: "fs_read",
		Params: map[string]any{"path": "/workspace/tree-copy/xattr-value"},
	})
	if !bytes.Equal([]byte(raw), xattr) {
		t.Fatal("binary user xattr changed during guest tree roundtrip")
	}
}

// Capture pauses vm, writes a Cloud Hypervisor snapshot plus disk copy, validates
// COW memory topology, and resumes vm.
func (vm *GuestVM) Capture(t *testing.T, upper, name string) string {
	t.Helper()
	capture := filepath.Join(vm.Dir, name)
	if err := os.Mkdir(capture, 0o700); err != nil {
		t.Fatal(err)
	}
	vm.API(t, "vm.pause", nil)
	defer vm.API(t, "vm.resume", nil)
	vm.API(t, "vm.snapshot", map[string]any{"destination_url": "file://" + capture})
	if err := fsutil.CopyFile(upper, filepath.Join(capture, "disk.raw"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := storage.ValidateCOWTopology(capture, 512<<20); err != nil {
		t.Fatal(err)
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
		if err := fsutil.CopyFile(filepath.Join(capture, name), filepath.Join(restore, name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	backing := filepath.Join(restore, "memory-ranges")
	if err := os.Link(filepath.Join(capture, "memory-ranges"), backing); err != nil {
		t.Fatal(err)
	}
	upper := filepath.Join(dir, "upper.raw")
	if err := fsutil.CopyFile(filepath.Join(capture, "disk.raw"), upper, 0o600); err != nil {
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
	var stat unix.Stat_t
	if err := unix.Stat(backing, &stat); err != nil {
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
		"device": stat.Dev,
		"inode":  stat.Ino,
		"bytes":  stat.Size,
	})
	if err := os.WriteFile(filepath.Join(dir, "backing.json"), identity, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := storage.VerifyCOWFileMappings(bytes.NewReader(maps), &stat, uint64(stat.Size)); err != nil {
		t.Fatalf("VMM did not retain private file-backed RAM: %v", err)
	}
	vm.API(t, "vm.resume", nil)
	return vm
}
