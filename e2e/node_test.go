package e2e

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/types"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func material(t *testing.T, key, fallback string) {
	t.Helper()
	value := os.Getenv(key)
	if value == "" {
		value = fallback
	}
	path, err := filepath.Abs(value)
	must(t, err)
	if _, err = os.Stat(path); err != nil {
		t.Fatalf("set %s to a valid directory: %v", key, err)
	}
	t.Setenv(key, path)
}

func delegatedRoot(t *testing.T) string {
	parent := os.Getenv("SILO_E2E_CGROUP")
	if parent == "" {
		parent = fmt.Sprintf("/sys/fs/cgroup/user.slice/user-%d.slice/user@%d.service", os.Getuid(), os.Getuid())
	}
	path, err := os.MkdirTemp(parent, "silo-e2e-")
	must(t, err)
	t.Cleanup(func() {
		// PID namespace exit also kills the VMM on a failed assertion. Only
		// remove empty leaves below the dedicated delegation created above.
		leaves, _ := filepath.Glob(path + "/inst-*")
		for _, leaf := range leaves {
			if err := os.Remove(leaf); err != nil {
				t.Error(err)
			}
		}
		if err := os.Remove(path); err != nil {
			t.Error(err)
		}
	})
	must(t, os.WriteFile(path+"/cgroup.subtree_control", []byte("+cpu +memory +pids"), 0600))
	return path
}

// The VMM, unpacker and proxy have distinct subordinate UIDs. A private
// network contains just the upstream and loopback, with no external route.
func TestMicroVM(t *testing.T) {
	if root := os.Getenv("SILO_E2E_ROOT"); root != "" {
		if os.Getpid() != 1 || os.Geteuid() != 0 {
			t.Fatal("expected private PID and user namespaces")
		}
		runLifecycle(t, root)
		return
	}
	material(t, "SILO_E2E_MATERIALS", "../build/materials")
	material(t, "SILO_E2E_GUEST", "../build/guest")
	material(t, "SILO_E2E_BASE", "../build/oci-layout")
	root, err := os.MkdirTemp("/tmp", "silo-")
	must(t, err)
	t.Cleanup(func() {
		must(t, os.Remove(root))
	})
	// Store CH capture output on disk. Writing a full second RAM image
	// to tmpfs would charge the guest cgroup for both copies at once.
	scratch, err := os.MkdirTemp("/tmp", "silo-run-")
	must(t, err)
	t.Cleanup(func() {
		must(t, os.RemoveAll(scratch))
	})
	tool := filepath.Join(t.TempDir(), "fixture")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", tool, "./testdata/fixture.go")
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	build.Stderr = os.Stderr
	must(t, build.Run())
	exe, err := os.Executable()
	must(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "unshare", "--user", "--map-auto", "--map-root-user", "--mount", "--net", "--pid", "--kill-child", "--mount-proc", "sh", "-ec", `
 mount -t tmpfs -o mode=0755,size=4G tmpfs "$SILO_E2E_ROOT"
 mkdir "$SILO_E2E_ROOT/run"
 mount --bind "$SILO_E2E_RUN" "$SILO_E2E_ROOT/run"
 mkdir "$SILO_E2E_ROOT/log"
 mount -t tmpfs -o size=64k,mode=0700,uid=1003,gid=1003 tmpfs "$SILO_E2E_ROOT/log"
 ip link set lo up
 ip addr add 11.22.33.44/32 dev lo
 printf '127.0.0.1 localhost registry.example.com cdn.example.com\n127.0.0.2 blocked.example.com\n11.22.33.44 upstream.test\n' > "$SILO_E2E_ROOT/hosts"
 mount --bind "$SILO_E2E_ROOT/hosts" /etc/hosts
 exec "$1" -test.run '^TestMicroVM$' -test.v -test.timeout=220s
 `, "sh", exe)
	cmd.Env = append(os.Environ(), "SILO_E2E_RUN="+scratch, "SILO_E2E_TOOL="+tool, "SILO_E2E_ROOT="+root, "SILO_E2E_LEAVES="+delegatedRoot(t))
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	must(t, cmd.Run())
}

func start(t *testing.T, cmd *exec.Cmd, addr string) <-chan error {
	t.Helper()
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	must(t, cmd.Start())
	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(18 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Errorf("%s did not stop", cmd.Path)
		}
	})
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-done:
			t.Fatalf("%s exited during startup: %v", cmd.Path, err)
		default:
		}
		c, err := net.DialTimeout("unix", addr, time.Second)
		if err == nil {
			_ = c.Close()
			return done
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("%s not ready", cmd.Path)
	return nil
}

const endpoint = "127.0.0.1:18080"

type node struct {
	daemon  *exec.Cmd
	done    <-chan error
	admin   *sdk.AdminClient
	private ed25519.PrivateKey
	audit   string
	status  types.NodeStatus
}

func startNode(t *testing.T, root string, registry map[string]any) *node {
	const proxyUID = 1003
	dir := root + "/proxy"
	must(t, os.Mkdir(dir, 0700))
	must(t, os.Chown(dir, proxyUID, proxyUID))
	socket, audit := dir+"/ctl", root+"/log/audit"
	proxy, err := os.ReadFile("../bin/silo-egress")
	must(t, err)
	must(t, os.WriteFile(root+"/silo-egress", proxy, 0755))
	cmd := exec.Command(root+"/silo-egress", "--control-socket", socket, "--key-dir", dir+"/keys", "--audit-log", audit)
	cmd.Dir = root
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Credential: &syscall.Credential{
			Uid: proxyUID,
			Gid: proxyUID,
		},
	}
	cmd.Env = []string{"SSL_CERT_FILE=" + upstream(t, root), "GODEBUG=netdns=go"}
	start(t, cmd, socket)
	public, private, err := ed25519.GenerateKey(nil)
	must(t, err)
	materials := os.Getenv("SILO_E2E_MATERIALS")
	admin := root + "/admin.sock"
	mkfs, err := exec.LookPath("mkfs.ext4")
	must(t, err)
	config, err := json.Marshal(map[string]any{
		"registry":             registry,
		"admin_allowed_uids":   []uint32{1004},
		"maintenance_interval": 500 * time.Millisecond,
		"listen_addr":          endpoint,
		"admin_socket_path":    admin,
		"egress_socket_path":   socket,
		"data_dir":             root + "/data",
		"run_dir":              root + "/run",
		"store_path":           root + "/node.db",
		"cgroup_root":          os.Getenv("SILO_E2E_LEAVES"),
		"egress_gid":           proxyUID,
		"vmm_binary":           materials + "/cloud-hypervisor",
		"build_receipt_path":   materials + "/cloud-hypervisor.json",
		"vmm_uid":              1001,
		"vmm_gid":              1001,
		"unpack_uid":           1002,
		"unpack_gid":           1002,
		"mkfs_ext4_binary":     mkfs,
		"capability_public_keys": map[string]string{
			"e2e": base64.StdEncoding.EncodeToString(public),
		},
		"total_capacity": types.Capacity{
			VCPUs:     4,
			MemoryMiB: 2048,
			DiskBytes: 32 << 30,
		},
	})
	must(t, err)
	path := root + "/node.json"
	must(t, os.WriteFile(path, config, 0600))
	daemon := exec.Command("../bin/silo", "serve", "--config", path)
	done := start(t, daemon, admin)
	client, err := sdk.NewAdminClient(sdk.AdminConfig{
		SocketPath: admin,
	})
	must(t, err)
	status, err := client.GetNodeStatus(t.Context())
	must(t, err)
	cli := exec.CommandContext(t.Context(), "../bin/siloctl", "status", "--admin-socket", admin)
	cli.Stderr = os.Stderr
	data, err := cli.Output()
	must(t, err)
	var reported types.NodeStatus
	must(t, json.Unmarshal(data, &reported))
	if !status.Healthy || !reported.Healthy || reported.CompatFingerprint != status.CompatFingerprint || status.TotalCapacity != status.AvailableCapacity {
		t.Fatal("unhealthy or inconsistent admin status")
	}
	checkPeerUID(t, root, admin)
	return &node{daemon: daemon, done: done,
		admin:   client,
		private: private,
		audit:   audit,
		status:  status,
	}
}

// An allowed and a denied principal share the same socket permissions.
// Only the kernel peer identity should determine access.
func checkPeerUID(t *testing.T, root, admin string) {
	data, err := os.ReadFile("../bin/siloctl")
	must(t, err)
	path := root + "/siloctl"
	must(t, os.WriteFile(path, data, 0755))
	status := func(uid uint32) ([]byte, error) {
		cmd := exec.CommandContext(t.Context(), path, "status", "--admin-socket", admin)
		cmd.Dir = root
		cmd.Env = []string{}
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Credential: &syscall.Credential{
				Uid: uid,
				Gid: uid,
			},
		}
		return cmd.CombinedOutput()
	}
	_, err = status(1004)
	must(t, err)
	out, err := status(1005)
	var failure types.APIError
	if err == nil || json.Unmarshal(out, &failure) != nil || failure.Code != types.ErrCodeForbidden {
		t.Fatal("unlisted UID did not receive a structured authorization refusal")
	}
}

func (n *node) client(t *testing.T, cap types.Capability) *sdk.Client {
	cap.KeyID = "e2e"
	cap.ExpiresAt = time.Now().Add(5 * time.Minute)
	token, err := sdk.MintCapability(n.private, cap)
	must(t, err)
	c, err := sdk.NewClient(sdk.ClientConfig{
		BaseURL: "http://" + endpoint,
		Token:   token,
	})
	must(t, err)
	return c
}
