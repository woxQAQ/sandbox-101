// Package runtime provides the private and external Silo deployment harness,
// Fresh Tenant fixtures, sandbox drivers, and real Cloud Hypervisor inventory
// assertions used by full-stack KVM E2E suites.
package runtime

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	_ "modernc.org/sqlite"

	"github.com/woxQAQ/silo/internal/host/ch"
	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

// Loopback-only public IPv4 test targets assigned inside the isolated netns
// for proxy egress and TLS MITM secret-injection verification.
const (
	ProxyAllowedIP = "93.184.216.36"
	ProxyDeniedIP  = "93.184.216.37"
)

// Deployment encapsulates either a test-owned private Silo process or a
// caller-provisioned external deployment so all E2E specs share one contract.
type Deployment struct {
	RootClient      *sdk.Client
	DefaultClient   *sdk.Client
	DefaultTenant   string
	Image           string
	StateDir        string
	Artifacts       string
	MemoryMiB       int64
	Inventory       *VMInventory
	CanRestart      bool
	UpstreamTLSCert tls.Certificate

	ownerT   *testing.T
	process  *harness.Process
	siloArgs []string
	siloEnv  map[string]string
	restarts int
}

// KillAndRestart SIGKILLs the owned Silo process (proving live VMMs survive
// daemon crashes) and starts a fresh Silo process with optional extra flags.
// The restarted daemon is bound to the suite's ownerT lifetime so subtest
// cleanups never kill the shared daemon out from under sibling scenarios.
func (d *Deployment) KillAndRestart(t *testing.T, ctx context.Context, extraArgs ...string) {
	t.Helper()
	if !d.CanRestart {
		t.Fatal("KillAndRestart requires a test-owned private deployment")
	}
	d.process.Kill(t)
	d.restarts++
	d.process = harness.StartProcess(d.ownerT, harness.ProcessSpec{
		Name:   fmt.Sprintf("silo-restart-%d", d.restarts),
		Binary: "/run/p/bin/silo",
		Args:   append(append([]string{}, d.siloArgs...), extraArgs...),
		Env:    d.siloEnv,
		LogDir: d.Artifacts,
	})
	d.process.AwaitReady(t, ctx, 20*time.Second, func(attempt context.Context) error {
		_, err := d.RootClient.List(attempt)
		return err
	})
}

// NewTenant allocates an isolated Fresh Tenant Fixture with its own token and
// quota on private deployments, or returns the configured external tenant.
func (d *Deployment) NewTenant(t *testing.T, ctx context.Context, name string, maxSandboxes, maxStorageMiB int64) *TenantScope {
	t.Helper()
	if d.RootClient == nil {
		return &TenantScope{
			dep:      d,
			Client:   d.DefaultClient,
			TenantID: d.DefaultTenant,
		}
	}
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	id := fmt.Sprintf("e2e-%s-%s", name, hex.EncodeToString(suffix[:]))
	created, err := d.RootClient.PutTenant(ctx, types.Tenant{
		ID:            id,
		MaxSandboxes:  maxSandboxes,
		MaxStorageMiB: maxStorageMiB,
	})
	if err != nil || created.Token == "" {
		t.Fatalf("create fresh e2e tenant %s: %+v, %v", id, created, err)
	}
	return &TenantScope{
		dep:      d,
		Client:   sdk.New(d.RootClient.Endpoint, created.Token),
		TenantID: created.ID,
	}
}

// WriteArtifact writes diagnostic bytes into d.Artifacts when configured.
func (d *Deployment) WriteArtifact(t *testing.T, name string, data []byte) {
	t.Helper()
	writeArtifact(t, d.Artifacts, name, data)
}

// StartPrivate bootstraps an isolated Silo deployment inside the fresh
// user/net/mount/PID namespaces prepared by scripts/run-runtime.sh.
func StartPrivate(t *testing.T, ctx context.Context) *Deployment {
	t.Helper()
	for _, ns := range []string{"user", "net", "mnt"} {
		parent := requireEnv(t, "SANDBOX_RUNTIME_PARENT_"+strings.ToUpper(ns))
		current, err := os.Readlink("/proc/self/ns/" + ns)
		if err != nil || current == parent {
			t.Fatalf("refusing VM allocations without fresh %s namespace: parent=%s current=%s: %v", ns, parent, current, err)
		}
	}
	if os.Geteuid() != 0 {
		t.Fatal("namespace root is required for the private runtime deployment")
	}

	artifacts := requireEnv(t, "SANDBOX_RUNTIME_ARTIFACTS")
	materials := requireEnv(t, "SANDBOX_RUNTIME_MATERIALS")
	layout := requireEnv(t, "SANDBOX_RUNTIME_OCI_LAYOUT")
	cgroup := requireEnv(t, "SANDBOX_RUNTIME_CGROUP_ROOT")
	ioMax := requireEnv(t, "SANDBOX_RUNTIME_IO_MAX")
	memoryMiB := microVMMemoryMiB(t)

	writeArtifact(t, artifacts, "guest-shape.txt", fmt.Appendf(nil,
		"vcpus=1 memory_mib=%d disk_mib=512\nunchanged VMM memory.max=(memory_mib+128)MiB\nisolated runner defaults to 512MiB; bounded tmpfs storage is served through bindfs to separate snapshot storage charges from VMM RAM\n",
		memoryMiB,
	))
	t.Logf("explicit guest shape: memory=%dMiB; unchanged VMM memory.max=%dMiB", memoryMiB, memoryMiB+128)

	for _, dir := range []string{"/run/p", "/run/p/bin", "/run/p/e", "/run/p/backing"} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	harness.CopyFile(t, filepath.Join(artifacts, "silo"), "/run/p/bin/silo", 0o755)

	if err := unix.Mount("tmpfs", "/run/p/backing", "tmpfs", unix.MS_NOSUID|unix.MS_NODEV, "mode=0700,size=24g,nr_inodes=300000"); err != nil {
		t.Fatalf("bounded private engine storage: %v", err)
	}
	fsProc := harness.StartProcess(t, harness.ProcessSpec{
		Name:   "bindfs",
		Binary: "bindfs",
		Args:   []string{"-f", "-o", "nosuid,nodev", "/run/p/backing", "/run/p/e"},
		LogDir: artifacts,
	})
	fsProc.AwaitReady(t, ctx, 20*time.Second, func(context.Context) error {
		var stat unix.Statfs_t
		if err := unix.Statfs("/run/p/e", &stat); err != nil {
			return err
		}
		if stat.Type != unix.FUSE_SUPER_MAGIC {
			return fmt.Errorf("private FUSE storage is not mounted")
		}
		return nil
	})

	t.Cleanup(func() {
		entries, err := os.ReadDir(cgroup)
		if err != nil {
			t.Errorf("list owned VMM scopes for cleanup: %v", err)
		}
		for _, entry := range entries {
			if entry.IsDir() {
				if err := os.WriteFile(filepath.Join(cgroup, entry.Name(), "cgroup.kill"), []byte("1"), 0o600); err != nil {
					t.Errorf("kill owned VMM scope %s: %v", entry.Name(), err)
				}
			}
		}
		archive := exec.Command("tar", "--sparse", "--ignore-failed-read", "--warning=no-file-ignored", "-czf", filepath.Join(artifacts, "runtime-state.tar.gz"), "-C", "/run/p", "e")
		if out, err := archive.CombinedOutput(); err != nil {
			t.Errorf("archive owned engine state: %v: %s", err, out)
		}
	})

	for _, name := range []string{"uid_map", "gid_map", "setgroups", "cgroup", "mountinfo", "status"} {
		data, err := os.ReadFile("/proc/self/" + name)
		if err != nil {
			t.Fatal(err)
		}
		writeArtifact(t, artifacts, "harness-"+name+".txt", data)
	}

	deviceCheck := exec.CommandContext(ctx, "/run/p/bin/silo", "--internal-device-check")
	deviceCheck.SysProcAttr = &syscall.SysProcAttr{
		Credential: &syscall.Credential{
			Uid:    65534,
			Gid:    65534,
			Groups: []uint32{},
		},
	}
	deviceOut, deviceErr := deviceCheck.CombinedOutput()
	writeArtifact(t, artifacts, "device-check.txt", fmt.Appendf(nil,
		"Silo --internal-device-check after UID/GID65534 and empty supplementary groups: %v\n%s",
		deviceErr, deviceOut,
	))
	if deviceErr != nil {
		t.Fatalf("dropped-identity KVM/TUN check: %v: %s", deviceErr, deviceOut)
	}
	t.Log("device check passed after UID/GID65534 and empty supplementary groups")

	writeArtifact(t, artifacts, "quota-provisioning.txt", []byte(
		"engine storage: bindfs over private tmpfs size=24g,nr_inodes=300000; unchanged permissions and real backing quotas\n"+
			"transient service: MemoryMax=10G,MemorySwapMax=0,TasksMax=2048\n"+
			"network: fresh disconnected netns, forwarding policy DROP, admission sets size=1024\n"+
			"io.max="+ioMax+" (backing is tmpfs; block-I/O enforcement is proved by kernel-host-policy)\n",
	))

	var index struct {
		Manifests []struct {
			Digest string `json:"digest"`
		} `json:"manifests"`
	}
	raw, err := os.ReadFile(filepath.Join(layout, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &index); err != nil || len(index.Manifests) != 1 {
		t.Fatalf("exactly one OCI manifest required: %v", err)
	}
	imageDigest := index.Manifests[0].Digest

	caPEMPath := "/run/p/upstream-ca.pem"
	upstreamCert := generateUpstreamTLSFixture(t, caPEMPath, net.ParseIP(ProxyAllowedIP))

	var secret [32]byte
	if _, err := rand.Read(secret[:]); err != nil {
		t.Fatal(err)
	}
	rootToken := hex.EncodeToString(secret[:])
	harness.WriteSecretFile(t, "/run/p/root-token", rootToken)

	port := harness.FreePort(t)
	address := fmt.Sprintf("127.0.0.1:%d", port)
	siloArgs := []string{
		"serve",
		"--state-dir=/run/p/e",
		"--data-dir=/run/p/e",
		"--socket=/run/p/manage/control.sock",
		"--listen=" + address,
		"--root-token-file=/run/p/root-token",
		"--cloud-hypervisor=" + filepath.Join(materials, "cloud-hypervisor"),
		"--build-receipt=" + filepath.Join(materials, "cloud-hypervisor.json"),
		"--cgroup-root=" + cgroup,
		"--io-max=" + ioMax,
		"--vmm-uid=65534",
		"--vmm-gid=65534",
		"--max-memory-mib=6144",
		"--max-vcpus=12",
	}
	siloEnv := map[string]string{
		"SSL_CERT_FILE": caPEMPath,
	}

	retainConsoles(t, artifacts, cgroup)
	proc := harness.StartProcess(t, harness.ProcessSpec{
		Name:   "silo-1",
		Binary: "/run/p/bin/silo",
		Args:   append(append([]string{}, siloArgs...), "--init"),
		Env:    siloEnv,
		LogDir: artifacts,
	})
	rootClient := sdk.New("http://"+address, rootToken)
	proc.AwaitReady(t, ctx, 20*time.Second, func(attempt context.Context) error {
		_, err := rootClient.List(attempt)
		return err
	})

	mgmt := sdk.NewManagement("/run/p/manage/control.sock")
	imported, err := mgmt.Manage(ctx, types.ManagementRequest{
		Action: types.ManagementActionImport,
		Import: &types.ImageImport{
			Layout:   layout,
			Digest:   imageDigest,
			MaxBytes: 512 << 20,
			MaxFiles: 100000,
		},
	})
	if err != nil || imported.Image == nil || imported.Image.Digest != imageDigest {
		t.Fatalf("OCI import through Silo: %+v: %v", imported, err)
	}
	bizStatus, err := rootClient.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mgmtStatus, err := mgmt.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if bizStatus != mgmtStatus {
		t.Fatalf("node status differs across endpoints: business=%+v management=%+v", bizStatus, mgmtStatus)
	}

	backend := ch.NewCloudHypervisor(ch.CloudHypervisorOptions{
		Binary:       filepath.Join(materials, "cloud-hypervisor"),
		BuildReceipt: filepath.Join(materials, "cloud-hypervisor.json"),
		CgroupRoot:   cgroup,
		UID:          65534,
		GID:          65534,
		IOMax:        ioMax,
	})
	t.Cleanup(func() {
		_ = backend.Close()
	})
	inventory := NewVMInventory(t, "/run/p/e", backend)
	t.Cleanup(inventory.Close)

	return &Deployment{
		RootClient:      rootClient,
		DefaultClient:   rootClient,
		DefaultTenant:   "root",
		Image:           imageDigest,
		StateDir:        "/run/p/e",
		Artifacts:       artifacts,
		MemoryMiB:       memoryMiB,
		Inventory:       inventory,
		CanRestart:      true,
		UpstreamTLSCert: upstreamCert,
		ownerT:          t,
		process:         proc,
		siloArgs:        siloArgs,
		siloEnv:         siloEnv,
	}
}

// ConnectExternal attaches to a caller-provisioned Silo deployment described
// by SANDBOX_E2E_* environment variables.
func ConnectExternal(t *testing.T) *Deployment {
	t.Helper()
	endpoint := requireEnv(t, "SANDBOX_E2E_ENDPOINT")
	tokenPath := requireEnv(t, "SANDBOX_E2E_TOKEN_FILE")
	imageDigest := requireEnv(t, "SANDBOX_E2E_IMAGE_DIGEST")
	stateDir := requireEnv(t, "SANDBOX_E2E_STATE_DIR")
	token, err := os.ReadFile(tokenPath)
	if err != nil {
		t.Fatal(err)
	}
	client := sdk.New(endpoint, strings.TrimSpace(string(token)))
	client.Tenant = os.Getenv("SANDBOX_E2E_TENANT")

	backend := ch.NewCloudHypervisor(ch.CloudHypervisorOptions{
		Binary:       requireEnv(t, "SANDBOX_E2E_HYPERVISOR"),
		BuildReceipt: requireEnv(t, "SANDBOX_E2E_BUILD_RECEIPT"),
		CgroupRoot:   requireEnv(t, "SANDBOX_E2E_CGROUP_ROOT"),
		IOMax:        requireEnv(t, "SANDBOX_E2E_IO_MAX"),
		UID:          vmmIdentity(t, "SANDBOX_E2E_VMM_UID"),
		GID:          vmmIdentity(t, "SANDBOX_E2E_VMM_GID"),
	})
	t.Cleanup(func() {
		_ = backend.Close()
	})
	inventory := NewVMInventory(t, stateDir, backend)
	t.Cleanup(inventory.Close)

	return &Deployment{
		DefaultClient: client,
		DefaultTenant: client.Tenant,
		Image:         imageDigest,
		StateDir:      stateDir,
		MemoryMiB:     microVMMemoryMiB(t),
		Inventory:     inventory,
	}
}

func generateUpstreamTLSFixture(t *testing.T, caOutPath string, ip net.IP) tls.Certificate {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			CommonName: "silo-e2e-upstream-ca",
		},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: caDER,
	})
	if err := os.WriteFile(caOutPath, caPEM, 0o644); err != nil {
		t.Fatal(err)
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject: pkix.Name{
			CommonName: ip.String(),
		},
		NotBefore:   time.Now().Add(-time.Hour),
		NotAfter:    time.Now().Add(24 * time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{ip},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{
		Certificate: [][]byte{leafDER, caDER},
		PrivateKey:  leafKey,
	}
}

func requireEnv(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		t.Fatalf("%s is required", name)
	}
	return value
}

func vmmIdentity(t *testing.T, name string) uint32 {
	t.Helper()
	value, err := strconv.ParseUint(requireEnv(t, name), 10, 32)
	if err != nil || value == 0 {
		t.Fatalf("%s must be a nonzero 32-bit VMM identity", name)
	}
	return uint32(value)
}

func microVMMemoryMiB(t *testing.T) int64 {
	t.Helper()
	raw := os.Getenv("SANDBOX_E2E_MEMORY_MIB")
	if raw == "" {
		return 512
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value < 256 || value > 8192 {
		t.Fatalf("SANDBOX_E2E_MEMORY_MIB must be in 256..8192: %q (%v)", raw, err)
	}
	return value
}

func writeArtifact(t *testing.T, directory, name string, data []byte) {
	t.Helper()
	if directory == "" {
		return
	}
	if err := os.WriteFile(filepath.Join(directory, name), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func retainConsoles(t *testing.T, artifacts, cgroup string) {
	t.Helper()
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		logs := map[string]*os.File{}
		var scopes []<-chan struct{}
		watched := map[string]bool{}
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				for _, scope := range scopes {
					<-scope
				}
				for path, file := range logs {
					data, err := io.ReadAll(file)
					_ = file.Close()
					if err == nil {
						name := filepath.Base(filepath.Dir(filepath.Dir(filepath.Dir(path)))) + "-" + filepath.Base(filepath.Dir(path))
						_ = os.WriteFile(filepath.Join(artifacts, name+"-console.log"), data, 0o600)
					}
				}
				return
			case <-ticker.C:
				entries, _ := os.ReadDir(cgroup)
				for _, entry := range entries {
					if entry.IsDir() && !watched[entry.Name()] {
						watched[entry.Name()] = true
						scopes = append(scopes, retainScopeMemory(artifacts, filepath.Join(cgroup, entry.Name()), stop))
					}
				}
				paths, _ := filepath.Glob("/run/p/backing/vms/*/runs/*/console.log")
				for _, path := range paths {
					if logs[path] != nil {
						continue
					}
					if file, err := os.Open(path); err == nil {
						logs[path] = file
					}
				}
			}
		}
	}()
	t.Cleanup(func() {
		close(stop)
		<-done
	})
}

func retainScopeMemory(artifacts, scope string, stop <-chan struct{}) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		events, err := os.Open(filepath.Join(scope, "memory.events"))
		if err != nil {
			return
		}
		defer func() {
			_ = events.Close()
		}()
		proof := map[string]string{}
		defer func() {
			if data, err := json.MarshalIndent(proof, "", "  "); err == nil {
				_ = os.WriteFile(filepath.Join(artifacts, filepath.Base(scope)+"-memory.json"), data, 0o600)
			}
		}()
		for {
			if _, err := events.Seek(0, io.SeekStart); err != nil {
				return
			}
			data, err := io.ReadAll(events)
			if err != nil {
				return
			}
			proof["memory.events"] = string(data)
			for _, name := range []string{"memory.max", "memory.current", "memory.peak", "memory.stat"} {
				if data, err := os.ReadFile(filepath.Join(scope, name)); err == nil {
					proof[name] = string(data)
				}
			}
			select {
			case <-stop:
				return
			default:
			}
			poll := []unix.PollFd{
				{
					Fd:     int32(events.Fd()),
					Events: unix.POLLPRI | unix.POLLERR,
				},
			}
			if _, err := unix.Poll(poll, 100); err != nil && err != unix.EINTR {
				return
			}
		}
	}()
	return done
}
