// Package transport provides the Go-to-Rust sandbox relay test harness backed
// by the real compiled Rust unix_fixture process.
package transport

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/api"
	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/host/guest"
	"github.com/woxQAQ/silo/internal/unixsock"
	pb "github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/test/oci"
	"github.com/woxQAQ/silo/types"
)

// ImageDigest and Shape are the default fixture image/shape registered by OpenRelay.
var (
	ImageDigest = "sha256:" + strings.Repeat("a", 64)
	Shape       = types.Shape{
		VCPUs:     1,
		MemoryMiB: 128,
		DiskMiB:   64,
	}
)

// Relay bundles a live Silo App wired over HTTP to a running Rust unix_fixture.
type Relay struct {
	App       *application.App
	Client    *sdk.Client
	Principal auth.Principal
	SandboxID string
}

// RelayOptions configures OpenRelay.
type RelayOptions struct {
	LongRuntimePath bool
}

// OpenRelay launches the compiled Rust unix_fixture (SANDBOX_AGENT_FIXTURE),
// wires a private Silo App + HTTP server to it, and claims one active sandbox.
func OpenRelay(t *testing.T, opts RelayOptions) *Relay {
	t.Helper()
	binary := os.Getenv("SANDBOX_AGENT_FIXTURE")
	if binary == "" {
		t.Fatal("SANDBOX_AGENT_FIXTURE is required; run just integration")
	}
	root := privateSHMRoot(t)
	if opts.LongRuntimePath {
		root = filepath.Join(root, strings.Repeat("owned-", 24))
		if err := os.Mkdir(root, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	guestDir := privateSHMRoot(t)
	command := exec.Command(binary, guestDir)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = command.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() {
		exited <- command.Wait()
	}()
	t.Cleanup(func() {
		_ = command.Process.Signal(syscall.SIGTERM)
		select {
		case <-exited:
		case <-time.After(3 * time.Second):
			_ = command.Process.Kill()
			<-exited
		}
	})
	ready := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(stdout).ReadString('\n')
		ready <- line
	}()
	select {
	case line := <-ready:
		if !strings.HasPrefix(line, "ready ") {
			t.Fatalf("fixture startup: %s %s", line, stderr.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Rust fixture did not become ready")
	}

	backend := &relayRuntime{
		workload:     filepath.Join(guestDir, "workload.sock"),
		resources:    map[string]host.Resource{},
		observations: map[string]host.Observation{},
		listeners:    map[string]*net.UnixListener{},
	}
	t.Cleanup(backend.close)

	app, err := application.Open(application.Options{
		StateDir:     root,
		DataDir:      root,
		Initialize:   true,
		Backend:      backend,
		Guest:        relayGuest{},
		AdminToken:   "integration-root-token",
		MaxMemoryMiB: 8192,
		MaxVCPUs:     64,
		SafetyBytes:  1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	oci.SeedReadyImage(t, app.State.Database(), app.State.Directory(), ImageDigest)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := app.Tenants.PutTenant(ctx, auth.Principal{
		Root: true,
	}, types.Tenant{
		ID:            "transport",
		Token:         "transport-token",
		MaxSandboxes:  10,
		MaxStorageMiB: 4096,
	}); err != nil {
		t.Fatal(err)
	}
	principal := auth.Principal{
		TenantID: "transport",
	}
	shape := Shape
	delivery, err := app.Sandbox.Claim(ctx, principal, "claim", types.ClaimSandboxRequest{
		Image: ImageDigest,
		Shape: &shape,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(api.New(api.Services{
		Authentication: app.Authentication,
		Catalog:        app.Catalog,
		Sandbox:        app.Sandbox,
		Tenants:        app.Tenants,
		Dataplane:      app.Dataplane,
		Node:           app.Node,
		Credentials:    app.Credentials,
	}))
	t.Cleanup(server.Close)

	return &Relay{
		App:       app,
		Client:    sdk.New(server.URL, delivery.Token),
		Principal: principal,
		SandboxID: delivery.Sandbox.ID,
	}
}

// RequestFrame constructs a single-frame protocol request with EOF=true.
func RequestFrame(id, method string, params map[string]any) *pb.Frame {
	return &pb.Frame{
		ID:     id,
		Method: method,
		Params: params,
		EOF:    true,
	}
}

type closeWriter interface {
	// CloseWrite sends EOF to the peer while leaving the read side open.
	CloseWrite() error
}

type relayRuntime struct {
	mu           sync.Mutex
	workload     string
	next         int
	resources    map[string]host.Resource
	observations map[string]host.Observation
	listeners    map[string]*net.UnixListener
}

func (backend *relayRuntime) Compatibility() string {
	return "rust-transport-host-fixture"
}

func (backend *relayRuntime) ValidateHostConfig(_ context.Context, config host.Config) error {
	return host.CheckConfig(&config)
}

func (backend *relayRuntime) Prepare(ctx context.Context, resource host.Resource) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, directory := range []string{filepath.Dir(resource.Disk), filepath.Join(resource.Dir, "capture")} {
		if err := os.MkdirAll(directory, 0o700); err != nil {
			return err
		}
	}
	file, err := os.OpenFile(resource.Disk, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	return errors.Join(file.Truncate(resource.Config.Shape.DiskMiB<<20), file.Close())
}

func (backend *relayRuntime) Inspect(ctx context.Context, resource host.Resource) (host.Observation, error) {
	if err := ctx.Err(); err != nil {
		return host.Observation{}, err
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if original, ok := backend.resources[resource.VMID]; ok && !reflect.DeepEqual(original, resource) {
		return host.Observation{}, errors.New("fixture refuses another generation")
	}
	return backend.observations[resource.VMID], nil
}

func (backend *relayRuntime) Launch(ctx context.Context, resource host.Resource, _ bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.observations[resource.VMID].Alive {
		return errors.New("fixture refuses duplicate launch")
	}
	for _, directory := range []string{filepath.Join(resource.RunDir, "io"), filepath.Join(resource.RunDir, "root")} {
		if err := os.MkdirAll(directory, 0o700); err != nil {
			return err
		}
	}
	for _, name := range []string{"launch.json", "process.json", "console.log"} {
		if err := os.WriteFile(filepath.Join(resource.RunDir, name), []byte("owned transport fixture"), 0o600); err != nil {
			return err
		}
	}
	directory, err := unix.Open(filepath.Join(resource.RunDir, "io"), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() {
		_ = unix.Close(directory)
	}()
	apiSocket, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() {
		_ = unix.Close(apiSocket)
	}()
	if err = unix.Bind(apiSocket, &unix.SockaddrUnix{
		Name: fmt.Sprintf("/proc/self/fd/%d/api.sock", directory),
	}); err != nil {
		return err
	}
	listener, err := unixsock.Listen(filepath.Join(resource.RunDir, "io", "vsock"))
	if err != nil {
		return err
	}
	backend.next++
	backend.resources[resource.VMID] = resource
	backend.observations[resource.VMID] = host.Observation{
		Alive:     true,
		PID:       1000 + backend.next,
		StartTime: uint64(backend.next),
	}
	backend.listeners[resource.VMID] = listener
	go backend.accept(listener)
	return nil
}

func (backend *relayRuntime) accept(listener *net.UnixListener) {
	for {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		go func() {
			reader := bufio.NewReader(conn)
			line, err := reader.ReadString('\n')
			if err != nil || line != "CONNECT 2048\n" {
				_ = conn.Close()
				return
			}
			upstream, err := net.Dial("unix", backend.workload)
			if err != nil {
				_ = conn.Close()
				return
			}
			if _, err = io.WriteString(conn, "OK 2048\n"); err != nil {
				_ = conn.Close()
				_ = upstream.Close()
				return
			}
			if count := reader.Buffered(); count > 0 {
				if _, err = io.CopyN(upstream, reader, int64(count)); err != nil {
					_ = conn.Close()
					_ = upstream.Close()
					return
				}
			}
			duplex(conn, upstream)
		}()
	}
}

func (backend *relayRuntime) Boot(ctx context.Context, resource host.Resource, _ bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	obs := backend.observations[resource.VMID]
	if !obs.Alive {
		return errors.New("fixture has no live process")
	}
	obs.Booted, obs.Configured = true, true
	backend.observations[resource.VMID] = obs
	return nil
}

func (backend *relayRuntime) Agent(ctx context.Context, _ host.Resource, _ bool) error {
	return ctx.Err()
}

func (backend *relayRuntime) SetNetworkEnabled(ctx context.Context, resource host.Resource, enabled bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if enabled {
		return errors.New("transport fixture forbids routed networking")
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	obs := backend.observations[resource.VMID]
	obs.Network = false
	backend.observations[resource.VMID] = obs
	return nil
}

func (backend *relayRuntime) Stop(ctx context.Context, resource host.Resource) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if original, ok := backend.resources[resource.VMID]; ok && !reflect.DeepEqual(original, resource) {
		return errors.New("fixture refuses another generation")
	}
	if listener := backend.listeners[resource.VMID]; listener != nil {
		_ = listener.Close()
		delete(backend.listeners, resource.VMID)
	}
	backend.observations[resource.VMID] = host.Observation{}
	return nil
}

func (backend *relayRuntime) Remove(ctx context.Context, resource host.Resource) error {
	obs, err := backend.Inspect(ctx, resource)
	if err != nil {
		return err
	}
	if obs.Alive {
		return errors.New("fixture refuses live removal")
	}
	return nil
}

func (backend *relayRuntime) Pause(context.Context, host.Resource) error {
	return errors.New("transport fixture does not implement capture")
}

func (backend *relayRuntime) Unpause(context.Context, host.Resource) error {
	return errors.New("transport fixture does not implement restore")
}

func (backend *relayRuntime) Capture(context.Context, host.Resource, string) error {
	return errors.New("transport fixture does not implement capture")
}

func (backend *relayRuntime) close() {
	backend.mu.Lock()
	defer backend.mu.Unlock()
	for _, listener := range backend.listeners {
		_ = listener.Close()
	}
}

type relayGuest struct {
	guest.Client
}

func (g relayGuest) Info(ctx context.Context, resource host.Resource) error {
	conn, err := g.Connect(ctx, resource)
	if err != nil {
		return err
	}
	defer func() {
		_ = conn.Close()
	}()
	if err := pb.WriteFrame(conn, &pb.Frame{
		ID:     "relay-info",
		Method: "info",
		Params: map[string]any{},
		EOF:    true,
	}); err != nil {
		return err
	}
	reply, err := pb.ReadFrame(conn)
	if err != nil {
		return err
	}
	if reply.Error != "" || reply.Params["portal"] != "workload" || reply.Params["protocol"] != float64(1) {
		return errors.New("unexpected relay guest info response")
	}
	if quiesced, _ := reply.Params["quiesced"].(bool); quiesced {
		return host.ErrConflict
	}
	if frozen, _ := reply.Params["frozen"].(bool); frozen {
		return host.ErrConflict
	}
	return nil
}

func (relayGuest) Activate(context.Context, host.Resource, host.GuestActivation) (host.GuestFreeze, error) {
	return host.GuestFreeze{}, nil
}

func (relayGuest) Freeze(_ context.Context, _ host.Resource, opID string) (host.GuestFreeze, error) {
	return host.GuestFreeze{
		Frozen:    true,
		OpID:      opID,
		FreezeGen: 1,
	}, nil
}

func (relayGuest) Thaw(_ context.Context, _ host.Resource, req host.GuestThawRequest) (host.GuestFreeze, error) {
	return host.GuestFreeze{
		Frozen:    false,
		FreezeGen: req.FreezeGen,
	}, nil
}

func (relayGuest) SyncClock(context.Context, host.Resource) error {
	return nil
}

func (relayGuest) PrepareTemplate(context.Context, host.Resource) error {
	return nil
}

func closeWrite(conn net.Conn) {
	if half, ok := conn.(closeWriter); ok {
		_ = half.CloseWrite()
	}
}

func duplex(left, right net.Conn) {
	defer func() {
		_ = left.Close()
	}()
	defer func() {
		_ = right.Close()
	}()
	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(left, right)
		closeWrite(left)
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(right, left)
		closeWrite(right)
		done <- struct{}{}
	}()
	<-done
	<-done
}

func privateSHMRoot(t *testing.T) string {
	t.Helper()
	for range 100 {
		var entropy [2]byte
		if _, err := rand.Read(entropy[:]); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join("/dev/shm", "e."+hex.EncodeToString(entropy[:]))
		if err := os.Mkdir(path, 0o700); os.IsExist(err) {
			continue
		} else if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := os.RemoveAll(path); err != nil {
				t.Error(err)
			}
		})
		return path
	}
	t.Fatal("cannot allocate private short tmpfs root")
	return ""
}
