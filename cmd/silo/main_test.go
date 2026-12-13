package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/woxQAQ/silo/internal/application"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestRunPassesWarmTargetsToApplication(t *testing.T) {
	logger, mode := slog.Default(), gin.Mode()
	t.Cleanup(func() {
		slog.SetDefault(logger)
		gin.SetMode(mode)
	})
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(token, []byte(strings.Repeat("x", 32)), 0o600); err != nil {
		t.Fatal(err)
	}
	// Application.Open validates pool policy before opening the uninitialized
	// state directory (which would fail with store.ErrRecovery instead of ErrInvalid).
	t.Setenv("SILO_CONFIG", "")
	t.Setenv("SILO_WARM_TARGETS", "1x128x64/tpl-base=1,1x128x64/tpl-base=1")
	args := []string{
		"serve",
		"--init=false",
		"--state-dir",
		filepath.Join(dir, "new"),
		"--data-dir",
		filepath.Join(dir, "new"),
		"--root-token-file",
		token,
		"--max-warm=2",
	}
	if err := run(args); !errors.Is(err, application.ErrInvalid) {
		t.Fatalf("serve with duplicate targets returned %v, want application.ErrInvalid", err)
	}
	if err := run(append(args, "--warm-target=1x128x64/tpl-base=3")); !errors.Is(err, application.ErrInvalid) {
		t.Fatalf("serve with target above configured ceiling returned %v, want application.ErrInvalid", err)
	}
	if err := os.Unsetenv("SILO_WARM_TARGETS"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "silo.yaml")
	if err := os.WriteFile(path, []byte("warm-targets: [{shape: {vcpus: 1, memory_mib: 128, disk_mib: 64}, target: 1}]"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(append(args, "--config", path)); !errors.Is(err, application.ErrInvalid) {
		t.Fatalf("serve with missing template source in file returned %v, want application.ErrInvalid", err)
	}
	pathMissingShape := filepath.Join(dir, "silo-no-shape.yaml")
	if err := os.WriteFile(pathMissingShape, []byte("warm-targets: [{template: tpl-base, target: 1}]"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(append(args, "--config", pathMissingShape)); !errors.Is(err, application.ErrInvalid) {
		t.Fatalf("serve with missing shape in file returned %v, want application.ErrInvalid", err)
	}
}

func TestMaintainRespectsGCIntervalZero(t *testing.T) {
	cp := harness.OpenControlPlane(t, nil)
	ctx := context.Background()

	// Seed a deleting image row that background GC would immediately remove.
	if _, err := cp.DB.ExecContext(ctx,
		`INSERT INTO images(digest, layout, state, manifest, work_dir, host_bytes, created_at) VALUES (?, 'merged-erofs-v1', 'deleting', NULL, '', 0, ?)`,
		"sha256:"+strings.Repeat("d", 64), time.Now().UTC().Format(time.RFC3339Nano),
	); err != nil {
		t.Fatal(err)
	}

	workCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	maintain(workCtx, ServeConfig{
		MaintenanceInterval: 10 * time.Millisecond,
		GCInterval:          0,
		GCBatch:             16,
	}, cp.App)

	var count int
	if err := cp.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM images WHERE state='deleting'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("expected GCInterval=0 to disable background GC, remaining deleting images = %d, want 1", count)
	}
}

func TestServeGracefulDrainPreservesInFlightRequest(t *testing.T) {
	cp := harness.OpenControlPlane(t, nil)
	inFlight := make(chan struct{})
	release := make(chan struct{})
	cp.Backend.Before = func(op string, _ hosttypes.Resource) error {
		if op == "launch" {
			close(inFlight)
			<-release
		}
		return nil
	}

	// Reserve a free local TCP address.
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().String()
	_ = probe.Close()

	sock := filepath.Join(t.TempDir(), "silo.sock")
	sigCtx, cancelSig := context.WithCancel(context.Background())
	defer cancelSig()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- serve(sigCtx, ServeConfig{
			CommonConfig: CommonConfig{
				StateDir: cp.StateDir,
				DataDir:  cp.StateDir,
			},
			Listen:              addr,
			Socket:              sock,
			MaintenanceInterval: time.Second,
			GCInterval:          0,
			GCBatch:             16,
		}, cp.App)
	}()

	// Wait until the business listener accepts connections.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		conn, dialErr := net.DialTimeout("tcp", addr, 50*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	shape := harness.DefaultShape
	payload, _ := json.Marshal(types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      &shape,
		TTLSeconds: 60,
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	respCh := make(chan *http.Response, 1)
	reqErrCh := make(chan error, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/claim", bytes.NewReader(payload))
		req.Header.Set("Authorization", "Bearer "+harness.TenantToken)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			reqErrCh <- err
			return
		}
		respCh <- resp
	}()

	select {
	case <-inFlight:
	case err := <-reqErrCh:
		t.Fatalf("claim request failed before reaching launch: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for in-flight claim")
	}

	// Simulate SIGTERM while the HTTP mutation is in flight.
	cancelSig()
	time.Sleep(50 * time.Millisecond)
	close(release)

	select {
	case err := <-reqErrCh:
		t.Fatalf("in-flight claim aborted on SIGTERM: %v", err)
	case resp := <-respCh:
		defer func() {
			_ = resp.Body.Close()
		}()
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("in-flight claim status = %d, want 201", resp.StatusCode)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for in-flight claim response")
	}

	if err := <-serveDone; err != nil {
		t.Fatalf("serve returned error on graceful shutdown: %v", err)
	}
}
