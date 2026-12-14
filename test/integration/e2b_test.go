//go:build integration

package integration_test

import (
	"context"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/e2b"
	"github.com/woxQAQ/silo/test/harness/transport"
)

func startE2BTestServer(t *testing.T, relay *transport.Relay, allowPublicPorts bool) string {
	t.Helper()
	handler := relay.App.E2BHandler(e2b.Config{
		Listen:           "127.0.0.1:0",
		AllowPublicPorts: allowPublicPorts,
		Templates: []e2b.TemplateMapping{
			{
				Alias: "base",
				Image: transport.ImageDigest,
				Shape: transport.Shape,
			},
		},
	})
	t.Cleanup(handler.Close)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	srv := &http.Server{
		Handler:   handler,
		Protocols: protocols,
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	return "http://" + ln.Addr().String()
}

func runScript(t *testing.T, dir string, env []string, name string, args ...string) {
	t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), env...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%s %v failed: %v\n%s", name, args, err, out)
	}
}

func requireTool(t *testing.T, name string) {
	t.Helper()
	if _, err := exec.LookPath(name); err != nil {
		if os.Getenv("SANDBOX_REQUIRE_SDK_TESTS") == "1" {
			t.Fatalf("%s not found in $PATH: %v", name, err)
		}
		t.Skipf("%s not found in $PATH (set SANDBOX_REQUIRE_SDK_TESTS=1 to require): %v", name, err)
	}
}

func requireNodeTypeScript(t *testing.T) {
	t.Helper()
	requireTool(t, "node")
	out, err := exec.Command("node", "-p", "Boolean(process.features && process.features.typescript)").CombinedOutput()
	if err != nil || strings.TrimSpace(string(out)) != "true" {
		if os.Getenv("SANDBOX_REQUIRE_SDK_TESTS") == "1" {
			t.Fatalf("node does not support native TypeScript execution: %v (%s)", err, strings.TrimSpace(string(out)))
		}
		t.Skip("node does not support native TypeScript execution (set SANDBOX_REQUIRE_SDK_TESTS=1 to require)")
	}
}

func TestNativeSDKsThroughRustAgent(t *testing.T) {
	relay := transport.OpenRelay(t, transport.RelayOptions{})
	env := []string{
		"SILO_ENDPOINT=" + relay.Client.Endpoint,
		"SILO_TOKEN=" + relay.Client.Token,
		"SILO_SANDBOX_ID=" + relay.SandboxID,
		"SILO_WORK_DIR=" + t.TempDir(),
	}

	t.Run("python", func(t *testing.T) {
		requireTool(t, "uv")
		runScript(t, "", env, "uv", "run", "--locked", "--project", "../../sdk/python", "python", "testdata/native_sdk_check.py")
	})
	t.Run("node", func(t *testing.T) {
		requireNodeTypeScript(t)
		runScript(t, "", env, "node", "testdata/native_sdk_check.ts")
	})
	t.Run("bun", func(t *testing.T) {
		requireTool(t, "bun")
		runScript(t, "", env, "bun", "run", "testdata/native_sdk_check.ts")
	})
}

func TestOfficialE2BSDKBlackbox(t *testing.T) {
	if os.Getenv("SANDBOX_E2B_BLACKBOX") != "1" {
		t.Skip("set SANDBOX_E2B_BLACKBOX=1 to run black-box tests against official PyPI/npm e2b SDKs")
	}
	relay := transport.OpenRelay(t, transport.RelayOptions{})
	publicURL := startE2BTestServer(t, relay, true)
	protectedURL := startE2BTestServer(t, relay, false)

	userLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	userSrv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("hello-user-port"))
		}),
	}
	go func() {
		_ = userSrv.Serve(userLn)
	}()
	t.Cleanup(func() {
		_ = userSrv.Close()
	})

	env := []string{
		"E2B_API_KEY=transport-token",
		"E2B_API_URL=" + publicURL,
		"E2B_SANDBOX_URL=" + publicURL,
		"E2B_PROTECTED_URL=" + protectedURL,
		"E2B_HTTP_VERSION=1.1",
		"E2B_USER_PORT=" + strconv.Itoa(userLn.Addr().(*net.TCPAddr).Port),
		"SILO_WORK_DIR=" + t.TempDir(),
	}

	t.Run("python", func(t *testing.T) {
		runScript(t, "", env, "uv", "run", "--with", "e2b", "--with", "httpx", "python", "testdata/e2b_blackbox.py")
	})

	t.Run("js", func(t *testing.T) {
		jsDir := t.TempDir()
		runScript(t, jsDir, nil, "bun", "add", "e2b")
		rawJS, err := os.ReadFile("testdata/e2b_blackbox.mjs")
		if err != nil {
			t.Fatal(err)
		}
		jsScript := filepath.Join(jsDir, "e2b_blackbox.mjs")
		if err := os.WriteFile(jsScript, rawJS, 0o600); err != nil {
			t.Fatal(err)
		}
		t.Run("bun", func(t *testing.T) {
			runScript(t, jsDir, env, "bun", "run", jsScript)
		})
		t.Run("node", func(t *testing.T) {
			runScript(t, jsDir, env, "node", jsScript)
		})
	})
}
