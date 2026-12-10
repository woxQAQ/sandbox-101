//go:build integration

package integration_test

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestSiloConfigRejectsMalformedInputs(t *testing.T) {
	ctx := t.Context()
	bins := harness.ResolveBinaries(t, harness.RepoRoot(t))
	dir := t.TempDir()
	invalidCfg := filepath.Join(dir, "invalid.json")

	configCases := []struct {
		name    string
		payload map[string]any
		want    string
	}{
		{"unknown-key", map[string]any{
			"unknown-key": "unused",
		}, "unknown key"},
		{"fractional-budget", map[string]any{
			"max-vcpus": 1.5,
		}, "decode config"},
		{"null-socket", map[string]any{
			"socket": nil,
		}, "must not be null"},
	}
	for _, tc := range configCases {
		t.Run(tc.name, func(t *testing.T) {
			harness.WriteJSONFile(t, invalidCfg, tc.payload, 0o600)
			harness.MustFail(t, ctx, harness.CommandSpec{
				Binary: bins.Silo,
				Args:   []string{"--config", invalidCfg},
			}, tc.want)
		})
	}

	flagCases := []struct {
		name string
		args []string
		want string
	}{
		{"unknown-flag", []string{"--unknown-flag", "unused"}, "unknown flag"},
		{"partial-tls", []string{"--tls-cert", "unused"}, "provided together"},
		{"invalid-log-level", []string{"--log-level", "invalid"}, "unsupported log level"},
		{"invalid-log-format", []string{"--log-format", "invalid"}, "unsupported log format"},
	}
	for _, tc := range flagCases {
		t.Run(tc.name, func(t *testing.T) {
			harness.MustFail(t, ctx, harness.CommandSpec{
				Binary: bins.Silo,
				Args:   tc.args,
			}, tc.want)
		})
	}
}

func TestSiloDaemonCLIProtocolsBackupAndRestore(t *testing.T) {
	ctx := t.Context()
	bins := harness.ResolveBinaries(t, harness.RepoRoot(t))
	work := harness.TempDirInSHM(t, "silo-cli-")

	stateDir := filepath.Join(work, "state")
	mgmtSock := filepath.Join(work, "management.sock")
	token := randomHexToken(t)
	tokenFile := filepath.Join(work, "root.token")
	harness.WriteSecretFile(t, tokenFile, token)

	port := harness.FreePort(t)
	endpoint := fmt.Sprintf("http://127.0.0.1:%d", port)

	siloCfg := filepath.Join(work, "silo.json")
	harness.WriteJSONFile(t, siloCfg, map[string]any{
		"state-dir":       stateDir,
		"socket":          filepath.Join(work, "unused.sock"),
		"listen":          "127.0.0.1:1",
		"root-token-file": tokenFile,
		"gc-interval":     "0s",
		"max-memory-mib":  8192,
		"max-vcpus":       64,
		"log-format":      "json",
		"log-level":       "warn",
	}, 0o600)

	clientCfg := filepath.Join(work, "siloctl.json")
	harness.WriteJSONFile(t, clientCfg, map[string]any{
		"endpoint":   "http://127.0.0.1:1",
		"token-file": tokenFile,
	}, 0o600)

	adminCfg := filepath.Join(work, "siloctl-admin.json")
	harness.WriteJSONFile(t, adminCfg, map[string]any{
		"socket": filepath.Join(work, "unused.sock"),
	}, 0o600)

	startDaemon := func(name string, init bool, targetState, targetSock string, targetPort int) *harness.Process {
		t.Helper()
		args := []string{"--config", siloCfg, "--state-dir", targetState, "--data-dir", targetState}
		if init {
			args = append(args, "--listen", fmt.Sprintf("127.0.0.1:%d", targetPort), "--socket", targetSock, "--init")
		}
		proc := harness.StartProcess(t, harness.ProcessSpec{
			Name:   name,
			Binary: bins.Silo,
			Args:   args,
			LogDir: work,
			Env: map[string]string{
				"SILO_LISTEN":    fmt.Sprintf("127.0.0.1:%d", targetPort),
				"SILO_SOCKET":    targetSock,
				"SILO_LOG_LEVEL": "info",
			},
		})
		targetEndpoint := fmt.Sprintf("http://127.0.0.1:%d", targetPort)
		proc.AwaitReady(t, ctx, 10*time.Second, func(probeCtx context.Context) error {
			return harness.ProbeHealthz(probeCtx, targetEndpoint)
		})
		return proc
	}

	siloArgs := []string{"--config", clientCfg, "--endpoint", endpoint}
	adminArgs := []string{"admin", "--config", adminCfg, "--socket", mgmtSock}

	daemon := startDaemon("silo-1", true, stateDir, mgmtSock, port)
	var tenantToken string

	t.Run("protocols-status-and-strict-json-errors", func(t *testing.T) {
		business := harness.MustRunJSON[map[string]any](t, ctx, harness.CommandSpec{
			Binary: bins.Siloctl,
			Args:   append(append([]string{}, siloArgs...), "status"),
			Env: map[string]string{
				"SILOCTL_ENDPOINT": "http://127.0.0.1:2",
			},
		})
		local := harness.MustRunJSON[map[string]any](t, ctx, harness.CommandSpec{
			Binary: bins.Siloctl,
			Args:   append(append([]string{}, adminArgs...), "status"),
			Env: map[string]string{
				"SILOCTL_ADMIN_SOCKET": filepath.Join(work, "wrong.sock"),
			},
		})
		if !reflect.DeepEqual(business, local) || len(local) != 1 {
			t.Fatalf("status mismatch: business=%v local=%v", business, local)
		}
		if _, ok := local["draining"]; !ok {
			t.Fatalf("status missing draining key: %v", local)
		}
		list := harness.MustRunJSON[[]types.Sandbox](t, ctx, harness.CommandSpec{
			Binary: bins.Siloctl,
			Args:   append(append([]string{}, siloArgs...), "list"),
		})
		if len(list) != 0 {
			t.Fatalf("initial list = %+v, want empty", list)
		}

		// Both TCP and UDS management return the exact same 400 error on trailing JSON tokens.
		wantErr := types.APIError{
			Code:    types.CodeInvalid,
			Message: "request must contain one JSON value",
		}
		assertTrailingJSONRejected(t, endpoint+"/v1/tenants", token, nil, wantErr)
		assertTrailingJSONRejected(t, "http://unix/v1/manage", "", unixHTTPClient(mgmtSock), wantErr)
	})

	t.Run("tenant-provisioning-and-request-file-guards", func(t *testing.T) {
		tenantFile := filepath.Join(work, "tenant.json")
		harness.WriteJSONFile(t, tenantFile, map[string]any{
			"id":              "smoke",
			"max_sandboxes":   2,
			"max_storage_mib": 256,
		}, 0o600)
		created := harness.MustRunJSON[types.Tenant](t, ctx, harness.CommandSpec{
			Binary: bins.Siloctl,
			Args:   append(append([]string{}, siloArgs...), "--request-file", tenantFile, "tenant"),
		})
		if created.ID != "smoke" || created.Token == "" {
			t.Fatalf("unexpected tenant delivery: %+v", created)
		}
		tenantToken = created.Token
		assertEmptySandboxList(t, endpoint, tenantToken)

		malformed := filepath.Join(work, "malformed.json")
		for _, payload := range []string{`{"unknown":true}`, `{} {}`, strings.Repeat("x", (1<<20)+1)} {
			if err := os.WriteFile(malformed, []byte(payload), 0o600); err != nil {
				t.Fatal(err)
			}
			harness.MustFail(t, ctx, harness.CommandSpec{
				Binary: bins.Siloctl,
				Args:   append(append([]string{}, siloArgs...), "--request-file", malformed, "tenant"),
			}, "")
		}
		harness.MustFail(t, ctx, harness.CommandSpec{
			Binary: bins.Siloctl,
			Args:   append(append([]string{}, siloArgs...), "tenant"),
			Stdin:  `{"id":"ignored"}`,
		}, "--request-file")
		harness.MustFail(t, ctx, harness.CommandSpec{
			Binary: bins.Siloctl,
			Args:   append(append([]string{}, siloArgs...), "--request-file", "-", "tenant"),
		}, "--request-file")
		harness.MustFail(t, ctx, harness.CommandSpec{
			Binary: bins.Siloctl,
			Args:   append(append([]string{}, siloArgs...), "--request-file", work, "tenant"),
		}, "")
		fifo := filepath.Join(work, "intent.fifo")
		if err := unix.Mkfifo(fifo, 0o600); err != nil {
			t.Fatal(err)
		}
		harness.MustFail(t, ctx, harness.CommandSpec{
			Binary: bins.Siloctl,
			Args:   append(append([]string{}, siloArgs...), "--request-file", fifo, "tenant"),
		}, "regular file")
		harness.MustFail(t, ctx, harness.CommandSpec{
			Binary: bins.Siloctl,
			Args:   append(append([]string{}, siloArgs...), "--request-file", tenantFile, "list"),
		}, "")
	})

	t.Run("writer-exclusion", func(t *testing.T) {
		harness.MustFail(t, ctx, harness.CommandSpec{
			Binary: bins.Silo,
			Args: []string{
				"--config",
				siloCfg,
				"--listen",
				"127.0.0.1:0",
				"--socket",
				filepath.Join(work, "second.sock"),
			},
		}, "another writer")
		blockedBackup := filepath.Join(work, "blocked-backup")
		harness.MustFail(t, ctx, harness.CommandSpec{
			Binary: bins.Silo,
			Args: []string{
				"--state-dir",
				stateDir,
				"--mode",
				"backup",
				"--backup",
				blockedBackup,
			},
		}, "another writer")
		if _, err := os.Stat(blockedBackup); !os.IsNotExist(err) {
			t.Fatalf("blocked backup unexpectedly created %s", blockedBackup)
		}
	})

	t.Run("management-gc", func(t *testing.T) {
		dryRun := harness.MustRunJSON[struct {
			GC types.GCReport `json:"gc"`
		}](t, ctx, harness.CommandSpec{
			Binary: bins.Siloctl,
			Args:   append(append([]string{}, adminArgs...), "gc", "--dry-run"),
		})
		if !dryRun.GC.DryRun {
			t.Fatalf("gc --dry-run returned DryRun=false: %+v", dryRun.GC)
		}
		reqFile := filepath.Join(work, "gc.json")
		harness.WriteJSONFile(t, reqFile, map[string]any{
			"action": "gc",
			"gc": map[string]any{
				"dry_run": true,
			},
		}, 0o600)
		fromFile := harness.MustRunJSON[struct {
			GC types.GCReport `json:"gc"`
		}](t, ctx, harness.CommandSpec{
			Binary: bins.Siloctl,
			Args:   append(append([]string{}, adminArgs...), "request", "--request-file", reqFile),
		})
		if !fromFile.GC.DryRun {
			t.Fatalf("admin request gc dry_run returned DryRun=false: %+v", fromFile.GC)
		}
		harness.MustFail(t, ctx, harness.CommandSpec{
			Binary: bins.Siloctl,
			Args:   append(append([]string{}, adminArgs...), "request"),
		}, "")
		collected := harness.MustRunJSON[struct {
			GC types.GCReport `json:"gc"`
		}](t, ctx, harness.CommandSpec{
			Binary: bins.Siloctl,
			Args:   append(append([]string{}, adminArgs...), "gc"),
		})
		if collected.GC.DryRun {
			t.Fatalf("synchronous gc returned DryRun=true: %+v", collected.GC)
		}
	})

	t.Run("restart-env-precedence-and-json-logs", func(t *testing.T) {
		daemon.Terminate(t)
		daemon = startDaemon("silo-2", false, stateDir, mgmtSock, port)

		status := harness.MustRunJSON[map[string]any](t, ctx, harness.CommandSpec{
			Binary: bins.Siloctl,
			Args:   []string{"--config", clientCfg, "status"},
			Env: map[string]string{
				"SILOCTL_ENDPOINT": endpoint,
			},
		})
		adminStatus := harness.MustRunJSON[map[string]any](t, ctx, harness.CommandSpec{
			Binary: bins.Siloctl,
			Args:   []string{"admin", "status"},
			Env: map[string]string{
				"SILOCTL_CONFIG":       clientCfg,
				"SILOCTL_TOKEN_FILE":   filepath.Join(work, "missing.token"),
				"SILOCTL_ADMIN_CONFIG": adminCfg,
				"SILOCTL_ADMIN_SOCKET": mgmtSock,
			},
		})
		if !reflect.DeepEqual(status, adminStatus) {
			t.Fatalf("restart status mismatch: %v vs %v", status, adminStatus)
		}
		assertEmptySandboxList(t, endpoint, tenantToken)

		// Verify structured JSON logging honored SILO_LOG_LEVEL=info over file's warn.
		daemon.Terminate(t)
		foundListening := false
		for _, line := range strings.Split(strings.TrimSpace(daemon.ReadLog()), "\n") {
			if line == "" {
				continue
			}
			var entry map[string]any
			if err := json.Unmarshal([]byte(line), &entry); err != nil {
				t.Fatalf("non-JSON log line: %q (%v)", line, err)
			}
			if _, ok := entry["time"]; !ok {
				t.Fatalf("log missing time field: %v", entry)
			}
			if entry["msg"] == "Silo listening" && entry["level"] == "INFO" {
				foundListening = true
			}
		}
		if !foundListening {
			t.Fatalf("expected INFO Silo listening log entry; log:\n%s", daemon.ReadLog())
		}
	})

	t.Run("doctor-preflight-report", func(t *testing.T) {
		res := harness.RunCommand(ctx, harness.CommandSpec{
			Binary: bins.Silo,
			Args:   []string{"--config", siloCfg, "--mode", "doctor"},
		})
		var report struct {
			Checks []struct {
				Name string `json:"name"`
				OK   bool   `json:"ok"`
			} `json:"checks"`
		}
		if err := json.Unmarshal([]byte(res.Stdout), &report); err != nil {
			t.Fatalf("doctor stdout is not valid JSON: %v\nstdout: %s\nstderr: %s", err, res.Stdout, res.Stderr)
		}
		got := map[string]bool{}
		for _, item := range report.Checks {
			got[item.Name] = item.OK
		}
		wantNames := []string{
			"hypervisor",
			"devices",
			"cgroup",
			"network",
			"image-tools",
			"storage",
			"state",
		}
		if len(got) != len(wantNames) {
			t.Fatalf("doctor checks = %v, want keys %v", got, wantNames)
		}
		for _, name := range wantNames {
			if _, ok := got[name]; !ok {
				t.Fatalf("doctor missing check %q: %v", name, got)
			}
		}
		if !got["storage"] || !got["state"] {
			t.Fatalf("doctor expected storage and state checks to pass on /dev/shm: %s", res.Stdout)
		}
	})

	t.Run("offline-backup-restore-and-boot", func(t *testing.T) {
		backupDir := filepath.Join(work, "backup")
		point := harness.MustRunJSON[struct {
			ID        string            `json:"id"`
			Format    int               `json:"format"`
			CreatedAt string            `json:"created_at"`
			Files     map[string]string `json:"files"`
		}](t, ctx, harness.CommandSpec{
			Binary: bins.Silo,
			Args: []string{
				"--state-dir",
				stateDir,
				"--mode",
				"backup",
				"--backup",
				backupDir,
			},
		})
		if point.Format != 5 || len(point.Files) != 1 || point.Files["silo.db"] == "" {
			t.Fatalf("unexpected backup manifest: %+v", point)
		}
		for name, expected := range point.Files {
			raw, err := os.ReadFile(filepath.Join(backupDir, name))
			if err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256(raw)
			actual := "sha256:" + hex.EncodeToString(sum[:])
			if actual != expected {
				t.Fatalf("backup %s checksum = %s, want %s", name, actual, expected)
			}
		}

		// Restore into a completely fresh state directory, verify via doctor, and boot Silo.
		restoredState := filepath.Join(work, "restored-state")
		harness.MustRunJSON[map[string]any](t, ctx, harness.CommandSpec{
			Binary: bins.Silo,
			Args: []string{
				"--state-dir",
				restoredState,
				"--mode",
				"restore-backup",
				"--backup",
				backupDir,
			},
		})

		doctorRes := harness.RunCommand(ctx, harness.CommandSpec{
			Binary: bins.Silo,
			Args: []string{
				"--config",
				siloCfg,
				"--state-dir",
				restoredState,
				"--mode",
				"doctor",
			},
		})
		var doctorReport struct {
			Checks []struct {
				Name string `json:"name"`
				OK   bool   `json:"ok"`
			} `json:"checks"`
		}
		if err := json.Unmarshal([]byte(doctorRes.Stdout), &doctorReport); err != nil {
			t.Fatalf("doctor on restored state: %v (%s)", err, doctorRes.Stdout)
		}
		stateOK := false
		for _, c := range doctorReport.Checks {
			if c.Name == "state" {
				stateOK = c.OK
			}
		}
		if !stateOK {
			t.Fatalf("doctor reported state check failed after restore-backup: %s", doctorRes.Stdout)
		}

		restoredPort := harness.FreePort(t)
		restoredSock := filepath.Join(work, "restored.sock")
		restoredProc := startDaemon("silo-restored", false, restoredState, restoredSock, restoredPort)
		defer restoredProc.Terminate(t)

		// Tenant created before backup must authenticate cleanly against the restored daemon.
		assertEmptySandboxList(t, fmt.Sprintf("http://127.0.0.1:%d", restoredPort), tenantToken)
	})
}

func randomHexToken(t *testing.T) string {
	t.Helper()
	var buf [32]byte
	if _, err := rand.Read(buf[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(buf[:])
}

func unixHTTPClient(sockPath string) *http.Client {
	return &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", sockPath)
			},
		},
	}
}

func assertTrailingJSONRejected(t *testing.T, url, bearer string, client *http.Client, want types.APIError) {
	t.Helper()
	if client == nil {
		client = &http.Client{
			Timeout: 5 * time.Second,
		}
	}
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(`{} {}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusBadRequest {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("POST %s status = %d (%s), want 400", url, resp.StatusCode, string(body))
	}
	var got types.APIError
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode error body from %s: %v", url, err)
	}
	if got != want {
		t.Fatalf("POST %s error = %+v, want %+v", url, got, want)
	}
}

func assertEmptySandboxList(t *testing.T, endpoint, bearer string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, endpoint+"/v1/sandboxes", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+bearer)
	resp, err := (&http.Client{
		Timeout: 5 * time.Second,
	}).Do(req)
	if err != nil {
		t.Fatalf("GET /v1/sandboxes: %v", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET /v1/sandboxes status = %d (%s), want 200", resp.StatusCode, string(body))
	}
	var list []types.Sandbox
	if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
		t.Fatal(err)
	}
	if len(list) != 0 {
		t.Fatalf("GET /v1/sandboxes = %+v, want empty", list)
	}
}
