// Package harness provides black-box subprocess, CLI, and filesystem fixture
// utilities shared across Haven's cross-process integration and real-KVM E2E suites.
package harness

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"
)

// RepoRoot locates the repository root containing go.mod, regardless of the
// caller's working directory or package depth.
func RepoRoot(t *testing.T) string {
	t.Helper()
	if _, file, _, ok := runtime.Caller(0); ok {
		candidate := filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
		if _, err := os.Stat(filepath.Join(candidate, "go.mod")); err == nil {
			return candidate
		}
	}
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("unable to locate repository root containing go.mod from %s", dir)
		}
		dir = parent
	}
}

// ProcessSpec describes an owned background subprocess started by StartProcess.
type ProcessSpec struct {
	Name   string
	Binary string
	Args   []string
	Env    map[string]string
	LogDir string
}

// Process owns one background OS subprocess and its captured log file.
type Process struct {
	Name    string
	LogPath string
	cmd     *exec.Cmd
	done    chan error
	stopped bool
}

// StartProcess launches spec in the background, streaming stdout and stderr to
// <LogDir>/<Name>.log (defaulting to t.TempDir()), and registers cleanup.
func StartProcess(t *testing.T, spec ProcessSpec) *Process {
	t.Helper()
	logDir := spec.LogDir
	if logDir == "" {
		logDir = t.TempDir()
	}
	logPath := filepath.Join(logDir, spec.Name+".log")
	logFile, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatalf("open process log %s: %v", logPath, err)
	}
	cmd := exec.Command(spec.Binary, spec.Args...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if len(spec.Env) > 0 {
		cmd.Env = MergeEnv(os.Environ(), spec.Env)
	}
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		t.Fatalf("start %s (%s): %v", spec.Name, spec.Binary, err)
	}
	proc := &Process{
		Name:    spec.Name,
		LogPath: logPath,
		cmd:     cmd,
		done:    make(chan error, 1),
	}
	go func() {
		proc.done <- cmd.Wait()
		_ = logFile.Close()
	}()
	t.Cleanup(func() {
		proc.EnsureStopped(t)
	})
	return proc
}

// PID returns the OS process identifier of the launched subprocess.
func (p *Process) PID() int {
	return p.cmd.Process.Pid
}

// AwaitReady polls ready until it returns nil, failing immediately if the
// subprocess exits early or the deadline elapses.
func (p *Process) AwaitReady(t *testing.T, ctx context.Context, timeout time.Duration, ready func(context.Context) error) {
	t.Helper()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	var last error
	for {
		attemptCtx, cancel := context.WithTimeout(ctx, time.Second)
		last = ready(attemptCtx)
		cancel()
		if last == nil {
			return
		}
		select {
		case err := <-p.done:
			p.stopped = true
			t.Fatalf("%s exited before readiness: %v (last probe: %v)\n--- log %s ---\n%s", p.Name, err, last, p.LogPath, p.ReadLog())
		case <-ctx.Done():
			t.Fatalf("%s readiness canceled: %v (last probe: %v)\n--- log %s ---\n%s", p.Name, ctx.Err(), last, p.LogPath, p.ReadLog())
		case <-deadline.C:
			t.Fatalf("%s readiness timed out: %v\n--- log %s ---\n%s", p.Name, last, p.LogPath, p.ReadLog())
		case <-time.After(25 * time.Millisecond):
		}
	}
}

// Terminate sends SIGTERM and requires a clean exit status 0 within 10s.
func (p *Process) Terminate(t *testing.T) {
	t.Helper()
	if p.stopped {
		return
	}
	p.stopped = true
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Fatalf("signal SIGTERM to %s: %v", p.Name, err)
	}
	select {
	case err := <-p.done:
		if err != nil {
			t.Fatalf("%s did not shut down cleanly: %v\n--- log %s ---\n%s", p.Name, err, p.LogPath, p.ReadLog())
		}
	case <-time.After(10 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.done
		t.Fatalf("%s timed out on SIGTERM\n--- log %s ---\n%s", p.Name, p.LogPath, p.ReadLog())
	}
}

// Kill immediately terminates the subprocess with SIGKILL (used for crash/adoption testing).
func (p *Process) Kill(t *testing.T) {
	t.Helper()
	if p.stopped {
		return
	}
	p.stopped = true
	if err := p.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Errorf("kill %s: %v", p.Name, err)
	}
	select {
	case <-p.done:
	case <-time.After(10 * time.Second):
		t.Errorf("%s did not exit after SIGKILL (PID %d)", p.Name, p.cmd.Process.Pid)
	}
}

// EnsureStopped terminates any still-running process during test cleanup.
func (p *Process) EnsureStopped(t *testing.T) {
	t.Helper()
	if p.stopped {
		return
	}
	p.Kill(t)
}

// ReadLog returns the captured combined output of the subprocess.
func (p *Process) ReadLog() string {
	raw, err := os.ReadFile(p.LogPath)
	if err != nil {
		return fmt.Sprintf("<unable to read log %s: %v>", p.LogPath, err)
	}
	return string(raw)
}

// CommandSpec describes a synchronous CLI invocation.
type CommandSpec struct {
	Binary  string
	Args    []string
	Env     map[string]string
	Stdin   string
	Timeout time.Duration
}

// CommandResult captures stdout, stderr, and exit error from RunCommand.
type CommandResult struct {
	Stdout string
	Stderr string
	Err    error
}

// RunCommand executes spec synchronously with bounded timeout.
func RunCommand(ctx context.Context, spec CommandSpec) CommandResult {
	timeout := spec.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(runCtx, spec.Binary, spec.Args...)
	if len(spec.Env) > 0 {
		cmd.Env = MergeEnv(os.Environ(), spec.Env)
	}
	if spec.Stdin != "" {
		cmd.Stdin = strings.NewReader(spec.Stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return CommandResult{
		Stdout: stdout.String(),
		Stderr: stderr.String(),
		Err:    err,
	}
}

// MustRunJSON executes spec, requires exit code 0, and decodes stdout JSON into T.
func MustRunJSON[T any](t *testing.T, ctx context.Context, spec CommandSpec) T {
	t.Helper()
	res := RunCommand(ctx, spec)
	if res.Err != nil {
		t.Fatalf("%s %v failed: %v\nstdout: %s\nstderr: %s", spec.Binary, spec.Args, res.Err, res.Stdout, res.Stderr)
	}
	var out T
	if err := json.Unmarshal([]byte(res.Stdout), &out); err != nil {
		t.Fatalf("decode JSON from %s %v: %v\nstdout: %s", spec.Binary, spec.Args, err, res.Stdout)
	}
	return out
}

// MustFail executes spec, requires a non-zero exit status, and checks wantStderrSubstr if non-empty.
func MustFail(t *testing.T, ctx context.Context, spec CommandSpec, wantStderrSubstr string) CommandResult {
	t.Helper()
	res := RunCommand(ctx, spec)
	if res.Err == nil {
		t.Fatalf("%s %v unexpectedly succeeded\nstdout: %s\nstderr: %s", spec.Binary, spec.Args, res.Stdout, res.Stderr)
	}
	if wantStderrSubstr != "" && !strings.Contains(res.Stderr, wantStderrSubstr) {
		t.Fatalf("%s %v stderr = %q, want substring %q", spec.Binary, spec.Args, res.Stderr, wantStderrSubstr)
	}
	return res
}

// ProbeHealthz returns nil when GET <endpoint>/healthz responds 200 {"status":"ok"}.
func ProbeHealthz(ctx context.Context, endpoint string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(endpoint, "/")+"/healthz", nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthz status %d", resp.StatusCode)
	}
	var payload map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return err
	}
	if payload["status"] != "ok" {
		return fmt.Errorf("unexpected healthz payload: %v", payload)
	}
	return nil
}

// Binaries holds paths to compiled haven and havenctl executables.
type Binaries struct {
	Haven    string
	Havenctl string
}

// ResolveBinaries locates SANDBOX_HAVEN_BIN / SANDBOX_HAVENCTL_BIN, falls back to
// <repoRoot>/bin/{haven,havenctl} if present, or compiles them into a test temp dir.
func ResolveBinaries(t *testing.T, repoRoot string) Binaries {
	t.Helper()
	resolve := func(envKey, name, pkg string) string {
		if path := os.Getenv(envKey); path != "" {
			return path
		}
		candidate := filepath.Join(repoRoot, "bin", name)
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return candidate
		}
		out := filepath.Join(t.TempDir(), name)
		cmd := exec.Command("go", "build", "-o", out, pkg)
		cmd.Dir = repoRoot
		if combined, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s (%s): %v\n%s", name, pkg, err, combined)
		}
		return out
	}
	return Binaries{
		Haven:    resolve("SANDBOX_HAVEN_BIN", "haven", "./cmd/haven"),
		Havenctl: resolve("SANDBOX_HAVENCTL_BIN", "havenctl", "./cmd/havenctl"),
	}
}

// FreePort reserves and releases an ephemeral loopback TCP port.
func FreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate ephemeral port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

// TempDirInSHM creates a private temporary directory under /dev/shm when available
// (avoiding Btrfs subvolume dev-id mismatches for storage COW checks) and registers cleanup.
func TempDirInSHM(t *testing.T, prefix string) string {
	t.Helper()
	base := "/dev/shm"
	if info, err := os.Stat(base); err != nil || !info.IsDir() {
		return t.TempDir()
	}
	dir, err := os.MkdirTemp(base, prefix)
	if err != nil {
		return t.TempDir()
	}
	t.Cleanup(func() {
		_ = os.RemoveAll(dir)
	})
	return dir
}

// WriteSecretFile creates a mode-0600 file exclusively (O_EXCL) containing content.
func WriteSecretFile(t *testing.T, path, content string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("create secret file %s: %v", path, err)
	}
	_, writeErr := f.WriteString(content)
	closeErr := f.Close()
	if writeErr != nil || closeErr != nil {
		t.Fatalf("write secret file %s: %v; %v", path, writeErr, closeErr)
	}
}

// WriteJSONFile marshals v as JSON and writes it to path with mode.
func WriteJSONFile(t *testing.T, path string, v any, mode os.FileMode) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal JSON for %s: %v", path, err)
	}
	if err := os.WriteFile(path, raw, mode); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// CopyFile copies source to dest with O_EXCL and mode.
func CopyFile(t *testing.T, source, dest string, mode os.FileMode) {
	t.Helper()
	in, err := os.Open(source)
	if err != nil {
		t.Fatalf("open %s: %v", source, err)
	}
	defer func() {
		_ = in.Close()
	}()
	out, err := os.OpenFile(dest, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		t.Fatalf("create %s: %v", dest, err)
	}
	_, copyErr := io.Copy(out, in)
	closeErr := out.Close()
	if copyErr != nil || closeErr != nil {
		t.Fatalf("copy %s -> %s: %v; %v", source, dest, copyErr, closeErr)
	}
}

// MergeEnv overlays overrides onto base (KEY=VALUE entries).
func MergeEnv(base []string, overrides map[string]string) []string {
	out := make([]string, 0, len(base)+len(overrides))
	for _, entry := range base {
		k, _, ok := strings.Cut(entry, "=")
		if ok {
			if _, overridden := overrides[k]; overridden {
				continue
			}
		}
		out = append(out, entry)
	}
	for k, v := range overrides {
		out = append(out, k+"="+v)
	}
	return out
}
