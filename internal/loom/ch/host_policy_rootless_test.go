//go:build linux && host_policy

package ch

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const rootlessChildEnv = "SANDBOX_HOST_POLICY_CHILD"

func rootlessRun(t *testing.T, mode string) bool {
	t.Helper()
	if child := os.Getenv(rootlessChildEnv); child != "" {
		if child != mode {
			t.Skip("another host policy subprocess")
		}
		rootlessRequireNamespaces(t)
		return true
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	env := os.Environ()
	for _, ns := range []string{
		"user",
		"net",
		"mnt",
	} {
		id, err := os.Readlink("/proc/self/ns/" + ns)
		if err != nil {
			t.Fatal(err)
		}
		env = append(env, "SANDBOX_HOST_POLICY_PARENT_"+strings.ToUpper(ns)+"="+id)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	cmd := exec.CommandContext(
		ctx,
		"unshare",
		"--user",
		"--map-root-user",
		"--net",
		"--mount",
		"--pid",
		"--fork",
		"--kill-child=KILL",
		"--mount-proc",
		"--propagation",
		"private",
		"--",
		exe,
		"-test.run=^"+t.Name()+"$",
		"-test.v",
		"-test.timeout=65s",
	)
	cmd.Env = append(env, rootlessChildEnv+"="+mode, "GOMAXPROCS=2")
	out, err := cmd.CombinedOutput()
	t.Logf("private namespace kernel integration:\n%s", out)
	if err != nil {
		t.Fatalf("real kernel %s integration failed: %v (context: %v)", mode, err, ctx.Err())
	}
	return false
}

func rootlessRequireNamespaces(t *testing.T) {
	t.Helper()
	for _, ns := range []string{
		"user",
		"net",
		"mnt",
	} {
		parent := os.Getenv("SANDBOX_HOST_POLICY_PARENT_" + strings.ToUpper(ns))
		current, err := os.Readlink("/proc/self/ns/" + ns)
		if err != nil || parent == "" || current == parent {
			t.Fatalf(
				"refusing kernel allocation without a new %s namespace: parent=%q current=%q error=%v",
				ns,
				parent,
				current,
				err,
			)
		}
	}
}

func rootlessWrite(t *testing.T, path, value string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := f.WriteString(value)
	closeErr := f.Close()
	if writeErr != nil || closeErr != nil {
		t.Fatalf("write %s: %v; close: %v", path, writeErr, closeErr)
	}
}

func rootlessRead(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(data))
}

func rootlessArtifact(t *testing.T, name string, data []byte) {
	t.Helper()
	dir := os.Getenv("SANDBOX_HOST_POLICY_ARTIFACTS")
	if dir == "" {
		return
	}
	if !filepath.IsAbs(dir) {
		t.Fatal("host policy artifact directory must be absolute")
	}
	if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
		t.Fatal(err)
	}
}
