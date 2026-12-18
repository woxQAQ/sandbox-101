package main

import (
	"os"
	"slices"
	"testing"
)

func TestProductionConfig(t *testing.T) {
	dir := t.TempDir()
	args := []string{
		"--control-socket",
		dir + "/ctl",
		"--key-dir",
		dir + "/keys",
		"--audit-log",
		dir + "/audit",
	}
	cfg, err := parseConfig(append(slices.Clone(args), "--socket-mode=0600"))
	if os.Getuid() == 0 || os.Geteuid() == 0 {
		if err == nil {
			t.Fatal("production CLI permitted root execution")
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AllowRoot || cfg.AllowLoopbackForTesting || cfg.SocketMode != 0o600 {
		t.Fatal("CLI weakened isolation or widened socket permissions")
	}
	for _, arg := range []string{
		"--allow-root",
		"--allow-loopback-for-testing",
		"--socket-mode=0666",
		"--socket-mode=0000",
		"--socket-mode=4600",
		"--socket-mode=700",
		"--control-socket=@abstract",
		"--key-dir=relative",
		"--audit-log=",
		"--audit-log=" + cfg.ControlSocketPath,
		"--log-level=unknown",
		"--log-format=bad",
		"extra",
	} {
		if _, err := parseConfig(append(slices.Clone(args), arg)); err == nil {
			t.Errorf("accepted %q", arg)
		}
	}
}
