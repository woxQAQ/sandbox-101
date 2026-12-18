package storage

import (
	"errors"
	"net"
	"os"
	"runtime"
	"testing"
)

func TestUnpackIsolation(t *testing.T) {
	if os.Getenv("CHECK_UNPACK_ISOLATION") == "1" {
		runtime.LockOSThread()
		interfaces, err := net.Interfaces()
		checkImport(t, err)
		if len(interfaces) != 1 || interfaces[0].Flags&net.FlagLoopback == 0 || interfaces[0].Flags&net.FlagUp != 0 {
			t.Fatal("worker inherited active network interfaces")
		}
		if os.Geteuid() == 0 || os.Getegid() == 0 {
			t.Fatal("worker retained root identity")
		}
		// Establish that DAC alone permits this read before applying Landlock.
		_, err = os.ReadFile("/etc/hosts")
		checkImport(t, err)
		checkImport(t, confine(ImageSourceLayout))
		if _, err = os.ReadFile("/etc/hosts"); !errors.Is(err, os.ErrPermission) {
			t.Fatalf("host read was not confined: %v", err)
		}
		checkImport(t, os.WriteFile("output", []byte("ok"), 0o600))
		return
	}
	if os.Geteuid() != 0 {
		t.Skip("needs a mapped root user and network namespace privileges")
	}
	var c UnpackConfig
	checkImport(t, c.defaults())
	scratch, err := os.Open(importTempDir(t))
	checkImport(t, err)
	defer func() {
		_ = scratch.Close()
	}()
	checkImport(t, scratch.Chown(int(*c.UID), int(*c.GID)))
	input, err := os.Open(importTempDir(t))
	checkImport(t, err)
	defer func() {
		_ = input.Close()
	}()
	cmd := c.command(t.Context(), scratch, input)
	cmd.Args[1] = "-test.run=^TestUnpackIsolation$"
	cmd.Env = append(cmd.Env, "CHECK_UNPACK_ISOLATION=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("worker isolation: %v: %s", err, out)
	}
}
