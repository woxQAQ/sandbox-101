package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/woxQAQ/silo/types"
)

func instanceDirs(t *testing.T) (*CloudHypervisorManager, DestroyTarget) {
	t.Helper()
	m := &CloudHypervisorManager{
		cfg: Config{
			RunDir:                  t.TempDir(),
			CgroupRoot:              t.TempDir(),
			GracefulShutdownTimeout: 50 * time.Millisecond,
		},
	}
	target := m.target("instance-1")
	for _, dir := range []string{target.CgroupPath, target.RunDir, filepath.Dir(target.NetNSPath)} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	return m, target
}

func putCgroupFiles(t *testing.T, path string, files map[string]string) {
	t.Helper()
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(path, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDestroyRequiresBothDrainSignals(t *testing.T) {
	for _, tc := range []struct {
		name   string
		procs  string
		events string
	}{
		{"remaining process", "42\n", "populated 0\n"},
		{"populated subtree", "", "populated 1\nfrozen 0\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, target := instanceDirs(t)
			putCgroupFiles(t, target.CgroupPath, map[string]string{
				"cgroup.kill":   "",
				"cgroup.procs":  tc.procs,
				"cgroup.events": tc.events,
			})
			ctx := t.Context()
			if tc.procs != "" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 50*time.Millisecond)
				defer cancel()
			}
			err := m.DestroyInstance(ctx, target)
			if !errors.Is(err, ErrReleaseBlocked) || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected blocked release at deadline, got %v", err)
			}
			kill, err := os.ReadFile(filepath.Join(target.CgroupPath, "cgroup.kill"))
			if err != nil || string(kill) != "1" {
				t.Fatalf("missing kill request or leaf removed: %q, %v", kill, err)
			}
			if _, err := os.Stat(target.RunDir); err != nil {
				t.Fatalf("run directory removed before drain: %v", err)
			}
		})
	}
}

func TestDestroyRejectsUnprovenDrain(t *testing.T) {
	for _, events := range []string{"", "frozen 0\n", "populated 00\n", "populated 0\npopulated 1\n"} {
		m, target := instanceDirs(t)
		files := map[string]string{
			"cgroup.kill":  "",
			"cgroup.procs": "",
		}
		if events != "" {
			files["cgroup.events"] = events
		}
		putCgroupFiles(t, target.CgroupPath, files)
		if err := m.DestroyInstance(t.Context(), target); err == nil {
			t.Fatalf("released with events %q", events)
		}
		if _, err := os.Stat(target.RunDir); err != nil {
			t.Fatalf("cleaned up with events %q: %v", events, err)
		}
	}
}

func TestDestroyConfinesInstancePaths(t *testing.T) {
	m, target := instanceDirs(t)
	other := m.target("instance-2")
	putCgroupFiles(t, target.CgroupPath, map[string]string{
		"cgroup.kill": "",
	})
	bad := target
	bad.RunDir = other.RunDir
	receipt := target
	receipt.Receipt = &InstanceReceipt{
		InstanceID: target.InstanceID,
		CgroupPath: target.CgroupPath,
		RunDir:     target.RunDir,
		NetNSPath:  other.NetNSPath,
	}
	for _, forged := range []DestroyTarget{bad, receipt, m.target("../instance-1")} {
		if err := m.DestroyInstance(t.Context(), forged); err == nil {
			t.Fatal("accepted forged target")
		}
	}
	if err := os.Symlink(other.RunDir, target.NetNSPath); err != nil {
		t.Fatal(err)
	}
	if err := m.DestroyInstance(t.Context(), target); err == nil {
		t.Fatal("accepted symlinked namespace")
	}
	data, err := os.ReadFile(filepath.Join(target.CgroupPath, "cgroup.kill"))
	if err != nil || len(data) != 0 {
		t.Fatalf("touched cgroup before validating paths: %q, %v", data, err)
	}
}

func TestDestroyRejectsSymlinkedRunParent(t *testing.T) {
	m, target := instanceDirs(t)
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(m.cfg.RunDir, alias); err != nil {
		t.Fatal(err)
	}
	m.cfg.RunDir = alias
	if err := os.Remove(target.CgroupPath); err != nil {
		t.Fatal(err)
	}
	if err := m.DestroyInstance(t.Context(), m.target(target.InstanceID)); err == nil {
		t.Fatal("followed symlinked run parent")
	}
	if _, err := os.Stat(target.RunDir); err != nil {
		t.Fatalf("removed redirected run tree: %v", err)
	}
}

func TestDestroyRetriesAfterDrain(t *testing.T) {
	m, target := instanceDirs(t)
	putCgroupFiles(t, target.CgroupPath, map[string]string{
		"cgroup.kill":   "",
		"cgroup.procs":  "",
		"cgroup.events": "populated 0\nfrozen 0\n",
	})
	if err := os.WriteFile(target.NetNSPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	// Ordinary files prevent rmdir, unlike kernel controls. A drained leaf
	// must still be retained for retry if physical removal fails.
	if err := m.DestroyInstance(t.Context(), target); err == nil {
		t.Fatal("reported release with a residual cgroup")
	}
	if _, err := os.Stat(target.RunDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("run cleanup did not precede rmdir: %v", err)
	}
	if err := os.RemoveAll(target.CgroupPath); err != nil {
		t.Fatal(err)
	}
	if err := m.DestroyInstance(t.Context(), target); err != nil {
		t.Fatalf("retry after removal: %v", err)
	}
}

func TestDestroyRejectsRedirectedKill(t *testing.T) {
	m, target := instanceDirs(t)
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(target.CgroupPath, "cgroup.kill")); err != nil {
		t.Fatal(err)
	}
	if err := m.DestroyInstance(t.Context(), target); err == nil {
		t.Fatal("accepted redirected cgroup.kill")
	}
	if data, err := os.ReadFile(outside); err != nil || len(data) != 0 {
		t.Fatalf("modified unrelated file: %q, %v", data, err)
	}
}

func TestDestroyAfterRebootOnlyCleansRunDir(t *testing.T) {
	m, target := instanceDirs(t)
	target.BootID = "00000000-0000-0000-0000-000000000000"
	putCgroupFiles(t, target.CgroupPath, map[string]string{
		"cgroup.kill": "",
	})
	if err := os.WriteFile(target.NetNSPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := m.DestroyInstance(t.Context(), target); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(target.RunDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("residual run directory: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(target.CgroupPath, "cgroup.kill")); err != nil || len(data) != 0 {
		t.Fatalf("touched current boot cgroup: %q, %v", data, err)
	}
}

func TestCreateOnlyRollsBackOwnedLeaf(t *testing.T) {
	m, target := instanceDirs(t)
	shape := types.Shape{
		VCPUs:     1,
		MemoryMiB: 256,
		DiskMiB:   1,
	}
	if _, err := m.createCgroup(target.CgroupPath, shape); !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected exclusive creation, got %v", err)
	}
	if err := os.Remove(target.CgroupPath); err != nil {
		t.Fatalf("existing leaf lost: %v", err)
	}
	// A plain directory has no controller files. Configuration must fail
	// without manufacturing controls or leaving a partially configured leaf.
	if _, err := m.createCgroup(target.CgroupPath, shape); err == nil {
		t.Fatal("accepted missing controllers")
	}
	if _, err := os.Stat(target.CgroupPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed creation leaked leaf: %v", err)
	}
}

func TestAdoptionRequiresExclusivePopulatedLeaf(t *testing.T) {
	_, target := instanceDirs(t)
	path := target.CgroupPath
	for _, tc := range []struct {
		procs  string
		events string
	}{
		{"42\n", "populated 0\n"},
		{"43\n", "populated 1\n"},
		{"42\n43\n", "populated 1\n"},
	} {
		putCgroupFiles(t, path, map[string]string{
			"cgroup.procs":  tc.procs,
			"cgroup.events": tc.events,
		})
		if err := verifyCgroup(path, 42); err == nil {
			t.Fatalf("adopted inconsistent cgroup: %+v", tc)
		}
	}
	putCgroupFiles(t, path, map[string]string{
		"cgroup.procs":  "42\n",
		"cgroup.events": "frozen 0\npopulated 1\n",
	})
	if err := verifyCgroup(path, 42); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(path, "child"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := verifyCgroup(path, 42); err == nil {
		t.Fatal("adopted a non-leaf cgroup")
	}
}
