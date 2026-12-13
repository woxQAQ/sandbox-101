package fake_test

import (
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/internal/egress/egresstest"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/host/hosttest"
	"github.com/woxQAQ/silo/test/fake"
	"github.com/woxQAQ/silo/types"
)

func TestFakeEgressContract(t *testing.T) {
	egresstest.RunPortalContract(t, func(*testing.T) egress.Portal {
		return fake.NewEgress()
	})
}

func TestFakeBackendContract(t *testing.T) {
	hosttest.RunBackendContract(t, func(t *testing.T) (host.Backend, host.Resource) {
		t.Helper()
		dir := t.TempDir()
		return fake.NewBackend(), host.Resource{
			VMID:     "vm-contract",
			Instance: "inst-contract",
			Dir:      dir,
			Disk:     filepath.Join(dir, "disk.img"),
			RunDir:   filepath.Join(dir, "run"),
			Config: host.Config{
				Image: "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
				Shape: types.Shape{
					VCPUs:     1,
					MemoryMiB: 256,
					DiskMiB:   1024,
				},
			},
			NetworkToken: "tok-contract",
			Slot:         1,
		}
	})
}
