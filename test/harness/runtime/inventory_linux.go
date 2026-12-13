package runtime

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/host/ch"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/types"
)

// VMInventory observes persisted VM rows read-only and verifies live VMM state
// directly through the real Cloud Hypervisor host inspector.
type VMInventory struct {
	db       *sql.DB
	stateDir string
	backend  *ch.CloudHypervisor
}

// VMObservation captures verified runtime identity and direct-network state of a live VMM.
type VMObservation struct {
	ID                    string
	Instance              string
	PID                   int
	StartTime             uint64
	Verified              bool
	AgentReady            bool
	NetworkEnabled        bool
	NetworkActual         bool
	NetworkPolicyInstance string
}

// NewVMInventory opens a read-only SQLite observer over stateDir paired with backend.
func NewVMInventory(t *testing.T, stateDir string, backend *ch.CloudHypervisor) *VMInventory {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(stateDir, "silo.db")+"?mode=ro&_pragma=busy_timeout(1000)")
	if err != nil {
		t.Fatal(err)
	}
	return &VMInventory{
		db:       db,
		stateDir: stateDir,
		backend:  backend,
	}
}

// Close closes the read-only SQLite observer handle.
func (inv *VMInventory) Close() {
	_ = inv.db.Close()
}

// InspectVM queries SQLite and probes the real VMM process via CloudHypervisor.Inspect.
func (inv *VMInventory) InspectVM(ctx context.Context, id string) (VMObservation, error) {
	var (
		slot, vcpus      int
		memMiB, diskMiB  int64
		state, instance  string
		dir, imgDigest   string
		memPath, netMode string
		netPolicyBytes   []byte
	)
	if err := inv.db.QueryRowContext(
		ctx,
		`SELECT slot, state, instance, directory, image_digest, vcpus, memory_mib, disk_mib, memory_path, network_mode, network_policy FROM vms WHERE id=?`,
		id,
	).Scan(&slot, &state, &instance, &dir, &imgDigest, &vcpus, &memMiB, &diskMiB, &memPath, &netMode, &netPolicyBytes); err != nil {
		return VMObservation{}, err
	}
	rec := sandbox.VMRecord{
		ID:          id,
		Slot:        slot,
		State:       state,
		Instance:    instance,
		Directory:   dir,
		ImageDigest: imgDigest,
		Shape: types.Shape{
			VCPUs:     vcpus,
			MemoryMiB: memMiB,
			DiskMiB:   diskMiB,
		},
		MemoryPath:  memPath,
		NetworkMode: netMode,
	}
	resource := rec.Resource(inv.stateDir)
	obs, err := inv.backend.Inspect(ctx, resource)
	if err != nil || !obs.Alive {
		return VMObservation{}, fmt.Errorf("actual VM inspection: alive=%v: %w", obs.Alive, err)
	}
	vm := VMObservation{
		ID:            id,
		Instance:      resource.Instance,
		PID:           obs.PID,
		StartTime:     obs.StartTime,
		Verified:      state == "running",
		AgentReady:    state == "running",
		NetworkActual: obs.Network,
	}
	if netMode == types.PolicyModeDirect && len(netPolicyBytes) > 0 {
		var policy hosttypes.NetworkPolicy
		if err := json.Unmarshal(netPolicyBytes, &policy); err != nil {
			return vm, err
		}
		if err := inv.backend.VerifyNetworkPolicy(ctx, resource, &policy); err != nil {
			return vm, err
		}
		vm.NetworkPolicyInstance = vm.Instance
		vm.NetworkEnabled = true
	}
	return vm, nil
}

// AssertVerified fails t unless vmID is alive, running, and backed by a verified PID.
func (inv *VMInventory) AssertVerified(t *testing.T, ctx context.Context, vmID string) VMObservation {
	t.Helper()
	vm, err := inv.InspectVM(ctx, vmID)
	if err != nil || !vm.Verified || !vm.AgentReady || vm.PID <= 0 {
		t.Fatalf("VMM %s not verified/ready: %+v: %v", vmID, vm, err)
	}
	return vm
}

// AssertExited fails t if vmID is still observable as alive.
func (inv *VMInventory) AssertExited(t *testing.T, ctx context.Context, vmID string) {
	t.Helper()
	if vm, err := inv.InspectVM(ctx, vmID); err == nil {
		t.Fatalf("expected VMM %s to have exited, but still observed: %+v", vmID, vm)
	}
}

// WaitWarmVM polls for an unclaimed VM backed by the requested template.
func (inv *VMInventory) WaitWarmVM(t *testing.T, ctx context.Context, shape types.Shape, templateID string, timeout time.Duration) string {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		var warmID string
		err := inv.db.QueryRowContext(
			waitCtx,
			`SELECT id FROM vms WHERE purpose='warm' AND vcpus=? AND memory_mib=? AND disk_mib=?
			 AND backing_snapshot_id=(SELECT snapshot_id FROM templates WHERE id=?) AND state='running' AND sandbox_id='' LIMIT 1`,
			shape.VCPUs, shape.MemoryMiB, shape.DiskMiB, templateID,
		).Scan(&warmID)
		if err == nil {
			return warmID
		}
		if err != sql.ErrNoRows {
			t.Fatal(err)
		}
		select {
		case <-waitCtx.Done():
			t.Fatalf("warm target for %dx%dx%d/%s never published a ready VM: %v", shape.VCPUs, shape.MemoryMiB, shape.DiskMiB, templateID, waitCtx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// RecordProof snapshots procfs proof files and COW backing metadata into artifacts.
func (inv *VMInventory) RecordProof(t *testing.T, artifacts, stage string, vm VMObservation) {
	t.Helper()
	if artifacts == "" {
		return
	}
	data, err := json.MarshalIndent(vm, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	writeArtifact(t, artifacts, "vmm-"+stage+".json", data)
	for _, name := range []string{"status", "cgroup", "maps", "mountinfo", "ns/net", "ns/user"} {
		target := fmt.Sprintf("/proc/%d/%s", vm.PID, name)
		var out []byte
		if strings.HasPrefix(name, "ns/") {
			link, err := os.Readlink(target)
			if err != nil {
				t.Fatalf("read %s: %v", target, err)
			}
			out = []byte(link + "\n")
		} else {
			out, err = os.ReadFile(target)
			if err != nil {
				t.Fatalf("read %s: %v", target, err)
			}
		}
		writeArtifact(t, artifacts, "vmm-"+stage+"-"+strings.ReplaceAll(name, "/", "_")+".txt", out)
	}
	if stage == "warm" {
		matches, err := filepath.Glob(filepath.Join(inv.stateDir, "vms", vm.ID, "versions", "*", "restore", "memory-ranges"))
		if err != nil || len(matches) != 1 {
			t.Fatalf("locate warm COW backing under %s/vms/%s: %v (%v)", inv.stateDir, vm.ID, matches, err)
		}
		info, err := os.Stat(matches[0])
		if err != nil {
			t.Fatalf("stat warm COW backing: %v", err)
		}
		stat := info.Sys().(*syscall.Stat_t)
		writeArtifact(t, artifacts, "vmm-warm-backing-stat.txt", fmt.Appendf(nil,
			"device=%x:%x inode=%d size=%d mode=%v\n",
			unix.Major(stat.Dev), unix.Minor(stat.Dev), stat.Ino, stat.Size, info.Mode(),
		))
	}
}
