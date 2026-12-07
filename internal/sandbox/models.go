// Package sandbox owns Silo's resource-centric control plane for sandboxes,
// VMs, snapshots, warm pool targets, builds, forks, and reconciliation.
package sandbox

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/netip"
	"path/filepath"
	"strings"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsutil"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/types"
)

// WarmTarget configures desired ready warm VM count for one (tenant, snapshot) pair.
type WarmTarget struct {
	TenantID   string `json:"tenant" yaml:"tenant" mapstructure:"tenant"`
	SnapshotID string `json:"snapshot" yaml:"snapshot" mapstructure:"snapshot"`
	Target     int    `json:"target" yaml:"target" mapstructure:"target"`
}

// SnapshotManifest records the immutable disk/RAM files, shape, image digest,
// and host compatibility of a published or sleep snapshot.
type SnapshotManifest struct {
	Format        int                        `json:"format"`
	ID            string                     `json:"id"`
	TenantID      string                     `json:"tenant_id"`
	Image         string                     `json:"image"`
	Shape         types.Shape                `json:"shape"`
	Compatibility string                     `json:"compatibility"`
	Directory     fsutil.FileIdentity        `json:"directory"`
	Files         map[string]string          `json:"files"`
	FileStats     map[string]fsutil.FileStat `json:"file_stats"`
	CreatedAt     time.Time                  `json:"created_at"`
}

// VMRecord is the decoded database representation of one physical VM.
type VMRecord struct {
	ID                string
	Slot              int
	TenantID          string
	SandboxID         string
	PoolSnapshotID    string
	Purpose           string
	State             string
	Generation        int64
	Instance          string
	Directory         string
	ImageDigest       string
	Shape             types.Shape
	HostBytes         int64
	HostMemoryMiB     int64
	HostVCPUs         int64
	BackingSnapshotID string
	MemoryPath        string
	MemoryDigest      string
	NetworkMode       string
	NetworkPolicy     *hosttypes.NetworkPolicy
	QuarantineReason  string
	CreatedAt         time.Time
}

// Resource builds the explicit host execution resource for vm under stateDir.
func (vm VMRecord) Resource(stateDir string) hosttypes.Resource {
	imageDir := filepath.Join(stateDir, "images", strings.TrimPrefix(vm.ImageDigest, "sha256:"))
	disk := filepath.Join(vm.Directory, "disks", "upper.raw")
	restoreDir := ""
	if vm.MemoryPath != "" {
		restoreDir = filepath.Dir(vm.MemoryPath)
		disk = filepath.Join(filepath.Dir(restoreDir), "disk.raw")
	}
	return hosttypes.Resource{
		VMID:         vm.ID,
		Instance:     vm.Instance,
		Dir:          vm.Directory,
		Disk:         disk,
		RunDir:       filepath.Join(vm.Directory, "runs", vm.Instance),
		RestoreDir:   restoreDir,
		ImageDir:     imageDir,
		NetworkToken: "net-" + strings.TrimPrefix(vm.ID, "vm-"),
		Slot:         vm.Slot,
		Config: hosttypes.Config{
			Image: vm.ImageDigest,
			Shape: vm.Shape,
		},
	}
}

// DirectNetworkPolicy validates and converts a public direct Policy into the
// host canonical IPv4 network policy.
func DirectNetworkPolicy(policy types.Policy) (*hosttypes.NetworkPolicy, error) {
	if policy.Mode != types.PolicyModeDirect || len(policy.AllowedHosts) != 0 {
		return nil, errs.InvalidInput("sandbox.direct_policy", "direct mode requires IPv4 CIDRs without hostname rules")
	}
	limit := policy.MaxConnections
	if limit == 0 {
		limit = 256
	}
	if limit < 1 || limit > 65535 || len(policy.AllowedCIDRs) > 256 {
		return nil, errs.InvalidInput("sandbox.direct_policy", "invalid direct connection budget")
	}
	seen := map[netip.Prefix]bool{}
	for _, raw := range policy.AllowedCIDRs {
		prefix, err := netip.ParsePrefix(raw)
		if err != nil || !prefix.Addr().Is4() || prefix != prefix.Masked() || prefix.String() != raw || seen[prefix] {
			return nil, errs.InvalidInput("sandbox.direct_policy", "direct mode requires unique canonical IPv4 CIDRs")
		}
		seen[prefix] = true
	}
	result := &hosttypes.NetworkPolicy{
		Version:        1,
		AllowedCIDRs:   append([]string(nil), policy.AllowedCIDRs...),
		MaxConnections: limit,
	}
	return result, hosttypes.ValidateNetworkPolicy(result)
}

func decodeVMRow(row dbgen.Vm) (VMRecord, error) {
	vm, err := vmRecordFromRow(row)
	if err != nil {
		return VMRecord{}, err
	}
	return vm, nil
}

// vmRecordFromRow populates structural VM columns even when optional JSON
// metadata (network_policy) is corrupted, returning any decode error alongside
// the usable record for teardown and quarantine inspection.
func vmRecordFromRow(row dbgen.Vm) (VMRecord, error) {
	createdAt, _ := time.Parse(time.RFC3339Nano, row.CreatedAt)
	var netPolicy *hosttypes.NetworkPolicy
	var decodeErr error
	if len(row.NetworkPolicy) > 0 {
		var p hosttypes.NetworkPolicy
		if err := json.Unmarshal(row.NetworkPolicy, &p); err != nil {
			decodeErr = fmt.Errorf("decode vm %s network policy: %w", row.ID, err)
		} else {
			netPolicy = &p
		}
	}
	return VMRecord{
		ID:             row.ID,
		Slot:           int(row.Slot),
		TenantID:       row.TenantID,
		SandboxID:      row.SandboxID,
		PoolSnapshotID: row.PoolSnapshotID,
		Purpose:        row.Purpose,
		State:          row.State,
		Generation:     row.Generation,
		Instance:       row.Instance,
		Directory:      row.Directory,
		ImageDigest:    row.ImageDigest,
		Shape: types.Shape{
			VCPUs:     int(row.Vcpus),
			MemoryMiB: row.MemoryMib,
			DiskMiB:   row.DiskMib,
		},
		HostBytes:         row.HostBytes,
		HostMemoryMiB:     row.HostMemoryMib,
		HostVCPUs:         row.HostVcpus,
		BackingSnapshotID: row.BackingSnapshotID,
		MemoryPath:        row.MemoryPath,
		MemoryDigest:      row.MemoryDigest,
		NetworkMode:       row.NetworkMode,
		NetworkPolicy:     netPolicy,
		QuarantineReason:  row.QuarantineReason,
		CreatedAt:         createdAt,
	}, decodeErr
}

func decodeSnapshotManifest(blob []byte) (SnapshotManifest, error) {
	var m SnapshotManifest
	if len(blob) == 0 {
		return m, fmt.Errorf("snapshot manifest absent")
	}
	if err := json.Unmarshal(blob, &m); err != nil {
		return m, fmt.Errorf("decode snapshot manifest: %w", err)
	}
	return m, nil
}

func newID(prefix string) string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		panic(err)
	}
	return prefix + hex.EncodeToString(raw[:])
}

func hashBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func validateShape(shape types.Shape) error {
	if shape.VCPUs < 1 || shape.VCPUs > 64 || shape.MemoryMiB < 64 || shape.MemoryMiB > 262144 || shape.DiskMiB < 16 || shape.DiskMiB > 1048576 {
		return errs.InvalidInput("sandbox.shape", "shape dimensions out of bounds")
	}
	return nil
}

func runtimeHostBytes(shape types.Shape) int64 {
	return (shape.DiskMiB << 20) + (64 << 20)
}

func runtimeHostMemoryMiB(shape types.Shape) int64 {
	return shape.MemoryMiB + 64
}

func snapshotStorageMiB(shape types.Shape) int64 {
	return shape.DiskMiB + shape.MemoryMiB
}

const maxSnapshotTTLSeconds = int64(10 * 365 * 24 * time.Hour / time.Second)

func validateSnapshotTTL(ttlSeconds int64) error {
	if ttlSeconds < 0 || ttlSeconds > maxSnapshotTTLSeconds {
		return errs.InvalidInput("sandbox.snapshot_ttl", "snapshot ttl_seconds must be nonnegative and within 10 years")
	}
	return nil
}

func snapshotExpiresAt(now time.Time, ttlSeconds int64) string {
	if ttlSeconds <= 0 {
		return ""
	}
	return now.UTC().Add(time.Duration(ttlSeconds) * time.Second).Format(time.RFC3339Nano)
}

func parseSnapshotExpiresAt(raw string) (time.Time, bool) {
	if raw == "" {
		return time.Time{}, false
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}, false
	}
	return parsed.UTC(), true
}

func isSnapshotExpired(snap dbgen.Snapshot, now time.Time) bool {
	expiresAt, ok := parseSnapshotExpiresAt(snap.ExpiresAt)
	return ok && !now.Before(expiresAt)
}

// mergedPublishedExpiresAt computes the expires_at value when publishing a
// paused sandbox's sleep snapshot. Because repeated Checkpoint calls on the
// same paused sandbox return the same snapshot ID (unlike running sandboxes,
// which capture a fresh snapshot per call), republishing an active checkpoint
// keeps the longer lifetime (never-expire > later deadline) so a shorter call
// cannot break an earlier caller's retention guarantee:
//   - existing permanent (or 24h) + new ttl=60s -> stays permanent (or 24h)
//   - existing 60s + new ttl=24h -> extends to 24h
//   - existing 60s + new ttl=0 -> upgrades to permanent
func mergedPublishedExpiresAt(existing dbgen.Snapshot, now time.Time, ttlSeconds int64) string {
	if existing.Published == 0 || isSnapshotExpired(existing, now) {
		return snapshotExpiresAt(now, ttlSeconds)
	}
	if ttlSeconds == 0 || existing.ExpiresAt == "" {
		return ""
	}
	candidate := now.UTC().Add(time.Duration(ttlSeconds) * time.Second)
	prev, ok := parseSnapshotExpiresAt(existing.ExpiresAt)
	if !ok || candidate.After(prev) {
		return candidate.Format(time.RFC3339Nano)
	}
	return existing.ExpiresAt
}
