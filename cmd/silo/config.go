package main

import (
	"cmp"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	vmm "github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/types"
)

// Default daemon intervals, graceful shutdown bounds, and remote registry pull
// concurrency/timeout safeguards.
const (
	DefaultEgressDialTimeout              = 5 * time.Second
	DefaultMaintenanceInterval            = 5 * time.Second
	DefaultShutdownTimeout                = 15 * time.Second
	DefaultMaxConcurrentPulls             = 4
	DefaultMaxConcurrentPullsPerNamespace = 2
	DefaultPullTimeout                    = 10 * time.Minute
	DefaultPullStallWindow                = 30 * time.Second
	DefaultPullStallMinBytes              = 64 << 10
)

// RegistryConfig defines host-side policy, authentication, concurrency quotas,
// and timeout/stall-guard bounds for remote OCI registry pulls. Leaving this
// block omitted preserves full backward compatibility with existing host
// configurations (CreateSandbox on-demand pull disabled by default).
type RegistryConfig struct {
	AllowCreatePull                bool          `json:"allow_create_pull,omitempty"`
	AllowedRegistries              []string      `json:"allowed_registries,omitempty"`
	AllowedPrivateRegistries       []string      `json:"allowed_private_registries,omitempty"`
	AllowedPrivateCIDRs            []string      `json:"allowed_private_cidrs,omitempty"`
	AllowInsecureHTTPRegistries    []string      `json:"allow_insecure_http_registries,omitempty"`
	AuthFile                       string        `json:"auth_file,omitempty"`
	MaxConcurrentPulls             int           `json:"max_concurrent_pulls,omitempty"`
	MaxConcurrentPullsPerNamespace int           `json:"max_concurrent_pulls_per_namespace,omitempty"`
	PullTimeout                    time.Duration `json:"pull_timeout,omitempty"`
	StallWindow                    time.Duration `json:"stall_window,omitempty"`
	StallMinBytes                  uint64        `json:"stall_min_bytes,omitempty"`
	MaxMetadataBytes               uint64        `json:"max_metadata_bytes,omitempty"`
	MaxCompressedPullBytes         uint64        `json:"max_compressed_pull_bytes,omitempty"`
}

// Validate checks host registry policy allowlists (registry host/prefix entries,
// private registry hostnames, CIDR prefixes, insecure HTTP allowlist entries),
// optional clean absolute AuthFile path, concurrency quotas (including
// MaxConcurrentPullsPerNamespace <= MaxConcurrentPulls), and non-negative pull
// and stall-guard timeouts.
func (r RegistryConfig) Validate() error {
	panic("unimplemented")
}

// DaemonConfig defines the startup configuration for the primary silo daemon
// loaded from a JSON configuration file for silo serve.
type DaemonConfig struct {
	ListenAddr            string            `json:"listen_addr"`
	AdminSocketPath       string            `json:"admin_socket_path"`
	AdminAllowedUIDs      []uint32          `json:"admin_allowed_uids,omitempty"`
	DataDir               string            `json:"data_dir"`
	RunDir                string            `json:"run_dir,omitempty"`
	EgressGID             uint32            `json:"egress_gid"`
	BuildReceiptPath      string            `json:"build_receipt_path,omitempty"`
	ConsoleMode           string            `json:"console_mode,omitempty"`
	StorePath             string            `json:"store_path"`
	EgressSocketPath      string            `json:"egress_socket_path"`
	EgressDialTimeout     time.Duration     `json:"egress_dial_timeout,omitempty"`
	HostArch              string            `json:"host_arch,omitempty"`
	CompatFingerprint     string            `json:"compat_fingerprint,omitempty"`
	TotalCapacity         types.Capacity    `json:"total_capacity"`
	CapabilityPublicKeys  map[string]string `json:"capability_public_keys"`
	VMMBinary             string            `json:"vmm_binary,omitempty"`
	VMMUID                uint32            `json:"vmm_uid"`
	VMMGID                uint32            `json:"vmm_gid"`
	CgroupRoot            string            `json:"cgroup_root"`
	UnpackUID             uint32            `json:"unpack_uid"`
	UnpackGID             uint32            `json:"unpack_gid"`
	MkfsExt4Binary        string            `json:"mkfs_ext4_binary,omitempty"`
	MaintenanceInterval   time.Duration     `json:"maintenance_interval,omitempty"`
	MonitorInterval       time.Duration     `json:"monitor_interval,omitempty"`
	AutoRenewThrottle     time.Duration     `json:"auto_renew_throttle,omitempty"`
	StandbyPreemptTimeout time.Duration     `json:"standby_preempt_timeout,omitempty"`
	ShutdownTimeout       time.Duration     `json:"shutdown_timeout,omitempty"`
	Registry              RegistryConfig    `json:"registry,omitempty"`
}

// LoadConfig parses silo serve --config <file>. Durations are in nanoseconds.
func LoadConfig(args []string) (DaemonConfig, error) {
	var c DaemonConfig
	usage := errors.New("usage: silo serve --config <file>")
	if len(args) == 0 || args[0] != "serve" {
		return c, usage
	}
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	path := flags.String("config", "", "JSON configuration file")
	if err := flags.Parse(args[1:]); err != nil {
		return c, errors.Join(usage, err)
	}
	if *path == "" || flags.NArg() != 0 {
		return c, usage
	}
	f, err := os.Open(*path)
	if err != nil {
		return c, err
	}
	defer func() {
		_ = f.Close()
	}()
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return DaemonConfig{}, fmt.Errorf("decode config: %w", err)
	}
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
		return DaemonConfig{}, errors.New("unexpected content after config")
	}
	c.HostArch = cmp.Or(c.HostArch, runtime.GOARCH)
	c.RunDir = cmp.Or(c.RunDir, filepath.Join(c.DataDir, "run"))
	c.VMMBinary = cmp.Or(c.VMMBinary, "/usr/bin/cloud-hypervisor")
	c.EgressDialTimeout = cmp.Or(c.EgressDialTimeout, DefaultEgressDialTimeout)
	c.MaintenanceInterval = cmp.Or(c.MaintenanceInterval, DefaultMaintenanceInterval)
	c.ShutdownTimeout = cmp.Or(c.ShutdownTimeout, DefaultShutdownTimeout)
	if err := c.Validate(); err != nil {
		return DaemonConfig{}, err
	}
	return c, nil
}

func (c DaemonConfig) runtimeConfig() vmm.Config {
	return vmm.Config{
		RunDir:                c.RunDir,
		EgressGID:             c.EgressGID,
		CgroupRoot:            c.CgroupRoot,
		CloudHypervisorBinary: c.VMMBinary,
		BuildReceiptPath:      c.BuildReceiptPath,
		VMMUID:                c.VMMUID,
		VMMGID:                c.VMMGID,
		ConsoleMode:           c.ConsoleMode,
	}
}

// Validate checks the configuration before any privileged host operations.
func (c DaemonConfig) Validate() error {
	if err := c.runtimeConfig().Validate(); err != nil {
		return err
	}
	if _, err := net.ResolveTCPAddr("tcp", c.ListenAddr); err != nil || c.ListenAddr == "" {
		return errors.New("invalid listen_addr")
	}
	for _, p := range []string{c.DataDir, c.StorePath, c.AdminSocketPath, c.EgressSocketPath} {
		if !filepath.IsAbs(p) || p == "/" || filepath.Clean(p) != p || strings.ContainsRune(p, 0) {
			return fmt.Errorf("invalid daemon path %q", p)
		}
	}
	if c.AdminSocketPath == c.EgressSocketPath || max(len(c.AdminSocketPath), len(c.EgressSocketPath)) >= len(syscall.RawSockaddrUnix{}.Path) {
		return errors.New("invalid Unix socket paths")
	}
	if c.RunDir == c.DataDir {
		return errors.New("run_dir must be a dedicated instance directory")
	}
	for _, id := range []uint32{c.UnpackUID, c.UnpackGID, c.EgressGID} {
		if id == 0 || id == math.MaxUint32 {
			return errors.New("non-root unpack and egress identities required")
		}
	}
	if c.TotalCapacity.VCPUs == 0 || c.TotalCapacity.MemoryMiB == 0 || c.TotalCapacity.DiskBytes == 0 {
		return errors.New("total_capacity must be positive in every dimension")
	}
	if min(c.EgressDialTimeout, c.MaintenanceInterval, c.MonitorInterval, c.AutoRenewThrottle, c.StandbyPreemptTimeout, c.ShutdownTimeout) < 0 {
		return errors.New("negative daemon duration")
	}
	_, err := c.publicKeys()
	return err
}

func (c DaemonConfig) publicKeys() (map[string]ed25519.PublicKey, error) {
	if len(c.CapabilityPublicKeys) == 0 {
		return nil, errors.New("missing capability_public_keys")
	}
	keys := make(map[string]ed25519.PublicKey, len(c.CapabilityPublicKeys))
	for id, encoded := range c.CapabilityPublicKeys {
		key, err := base64.StdEncoding.Strict().DecodeString(encoded)
		if strings.TrimSpace(id) == "" || err != nil || len(key) != ed25519.PublicKeySize || strings.ContainsAny(encoded, "\r\n") {
			return nil, errors.New("expected key ID and standard base64 Ed25519 public key")
		}
		keys[id] = key
	}
	return keys, nil
}
