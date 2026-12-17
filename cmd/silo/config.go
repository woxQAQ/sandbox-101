package main

import (
	"time"

	"github.com/woxQAQ/silo/types"
)

// Default daemon intervals and graceful shutdown bounds.
const (
	DefaultEgressDialTimeout   = 5 * time.Second
	DefaultMaintenanceInterval = 5 * time.Second
	DefaultShutdownTimeout     = 15 * time.Second
)

// DaemonConfig defines the startup configuration for the primary silo daemon
// loaded from a JSON configuration file and/or command-line flags.
type DaemonConfig struct {
	ListenAddr            string            `json:"listen_addr"`
	AdminSocketPath       string            `json:"admin_socket_path"`
	AdminAllowedUIDs      []uint32          `json:"admin_allowed_uids,omitempty"`
	DataDir               string            `json:"data_dir"`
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
}

// LoadConfig parses `silo serve` flags and an optional --config file into a
// validated DaemonConfig.
func LoadConfig(args []string) (DaemonConfig, error) {
	panic("unimplemented")
}

// Validate checks required paths, non-zero unprivileged UIDs/GIDs, capacity
// ceilings, and trusted capability public keys.
func (c DaemonConfig) Validate() error {
	panic("unimplemented")
}
