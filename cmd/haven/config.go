package main

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"

	loader "github.com/woxQAQ/haven/internal/config"
	"github.com/woxQAQ/haven/internal/supply"
)

// Daemon defines Haven daemon settings parsed from CLI flags, environment variables,
// and optional YAML/JSON/TOML configuration files.
type Daemon struct {
	Config              string        `mapstructure:"config"`
	StateDir            string        `mapstructure:"state-dir"`
	Socket              string        `mapstructure:"socket"`
	Listen              string        `mapstructure:"listen"`
	Init                bool          `mapstructure:"init"`
	Mode                string        `mapstructure:"mode"`
	AdminTokenFile      string        `mapstructure:"root-token-file"`
	TLSCert             string        `mapstructure:"tls-cert"`
	TLSKey              string        `mapstructure:"tls-key"`
	Backup              string        `mapstructure:"backup"`
	RecoveryNote        string        `mapstructure:"recovery-note"`
	LogLevel            string        `mapstructure:"log-level"`
	LogFormat           string        `mapstructure:"log-format"`
	CloudHypervisor     string        `mapstructure:"cloud-hypervisor"`
	BuildReceipt        string        `mapstructure:"build-receipt"`
	CgroupRoot          string        `mapstructure:"cgroup-root"`
	HostPolicy          string        `mapstructure:"host-policy"`
	IOMax               string        `mapstructure:"io-max"`
	VMMUID              uint          `mapstructure:"vmm-uid"`
	VMMGID              uint          `mapstructure:"vmm-gid"`
	MaxMemoryMiB        int64         `mapstructure:"max-memory-mib"`
	MaxVCPUs            int           `mapstructure:"max-vcpus"`
	StorageMarginBytes  int64         `mapstructure:"storage-margin-bytes"`
	MaxTTL              time.Duration `mapstructure:"max-ttl"`
	PausedTTL           time.Duration `mapstructure:"paused-ttl"`
	MaxWarm             int           `mapstructure:"max-warm"`
	AuditMaxBytes       int64         `mapstructure:"audit-max-bytes"`
	MaintenanceInterval time.Duration `mapstructure:"maintenance-interval"`
	GCInterval          time.Duration `mapstructure:"gc-interval"`
	GCBatch             int           `mapstructure:"gc-batch"`

	WarmTargets []supply.WarmTarget `mapstructure:"warm-targets"`
}

func parseConfig(args []string) (Daemon, error) {
	flags := pflag.NewFlagSet("haven", pflag.ContinueOnError)
	flags.SetInterspersed(false)
	// Bind repeated --warm-target flags to the same list as the file and environment.
	flags.SetNormalizeFunc(func(_ *pflag.FlagSet, name string) pflag.NormalizedName {
		if name == "warm-target" {
			name = "warm-targets"
		}
		return pflag.NormalizedName(name)
	})
	flags.String("config", "", "explicit configuration file")
	flags.String("state-dir", "/var/lib/haven", "single durable state directory")
	flags.String("socket", "/run/haven/management.sock", "local administration socket")
	flags.String("listen", "127.0.0.1:7777", "business HTTP address")
	flags.Bool("init", false, "explicitly initialize an empty state directory")
	flags.String("mode", "serve", "serve, backup, restore-backup, recover, or doctor")
	flags.String("root-token-file", "", "business HTTP administrator bearer token file; this token creates the first tenant, while the local management socket authenticates by peer UID")
	flags.String("tls-cert", "", "HTTP TLS certificate")
	flags.String("tls-key", "", "HTTP TLS private key")
	flags.String("backup", "", "offline backup input or output directory")
	flags.String("recovery-note", "", "explicit metadata recovery review note")
	flags.String("log-level", "info", "debug, info, warn, or error")
	flags.String("log-format", "text", "text or json logs on stderr")
	flags.String("cloud-hypervisor", "/usr/local/libexec/sandbox/cloud-hypervisor", "pinned Cloud Hypervisor binary")
	flags.String("build-receipt", "", "trusted CH build receipt (defaults to binary.json)")
	flags.String("cgroup-root", "/sys/fs/cgroup/haven", "delegated cgroup v2 root")
	flags.String("host-policy", "/etc/haven/host-policy.json", "host resource policy receipt")
	flags.String("io-max", "", "explicit cgroup v2 io.max budget")
	flags.Uint("vmm-uid", 65534, "unprivileged VMM UID")
	flags.Uint("vmm-gid", 65534, "unprivileged VMM GID")
	flags.Int64("max-memory-mib", 0, "host memory reservation ceiling (0 selects 80 percent of RAM)")
	flags.Int("max-vcpus", 0, "host CPU reservation ceiling (0 selects logical CPU count)")
	flags.Int64("storage-margin-bytes", 256<<20, "free filesystem safety margin")
	flags.Duration("max-ttl", time.Hour, "maximum running sandbox lease")
	flags.Duration("paused-ttl", 24*time.Hour, "maximum paused sandbox lease")
	flags.Int("max-warm", 32, "per-snapshot warm pool ceiling")
	warmTargets := flags.StringSlice("warm-targets", nil, "warm pool targets as TENANT/SNAPSHOT=COUNT (repeat --warm-target to append, --warm-target= to clear)")
	flags.Duration("maintenance-interval", time.Second, "workflow, binding, lease and pool maintenance interval")
	flags.Duration("gc-interval", time.Minute, "background collection interval (0 disables)")
	flags.Int("gc-batch", 16, "maximum artifacts per collection pass")
	flags.Int64("audit-max-bytes", 0, "egress audit segment rotation bound in bytes (0 selects 16 MiB)")
	var result Daemon
	if err := flags.ParseAll(args, func(flag *pflag.Flag, value string) error {
		if flag.Name == "warm-targets" && value == "" {
			*warmTargets = nil
		}
		return flags.Set(flag.Name, value)
	}); err != nil {
		return result, err
	}
	if flags.NArg() != 0 {
		return result, fmt.Errorf("unexpected positional arguments")
	}
	if err := loader.Load(flags, "HAVEN", &result, decodeWarmTargets); err != nil {
		return result, err
	}
	if result.Mode != "serve" && result.Mode != "backup" && result.Mode != "restore-backup" && result.Mode != "recover" && result.Mode != "doctor" {
		return result, fmt.Errorf("unsupported --mode %s", result.Mode)
	}
	if result.MaxMemoryMiB < 0 || result.MaxVCPUs < 0 || result.StorageMarginBytes < 0 || result.MaxTTL < time.Second || result.PausedTTL < time.Second || result.MaxWarm < 1 || result.MaintenanceInterval <= 0 || result.GCInterval < 0 || result.GCBatch < 1 || result.GCBatch > 1024 || result.AuditMaxBytes < 0 {
		return result, fmt.Errorf("invalid resource or maintenance bounds")
	}
	if result.VMMUID == 0 || result.VMMGID == 0 || uint64(result.VMMUID) > 1<<32-1 || uint64(result.VMMGID) > 1<<32-1 {
		return result, fmt.Errorf("VMM UID/GID must be nonzero 32-bit IDs")
	}
	if (result.TLSCert == "") != (result.TLSKey == "") {
		return result, fmt.Errorf("TLS certificate and key must be provided together")
	}
	return result, nil
}

// The environment supplies one comma-separated string, repeated flags supply
// individual strings, and file objects use WarmTarget's mapstructure fields.
func decodeWarmTargets(_, to reflect.Type, data any) (any, error) {
	value, ok := data.(string)
	if !ok {
		return data, nil
	}
	switch to {
	case reflect.TypeFor[[]supply.WarmTarget]():
		if value == "" {
			return []string{}, nil
		}
		return strings.Split(value, ","), nil
	case reflect.TypeFor[supply.WarmTarget]():
		key, count, ok := strings.Cut(value, "=")
		tenant, snapshot, split := strings.Cut(key, "/")
		if !ok || !split || tenant == "" || snapshot == "" || strings.Contains(snapshot, "/") {
			return nil, fmt.Errorf("warm target %q must be TENANT/SNAPSHOT=COUNT", value)
		}
		n, err := strconv.Atoi(count)
		if err != nil || n < 1 {
			return nil, fmt.Errorf("warm target %q requires a positive count", value)
		}
		return supply.WarmTarget{
			TenantID:   tenant,
			SnapshotID: snapshot,
			Target:     n,
		}, nil
	}
	return data, nil
}
