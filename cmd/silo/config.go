package main

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"

	loader "github.com/woxQAQ/silo/internal/config"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/types"
)

// Daemon defines Silo daemon settings parsed from CLI flags, environment variables,
// and optional YAML/JSON/TOML configuration files.
type Daemon struct {
	Config                 string        `mapstructure:"config"`
	StateDir               string        `mapstructure:"state-dir"`
	DataDir                string        `mapstructure:"data-dir"`
	Socket                 string        `mapstructure:"socket"`
	Listen                 string        `mapstructure:"listen"`
	Init                   bool          `mapstructure:"init"`
	Mode                   string        `mapstructure:"mode"`
	AdminTokenFile         string        `mapstructure:"root-token-file"`
	TLSCert                string        `mapstructure:"tls-cert"`
	TLSKey                 string        `mapstructure:"tls-key"`
	EgressRootCA           string        `mapstructure:"egress-root-ca"`
	EgressIntermediateCert string        `mapstructure:"egress-intermediate-cert"`
	EgressIntermediateKey  string        `mapstructure:"egress-intermediate-key"`
	Backup                 string        `mapstructure:"backup"`
	LogLevel               string        `mapstructure:"log-level"`
	LogFormat              string        `mapstructure:"log-format"`
	CloudHypervisor        string        `mapstructure:"cloud-hypervisor"`
	BuildReceipt           string        `mapstructure:"build-receipt"`
	CgroupRoot             string        `mapstructure:"cgroup-root"`
	IOMax                  string        `mapstructure:"io-max"`
	VMMUID                 uint          `mapstructure:"vmm-uid"`
	VMMGID                 uint          `mapstructure:"vmm-gid"`
	MaxMemoryMiB           int64         `mapstructure:"max-memory-mib"`
	MaxVCPUs               int           `mapstructure:"max-vcpus"`
	StorageMarginBytes     int64         `mapstructure:"storage-margin-bytes"`
	MaxTTL                 time.Duration `mapstructure:"max-ttl"`
	PausedTTL              time.Duration `mapstructure:"paused-ttl"`
	MaxWarm                int           `mapstructure:"max-warm"`
	AuditMaxBytes          int64         `mapstructure:"audit-max-bytes"`
	AuditMaxArchives       int           `mapstructure:"audit-max-archives"`
	AuditMaxAge            time.Duration `mapstructure:"audit-max-age"`
	MaintenanceInterval    time.Duration `mapstructure:"maintenance-interval"`
	GCInterval             time.Duration `mapstructure:"gc-interval"`
	GCBatch                int           `mapstructure:"gc-batch"`

	WarmTargets []sandbox.WarmTarget `mapstructure:"warm-targets"`
}

func parseConfig(args []string) (Daemon, error) {
	flags, warmTargets := newDaemonFlagSet()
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
	if err := loader.Load(flags, "SILO", &result, decodeWarmTargets); err != nil {
		return result, err
	}
	if err := validateConfig(result); err != nil {
		return result, err
	}
	return result, nil
}

func newDaemonFlagSet() (*pflag.FlagSet, *[]string) {
	flags := pflag.NewFlagSet("silo", pflag.ContinueOnError)
	flags.SetInterspersed(false)
	// Bind repeated --warm-target flags to the same list as the file and environment.
	flags.SetNormalizeFunc(func(_ *pflag.FlagSet, name string) pflag.NormalizedName {
		if name == "warm-target" {
			name = "warm-targets"
		}
		return pflag.NormalizedName(name)
	})
	flags.String("config", "", "explicit configuration file")
	flags.String("state-dir", "/var/lib/silo", "single durable state directory (database, writer lock, credentials, audit)")
	flags.String("data-dir", "/var/lib/silo/data", "private data directory for images, VMs, snapshots, and goldens")
	flags.String("socket", "/run/silo/management.sock", "local administration socket")
	flags.String("listen", "127.0.0.1:7777", "business HTTP address")
	flags.Bool("init", false, "explicitly initialize an empty state directory")
	flags.String("mode", "serve", "serve, backup, restore-backup, doctor, export-egress-ca, rotate-egress-ca, or rotate-preview-key")
	flags.String("root-token-file", "", "business HTTP administrator bearer token file; this token creates the first tenant, while the local management socket authenticates by peer UID")
	flags.String("tls-cert", "", "HTTP TLS certificate")
	flags.String("tls-key", "", "HTTP TLS private key")
	flags.String("egress-root-ca", "", "optional operator-supplied egress MITM Root CA certificate PEM (requires intermediate cert and key)")
	flags.String("egress-intermediate-cert", "", "optional operator-supplied egress MITM node Intermediate CA certificate PEM")
	flags.String("egress-intermediate-key", "", "optional operator-supplied egress MITM node Intermediate CA private key PEM (mode 0600)")
	flags.String("backup", "", "offline backup input or output directory")
	flags.String("log-level", "info", "debug, info, warn, or error")
	flags.String("log-format", "text", "text or json logs on stderr")
	flags.String("cloud-hypervisor", "/usr/local/libexec/silo/cloud-hypervisor", "pinned Cloud Hypervisor binary")
	flags.String("build-receipt", "", "trusted CH build receipt (defaults to binary.json)")
	flags.String("cgroup-root", "/sys/fs/cgroup/silo", "delegated cgroup v2 root")
	flags.String("io-max", "", "explicit cgroup v2 io.max budget")
	flags.Uint("vmm-uid", 65534, "unprivileged VMM UID")
	flags.Uint("vmm-gid", 65534, "unprivileged VMM GID")
	flags.Int64("max-memory-mib", 0, "host memory reservation ceiling (0 selects 80 percent of RAM)")
	flags.Int("max-vcpus", 0, "host CPU reservation ceiling (0 selects logical CPU count)")
	flags.Int64("storage-margin-bytes", 256<<20, "free filesystem safety margin")
	flags.Duration("max-ttl", time.Hour, "maximum running sandbox lease")
	flags.Duration("paused-ttl", 24*time.Hour, "maximum paused sandbox lease")
	flags.Int("max-warm", 32, "per-snapshot warm pool ceiling")
	warmTargets := flags.StringSlice("warm-targets", nil, "warm pool targets as VCPUSxMEMORY_MIBxDISK_MIB/<IMAGE_DIGEST|TEMPLATE_ID>=COUNT (repeat --warm-target to append, --warm-target= to clear)")
	flags.Duration("maintenance-interval", time.Second, "binding, lease, gc and pool maintenance interval")
	flags.Duration("gc-interval", time.Minute, "background collection interval (0 disables)")
	flags.Int("gc-batch", 16, "maximum artifacts per collection pass")
	flags.Int64("audit-max-bytes", 0, "egress audit segment rotation bound in bytes (0 selects 16 MiB)")
	flags.Int("audit-max-archives", 0, "maximum rotated egress audit archives retained on disk (0 selects 16)")
	flags.Duration("audit-max-age", 0, "optional maximum age for rotated egress audit archives (0 disables age-based pruning)")
	return flags, warmTargets
}

func validateConfig(result Daemon) error {
	switch result.Mode {
	case "serve", "backup", "restore-backup", "doctor", "export-egress-ca", "rotate-egress-ca", "rotate-preview-key":
	default:
		return fmt.Errorf("unsupported --mode %s", result.Mode)
	}
	if result.StateDir == "" || result.DataDir == "" {
		return fmt.Errorf("state-dir and data-dir must be non-empty")
	}
	if !validResourceBounds(result) || !validMaintenanceBounds(result) {
		return fmt.Errorf("invalid resource or maintenance bounds")
	}
	if result.AuditMaxBytes < 0 || result.AuditMaxArchives < 0 || result.AuditMaxAge < 0 {
		return fmt.Errorf("invalid audit retention bounds")
	}
	if result.VMMUID == 0 || result.VMMGID == 0 || uint64(result.VMMUID) > 1<<32-1 || uint64(result.VMMGID) > 1<<32-1 {
		return fmt.Errorf("VMM UID/GID must be nonzero 32-bit IDs")
	}
	if (result.TLSCert == "") != (result.TLSKey == "") {
		return fmt.Errorf("TLS certificate and key must be provided together")
	}
	hasEgressPKI := result.EgressRootCA != "" || result.EgressIntermediateCert != "" || result.EgressIntermediateKey != ""
	if hasEgressPKI && (result.EgressRootCA == "" || result.EgressIntermediateCert == "" || result.EgressIntermediateKey == "") {
		return fmt.Errorf("egress-root-ca, egress-intermediate-cert, and egress-intermediate-key must be provided together")
	}
	return nil
}

func validResourceBounds(cfg Daemon) bool {
	if cfg.MaxMemoryMiB < 0 || cfg.MaxVCPUs < 0 || cfg.StorageMarginBytes < 0 {
		return false
	}
	return cfg.MaxTTL >= time.Second && cfg.PausedTTL >= time.Second && cfg.MaxWarm >= 1
}

func validMaintenanceBounds(cfg Daemon) bool {
	return cfg.MaintenanceInterval > 0 && cfg.GCInterval >= 0 && cfg.GCBatch >= 1 && cfg.GCBatch <= 1024
}

// The environment supplies one comma-separated string, repeated flags supply
// individual strings, and file objects use WarmTarget's mapstructure fields.
func decodeWarmTargets(_, to reflect.Type, data any) (any, error) {
	value, ok := data.(string)
	if !ok {
		return data, nil
	}
	switch to {
	case reflect.TypeFor[[]sandbox.WarmTarget]():
		if value == "" {
			return []string{}, nil
		}
		return strings.Split(value, ","), nil
	case reflect.TypeFor[types.Shape]():
		return parseWarmShape(value)
	case reflect.TypeFor[sandbox.WarmTarget]():
		key, count, ok := strings.Cut(value, "=")
		shapeText, targetRef, split := strings.Cut(key, "/")
		if !ok || !split || shapeText == "" || targetRef == "" || strings.Contains(targetRef, "/") {
			return nil, fmt.Errorf("warm target %q must be VCPUSxMEMORY_MIBxDISK_MIB/<IMAGE_DIGEST|TEMPLATE_ID>=COUNT", value)
		}
		shape, err := parseWarmShape(shapeText)
		if err != nil {
			return nil, fmt.Errorf("warm target %q: %w", value, err)
		}
		n, err := strconv.Atoi(count)
		if err != nil || n < 1 {
			return nil, fmt.Errorf("warm target %q requires a positive count", value)
		}
		wt := sandbox.WarmTarget{
			Shape:  shape,
			Target: n,
		}
		switch {
		case strings.HasPrefix(targetRef, "sha256:"):
			wt.Image = targetRef
		case strings.HasPrefix(targetRef, "tpl-"):
			wt.TemplateID = targetRef
		default:
			return nil, fmt.Errorf("warm target %q must reference an image digest or a tpl-* template", value)
		}
		return wt, nil
	}
	return data, nil
}

func parseWarmShape(raw string) (types.Shape, error) {
	parts := strings.Split(raw, "x")
	if len(parts) != 3 {
		return types.Shape{}, fmt.Errorf("shape %q must be VCPUSxMEMORY_MIBxDISK_MIB", raw)
	}
	vcpus, err := strconv.Atoi(parts[0])
	if err != nil || vcpus < 1 {
		return types.Shape{}, fmt.Errorf("shape %q requires positive vcpus", raw)
	}
	memMiB, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || memMiB < 1 {
		return types.Shape{}, fmt.Errorf("shape %q requires positive memory_mib", raw)
	}
	diskMiB, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || diskMiB < 1 {
		return types.Shape{}, fmt.Errorf("shape %q requires positive disk_mib", raw)
	}
	return types.Shape{
		VCPUs:     vcpus,
		MemoryMiB: memMiB,
		DiskMiB:   diskMiB,
	}, nil
}
