package main

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"

	loader "github.com/woxQAQ/haven/common/config"
	"github.com/woxQAQ/haven/config"
)

func parseConfig(args []string) (config.Daemon, error) {
	flags := pflag.NewFlagSet("haven", pflag.ContinueOnError)
	flags.SetInterspersed(false)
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
	flags.StringSlice("warm-target", nil, "warm pool target as TENANT/SNAPSHOT=COUNT (repeatable)")
	flags.Duration("maintenance-interval", time.Second, "workflow, binding, lease and pool maintenance interval")
	flags.Duration("gc-interval", time.Minute, "background collection interval (0 disables)")
	flags.Int("gc-batch", 16, "maximum artifacts per collection pass")
	var result config.Daemon
	if err := flags.Parse(args); err != nil {
		return result, err
	}
	if flags.NArg() != 0 {
		return result, fmt.Errorf("unexpected positional arguments")
	}
	if err := loader.Load(flags, "HAVEN", &result); err != nil {
		return result, err
	}
	configured, err := flags.GetStringSlice("warm-target")
	if err != nil {
		return result, err
	}
	if len(configured) > 0 {
		result.WarmTargets, err = parseWarmTargets(configured)
		if err != nil {
			return result, err
		}
	}
	if result.Mode != "serve" && result.Mode != "backup" && result.Mode != "restore-backup" && result.Mode != "recover" && result.Mode != "doctor" {
		return result, fmt.Errorf("unsupported --mode %s", result.Mode)
	}
	if result.MaxMemoryMiB < 0 || result.MaxVCPUs < 0 || result.StorageMarginBytes < 0 || result.MaxTTL < time.Second || result.PausedTTL < time.Second || result.MaxWarm < 1 || result.MaintenanceInterval <= 0 || result.GCInterval < 0 || result.GCBatch < 1 || result.GCBatch > 1024 {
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

// parseWarmTargets reads repeatable deployment warm targets of the form
// TENANT/SNAPSHOT=COUNT.
func parseWarmTargets(values []string) ([]config.WarmTarget, error) {
	out := make([]config.WarmTarget, 0, len(values))
	for _, value := range values {
		key, count, ok := strings.Cut(value, "=")
		tenant, snapshot, split := strings.Cut(key, "/")
		if !ok || !split || tenant == "" || snapshot == "" {
			return nil, fmt.Errorf("warm target %q must be TENANT/SNAPSHOT=COUNT", value)
		}
		target, err := strconv.Atoi(count)
		if err != nil || target < 1 {
			return nil, fmt.Errorf("warm target %q requires a positive count", value)
		}
		out = append(out, config.WarmTarget{Tenant: tenant, Snapshot: snapshot, Target: target})
	}
	return out, nil
}
