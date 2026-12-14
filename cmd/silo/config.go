package main

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/go-viper/mapstructure/v2"
	"github.com/spf13/pflag"

	"github.com/woxQAQ/silo/internal/cli"
	loader "github.com/woxQAQ/silo/internal/config"
	"github.com/woxQAQ/silo/internal/e2b"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/types"
)

// CommonConfig holds settings shared by every silo subcommand.
type CommonConfig struct {
	Config    string `mapstructure:"config"`
	StateDir  string `mapstructure:"state-dir"`
	DataDir   string `mapstructure:"data-dir"`
	LogLevel  string `mapstructure:"log-level"`
	LogFormat string `mapstructure:"log-format"`
}

// HostVMMConfig holds host hypervisor, cgroup, and VMM identity settings shared
// by serve and doctor.
type HostVMMConfig struct {
	CloudHypervisor string `mapstructure:"cloud-hypervisor"`
	BuildReceipt    string `mapstructure:"build-receipt"`
	CgroupRoot      string `mapstructure:"cgroup-root"`
	IOMax           string `mapstructure:"io-max"`
	VMMUID          uint   `mapstructure:"vmm-uid"`
	VMMGID          uint   `mapstructure:"vmm-gid"`
}

// EgressPKIConfig holds optional operator-supplied egress MITM PKI paths shared
// by serve and egress-ca commands.
type EgressPKIConfig struct {
	EgressRootCA           string `mapstructure:"egress-root-ca"`
	EgressIntermediateCert string `mapstructure:"egress-intermediate-cert"`
	EgressIntermediateKey  string `mapstructure:"egress-intermediate-key"`
}

// ServeConfig defines full daemon settings for `silo serve`.
type ServeConfig struct {
	CommonConfig    `mapstructure:",squash"`
	HostVMMConfig   `mapstructure:",squash"`
	EgressPKIConfig `mapstructure:",squash"`

	Socket              string               `mapstructure:"socket"`
	Listen              string               `mapstructure:"listen"`
	Init                bool                 `mapstructure:"init"`
	AdminTokenFile      string               `mapstructure:"root-token-file"`
	TLSCert             string               `mapstructure:"tls-cert"`
	TLSKey              string               `mapstructure:"tls-key"`
	MaxMemoryMiB        int64                `mapstructure:"max-memory-mib"`
	MaxVCPUs            int                  `mapstructure:"max-vcpus"`
	StorageMarginBytes  int64                `mapstructure:"storage-margin-bytes"`
	MaxTTL              time.Duration        `mapstructure:"max-ttl"`
	PausedTTL           time.Duration        `mapstructure:"paused-ttl"`
	MaxWarm             int                  `mapstructure:"max-warm"`
	AuditMaxBytes       int64                `mapstructure:"audit-max-bytes"`
	AuditMaxArchives    int                  `mapstructure:"audit-max-archives"`
	AuditMaxAge         time.Duration        `mapstructure:"audit-max-age"`
	MaintenanceInterval time.Duration        `mapstructure:"maintenance-interval"`
	GCInterval          time.Duration        `mapstructure:"gc-interval"`
	GCBatch             int                  `mapstructure:"gc-batch"`
	WarmTargets         []sandbox.WarmTarget `mapstructure:"warm-targets"`

	E2BListen              string                `mapstructure:"e2b-listen"`
	E2BDomain              string                `mapstructure:"e2b-domain"`
	E2BAllowImageRefs      bool                  `mapstructure:"e2b-allow-image-refs"`
	E2BAllowPublicPorts    bool                  `mapstructure:"e2b-allow-public-ports"`
	E2BDefaultShape        types.Shape           `mapstructure:"e2b-default-shape"`
	E2BDefaultPolicy       string                `mapstructure:"e2b-default-policy"`
	E2BDefaultAllowedHosts []string              `mapstructure:"e2b-default-allowed-hosts"`
	E2BTemplates           []e2b.TemplateMapping `mapstructure:"e2b-templates"`
}

// DoctorConfig defines settings for `silo doctor`.
type DoctorConfig struct {
	CommonConfig  `mapstructure:",squash"`
	HostVMMConfig `mapstructure:",squash"`
}

// EgressCAConfig defines settings for `silo egress-ca` subcommands.
type EgressCAConfig struct {
	CommonConfig    `mapstructure:",squash"`
	EgressPKIConfig `mapstructure:",squash"`
}

func registerCommonFlags(fs *pflag.FlagSet) {
	fs.String("config", "", "explicit configuration file")
	fs.String("state-dir", "/var/lib/silo", "single durable state directory (database, writer lock, credentials, audit)")
	fs.String("data-dir", "/var/lib/silo/data", "private data directory for images, VMs, and snapshots")
	fs.String("log-level", "info", "debug, info, warn, or error")
	fs.String("log-format", "text", "text or json logs on stderr")
}

func registerHostVMMFlags(fs *pflag.FlagSet) {
	fs.String("cloud-hypervisor", "/usr/local/libexec/silo/cloud-hypervisor", "pinned Cloud Hypervisor binary")
	fs.String("build-receipt", "", "trusted CH build receipt (defaults to binary.json)")
	fs.String("cgroup-root", "/sys/fs/cgroup/silo", "delegated cgroup v2 root")
	fs.String("io-max", "", "explicit cgroup v2 io.max budget")
	fs.Uint("vmm-uid", 65534, "unprivileged VMM UID")
	fs.Uint("vmm-gid", 65534, "unprivileged VMM GID")
}

func registerEgressPKIFlags(fs *pflag.FlagSet) {
	fs.String("egress-root-ca", "", "optional operator-supplied egress MITM Root CA certificate PEM (requires intermediate cert and key)")
	fs.String("egress-intermediate-cert", "", "optional operator-supplied egress MITM node Intermediate CA certificate PEM")
	fs.String("egress-intermediate-key", "", "optional operator-supplied egress MITM node Intermediate CA private key PEM (mode 0600)")
}

func registerServeFlags(fs *pflag.FlagSet) {
	fs.String("socket", "/run/silo/management.sock", "local administration socket")
	fs.String("listen", "127.0.0.1:7777", "business HTTP address")
	fs.Bool("init", false, "explicitly initialize an empty state directory")
	fs.String("root-token-file", "", "business HTTP administrator bearer token file; this token creates the first tenant, while the local management socket authenticates by peer UID")
	fs.String("tls-cert", "", "HTTP TLS certificate")
	fs.String("tls-key", "", "HTTP TLS private key")
	registerEgressPKIFlags(fs)
	registerHostVMMFlags(fs)
	fs.Int64("max-memory-mib", 0, "host memory reservation ceiling (0 selects 80 percent of RAM)")
	fs.Int("max-vcpus", 0, "host CPU reservation ceiling (0 selects logical CPU count)")
	fs.Int64("storage-margin-bytes", 256<<20, "free filesystem safety margin")
	fs.Duration("max-ttl", time.Hour, "maximum running sandbox lease")
	fs.Duration("paused-ttl", 24*time.Hour, "maximum paused sandbox lease")
	fs.Int("max-warm", 32, "per-snapshot warm pool ceiling")
	fs.StringSlice("warm-targets", nil, "warm pool targets as VCPUSxMEMORY_MIBxDISK_MIB/<IMAGE_DIGEST|TEMPLATE_ID>=COUNT (repeat --warm-target to append, --warm-target= to clear)")
	fs.Duration("maintenance-interval", time.Second, "binding, lease, gc and pool maintenance interval")
	fs.Duration("gc-interval", time.Minute, "background collection interval (0 disables)")
	fs.Int("gc-batch", 16, "maximum artifacts per collection pass")
	fs.Int64("audit-max-bytes", 0, "egress audit segment rotation bound in bytes (0 selects 16 MiB)")
	fs.Int("audit-max-archives", 0, "maximum rotated egress audit archives retained on disk (0 selects 16)")
	fs.Duration("audit-max-age", 0, "optional maximum age for rotated egress audit archives (0 disables age-based pruning)")
	fs.String("e2b-listen", "", "optional E2B protocol adapter HTTP address (disabled when empty)")
	fs.String("e2b-domain", "", "optional base domain for E2B subdomain routing (<port>-<sandboxID>.<domain>)")
	fs.Bool("e2b-allow-image-refs", false, "allow E2B templateID to resolve directly as an OCI image reference with e2b-default-shape")
	fs.Bool("e2b-allow-public-ports", false, "allow unauthenticated access to non-envd E2B sandbox user ports via get_host(port)")
	fs.String("e2b-default-shape", "2x1024x2048", "default E2B sandbox shape as VCPUSxMEMORY_MIBxDISK_MIB")
	fs.String("e2b-default-policy", "none", "default E2B outbound network policy mode (none, proxy, or direct)")
	fs.StringSlice("e2b-default-allowed-hosts", nil, "default E2B proxy allowed hostnames when e2b-default-policy=proxy")
	fs.StringSlice("e2b-templates", nil, "E2B template alias mappings as ALIAS=VCPUSxMEMORY_MIBxDISK_MIB/<IMAGE> or ALIAS=<TEMPLATE_ID>")
}

func daemonConfigSchema() *pflag.FlagSet {
	fs := pflag.NewFlagSet("silo-schema", pflag.ContinueOnError)
	registerCommonFlags(fs)
	registerServeFlags(fs)
	return fs
}

func loadDaemonConfig(cmd *cli.Command, out any, hooks ...mapstructure.DecodeHookFunc) error {
	return loader.LoadWithOptions(cmd.FlagSet(), "SILO", out, loader.Options{
		AllowedKeys: daemonConfigSchema(),
		Hooks:       hooks,
	})
}

func normalizeServeFlag(_ *pflag.FlagSet, name string) pflag.NormalizedName {
	switch name {
	case "warm-target":
		name = "warm-targets"
	case "e2b-template":
		name = "e2b-templates"
	}
	return pflag.NormalizedName(name)
}

func handleServeFlag(fs *pflag.FlagSet, flag *pflag.Flag, value string) error {
	if (flag.Name == "warm-targets" || flag.Name == "e2b-templates") && value == "" {
		if slice, ok := flag.Value.(pflag.SliceValue); ok {
			if err := slice.Replace(nil); err != nil {
				return err
			}
		}
	}
	return fs.Set(flag.Name, value)
}

func validateCommon(cfg CommonConfig) error {
	if cfg.StateDir == "" || cfg.DataDir == "" {
		return fmt.Errorf("state-dir and data-dir must be non-empty")
	}
	return nil
}

func validateHostVMM(cfg HostVMMConfig) error {
	if cfg.VMMUID == 0 || cfg.VMMGID == 0 || uint64(cfg.VMMUID) > 1<<32-1 || uint64(cfg.VMMGID) > 1<<32-1 {
		return fmt.Errorf("VMM UID/GID must be nonzero 32-bit IDs")
	}
	return nil
}

func validateEgressPKI(cfg EgressPKIConfig) error {
	has := cfg.EgressRootCA != "" || cfg.EgressIntermediateCert != "" || cfg.EgressIntermediateKey != ""
	if has && (cfg.EgressRootCA == "" || cfg.EgressIntermediateCert == "" || cfg.EgressIntermediateKey == "") {
		return fmt.Errorf("egress-root-ca, egress-intermediate-cert, and egress-intermediate-key must be provided together")
	}
	return nil
}

func validateServe(cfg ServeConfig) error {
	if err := validateCommon(cfg.CommonConfig); err != nil {
		return err
	}
	if err := validateHostVMM(cfg.HostVMMConfig); err != nil {
		return err
	}
	if err := validateEgressPKI(cfg.EgressPKIConfig); err != nil {
		return err
	}
	if !validResourceBounds(cfg) || !validMaintenanceBounds(cfg) {
		return fmt.Errorf("invalid resource or maintenance bounds")
	}
	if cfg.AuditMaxBytes < 0 || cfg.AuditMaxArchives < 0 || cfg.AuditMaxAge < 0 {
		return fmt.Errorf("invalid audit retention bounds")
	}
	if (cfg.TLSCert == "") != (cfg.TLSKey == "") {
		return fmt.Errorf("TLS certificate and key must be provided together")
	}
	if err := buildE2BConfig(cfg).Validate(); err != nil {
		return err
	}
	return nil
}

func buildE2BConfig(cfg ServeConfig) e2b.Config {
	return e2b.Config{
		Listen:           cfg.E2BListen,
		Domain:           cfg.E2BDomain,
		AllowImageRefs:   cfg.E2BAllowImageRefs,
		AllowPublicPorts: cfg.E2BAllowPublicPorts,
		DefaultShape:     cfg.E2BDefaultShape,
		DefaultPolicy: types.Policy{
			Mode:         cfg.E2BDefaultPolicy,
			AllowedHosts: cfg.E2BDefaultAllowedHosts,
		},
		Templates: cfg.E2BTemplates,
	}
}

func validResourceBounds(cfg ServeConfig) bool {
	if cfg.MaxMemoryMiB < 0 || cfg.MaxVCPUs < 0 || cfg.StorageMarginBytes < 0 {
		return false
	}
	return cfg.MaxTTL >= time.Second && cfg.PausedTTL >= time.Second && cfg.MaxWarm >= 1
}

func validMaintenanceBounds(cfg ServeConfig) bool {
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
		return parseWarmTargetSpec(value)
	case reflect.TypeFor[[]e2b.TemplateMapping]():
		if value == "" {
			return []string{}, nil
		}
		return strings.Split(value, ","), nil
	case reflect.TypeFor[e2b.TemplateMapping]():
		return parseE2BTemplateSpec(value)
	}
	return data, nil
}

func parseE2BTemplateSpec(value string) (e2b.TemplateMapping, error) {
	alias, target, ok := strings.Cut(value, "=")
	if !ok || alias == "" || target == "" {
		return e2b.TemplateMapping{}, fmt.Errorf("e2b template %q must be ALIAS=VCPUSxMEMORY_MIBxDISK_MIB/<IMAGE> or ALIAS=<tpl-...>", value)
	}
	if strings.HasPrefix(target, "tpl-") {
		return e2b.TemplateMapping{
			Alias:      alias,
			TemplateID: target,
		}, nil
	}
	shapeText, imageRef, ok := strings.Cut(target, "/")
	if !ok || shapeText == "" || imageRef == "" {
		return e2b.TemplateMapping{}, fmt.Errorf("e2b template %q must be ALIAS=VCPUSxMEMORY_MIBxDISK_MIB/<IMAGE> or ALIAS=<tpl-...>", value)
	}
	shape, err := parseWarmShape(shapeText)
	if err != nil {
		return e2b.TemplateMapping{}, fmt.Errorf("e2b template %q: %w", value, err)
	}
	return e2b.TemplateMapping{
		Alias: alias,
		Image: imageRef,
		Shape: shape,
	}, nil
}

func parseWarmTargetSpec(value string) (sandbox.WarmTarget, error) {
	key, count, ok := strings.Cut(value, "=")
	shapeText, targetRef, split := strings.Cut(key, "/")
	if !ok || !split || shapeText == "" || targetRef == "" || strings.Contains(targetRef, "/") {
		return sandbox.WarmTarget{}, fmt.Errorf("warm target %q must be VCPUSxMEMORY_MIBxDISK_MIB/<IMAGE_DIGEST|TEMPLATE_ID>=COUNT", value)
	}
	shape, err := parseWarmShape(shapeText)
	if err != nil {
		return sandbox.WarmTarget{}, fmt.Errorf("warm target %q: %w", value, err)
	}
	n, err := strconv.Atoi(count)
	if err != nil || n < 1 {
		return sandbox.WarmTarget{}, fmt.Errorf("warm target %q requires a positive count", value)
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
		return sandbox.WarmTarget{}, fmt.Errorf("warm target %q must reference an image digest or a tpl-* template", value)
	}
	return wt, nil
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
