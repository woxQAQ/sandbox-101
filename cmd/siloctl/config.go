package main

import (
	"time"

	"github.com/spf13/pflag"

	"github.com/woxQAQ/silo/internal/cli"
	loader "github.com/woxQAQ/silo/internal/config"
)

type baseConfig struct {
	Config string `mapstructure:"config"`
	Socket string `mapstructure:"socket"`
}

type imageImportConfig struct {
	baseConfig `mapstructure:",squash"`

	OCILayout       string `mapstructure:"oci-layout"`
	Digest          string `mapstructure:"digest"`
	Materialization string `mapstructure:"materialization"`
	MaxBytes        int64  `mapstructure:"max-bytes"`
	MaxFiles        int64  `mapstructure:"max-files"`
}

type gcConfig struct {
	baseConfig `mapstructure:",squash"`

	DryRun   bool          `mapstructure:"dry-run"`
	GCBatch  int           `mapstructure:"gc-batch"`
	GCBudget time.Duration `mapstructure:"gc-budget"`
}

type quarantineTargetConfig struct {
	baseConfig `mapstructure:",squash"`

	Kind string `mapstructure:"kind"`
	ID   string `mapstructure:"id"`
}

type quarantinePurgeConfig struct {
	quarantineTargetConfig `mapstructure:",squash"`

	Force bool `mapstructure:"force"`
}

func registerBaseFlags(fs *pflag.FlagSet) {
	fs.String("config", "", "explicit configuration file")
	fs.String("socket", "/run/silo/management.sock", "Silo local administration socket")
}

func registerImageImportFlags(fs *pflag.FlagSet) {
	fs.String("oci-layout", "", "local OCI layout directory (requires --digest)")
	fs.String("digest", "", "OCI manifest digest (used with --oci-layout)")
	fs.String("materialization", "", "layered-erofs-v1 or merged-oci-erofs-v1")
	fs.Int64("max-bytes", 0, "bounded unpacked image bytes (0 selects importer default)")
	fs.Int64("max-files", 0, "bounded image entries (0 selects importer default)")
}

func registerGCFlags(fs *pflag.FlagSet) {
	fs.Bool("dry-run", false, "read-only GC inventory")
	fs.Int("gc-batch", 16, "maximum artifacts per collection pass")
	fs.Duration("gc-budget", 2*time.Second, "collection time budget")
}

func registerQuarantineTargetFlags(fs *pflag.FlagSet) {
	fs.String("kind", "", "quarantine object kind (sandbox or vm)")
	fs.String("id", "", "quarantine object id")
}

func registerQuarantinePurgeFlags(fs *pflag.FlagSet) {
	registerQuarantineTargetFlags(fs)
	fs.Bool("force", false, "forcibly terminate live processes in quarantined VM scopes during purge")
}

func configSchema() *pflag.FlagSet {
	fs := pflag.NewFlagSet("siloctl-schema", pflag.ContinueOnError)
	registerBaseFlags(fs)
	registerImageImportFlags(fs)
	registerGCFlags(fs)
	registerQuarantinePurgeFlags(fs)
	return fs
}

func loadConfig(cmd *cli.Command, out any) error {
	return loader.LoadWithOptions(cmd.FlagSet(), "SILOCTL", out, loader.Options{
		AllowedKeys: configSchema(),
	})
}
