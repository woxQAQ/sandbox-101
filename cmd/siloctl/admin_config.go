package main

import (
	"time"

	"github.com/spf13/pflag"

	loader "github.com/woxQAQ/silo/internal/config"
)

type adminSettings struct {
	Config          string        `mapstructure:"config"`
	Socket          string        `mapstructure:"socket"`
	RequestFile     string        `mapstructure:"request-file"`
	OCILayout       string        `mapstructure:"oci-layout"`
	Digest          string        `mapstructure:"digest"`
	Materialization string        `mapstructure:"materialization"`
	MaxBytes        int64         `mapstructure:"max-bytes"`
	MaxFiles        int64         `mapstructure:"max-files"`
	DryRun          bool          `mapstructure:"dry-run"`
	GCBatch         int           `mapstructure:"gc-batch"`
	GCBudget        time.Duration `mapstructure:"gc-budget"`
	Kind            string        `mapstructure:"kind"`
	ID              string        `mapstructure:"id"`
	Force           bool          `mapstructure:"force"`
	changed         map[string]bool
}

const adminUsage = "usage: siloctl admin {status|import|gc|quarantine {list|inspect|purge}|request} [options]"

func adminFlagSet() *pflag.FlagSet {
	flags := commandFlags("siloctl admin", adminUsage)
	flags.String("socket", "/run/silo/management.sock", "Silo local administration socket")
	flags.String("request-file", "", "private JSON intent file for request")
	flags.String("oci-layout", "", "local OCI layout")
	flags.String("digest", "", "OCI manifest digest")
	flags.String("materialization", "", "layered-erofs-v1 or merged-oci-erofs-v1")
	flags.Int64("max-bytes", 0, "bounded unpacked image bytes (0 selects importer default)")
	flags.Int64("max-files", 0, "bounded image entries (0 selects importer default)")
	flags.Bool("dry-run", false, "read-only GC inventory")
	flags.Int("gc-batch", 16, "maximum artifacts per collection pass")
	flags.Duration("gc-budget", 2*time.Second, "collection time budget")
	flags.String("kind", "", "quarantine object kind (sandbox or vm)")
	flags.String("id", "", "quarantine object id")
	flags.Bool("force", false, "forcibly terminate live processes in quarantined VM scopes during purge")
	return flags
}

func parseAdminConfig(args []string) (adminSettings, []string, error) {
	flags := adminFlagSet()
	var result adminSettings
	if err := flags.Parse(args); err != nil {
		return result, nil, err
	}
	err := loader.Load(flags, "SILOCTL_ADMIN", &result)
	result.changed = make(map[string]bool)
	flags.Visit(func(f *pflag.Flag) {
		result.changed[f.Name] = true
	})
	return result, flags.Args(), err
}
