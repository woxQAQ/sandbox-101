package main

import (
	"fmt"

	"github.com/spf13/pflag"

	loader "github.com/woxQAQ/silo/internal/config"
)

type settings struct {
	Config      string `mapstructure:"config"`
	Endpoint    string `mapstructure:"endpoint"`
	TokenFile   string `mapstructure:"token-file"`
	Tenant      string `mapstructure:"tenant"`
	Key         string `mapstructure:"key"`
	RequestFile string `mapstructure:"request-file"`
}

const businessUsage = `usage: siloctl --token-file FILE [options] {status|drain|tenant|credentials|list|templates|get-template ID|delete-template ID|fork-template ID|checkpoints|get-checkpoint ID|delete-checkpoint ID|fork-checkpoint ID|get ID|claim|create-template|configure ID|renew ID|pause ID|resume ID|checkpoint ID|release ID|fork ID|exec ID COMMAND...}
       siloctl admin COMMAND [options]  (see siloctl admin --help)`

func commandFlags(name, usage string) *pflag.FlagSet {
	flags := pflag.NewFlagSet(name, pflag.ContinueOnError)
	flags.Usage = func() {
		_, _ = fmt.Fprintln(flags.Output(), usage)
		flags.PrintDefaults()
	}
	flags.String("config", "", "explicit configuration file")
	return flags
}

func newFlagSet() *pflag.FlagSet {
	flags := commandFlags("siloctl", businessUsage)
	flags.SetInterspersed(false)
	flags.String("endpoint", "http://127.0.0.1:7777", "Silo business HTTP endpoint")
	flags.String("token-file", "", "private bearer token file")
	flags.String("tenant", "", "root administrator's target tenant")
	flags.String("key", "", "optional Idempotency-Key header for safe retries")
	flags.String("request-file", "", "private JSON file containing the typed request body")
	return flags
}

func parseConfig(args []string) (settings, []string, error) {
	flags := newFlagSet()
	var result settings
	if err := flags.Parse(args); err != nil {
		return result, nil, err
	}
	err := loader.Load(flags, "SILOCTL", &result)
	return result, flags.Args(), err
}
