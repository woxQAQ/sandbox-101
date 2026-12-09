package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/pflag"

	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/types"
)

func runAdminWithOutput(arguments []string, stdout io.Writer) error {
	cfg, args, err := parseAdminConfig(arguments)
	if errors.Is(err, pflag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(args) == 0 {
		return errors.New(adminUsage)
	}
	if err := validateAdminFlags(args[0], cfg.changed); err != nil {
		return err
	}
	if cfg.RequestFile != "" && args[0] != "request" {
		return errors.New("--request-file is only valid for request")
	}
	client := sdk.NewManagement(cfg.Socket)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	var value any
	switch args[0] {
	case "status":
		if len(args) != 1 {
			return errors.New("status takes no arguments")
		}
		value, err = client.Status(ctx)
	case "import", "gc", "request":
		if len(args) != 1 {
			return fmt.Errorf("%s takes no positional arguments", args[0])
		}
		var request types.ManagementRequest
		switch args[0] {
		case "import":
			request.Action = types.ManagementActionImport
			request.Import = &types.ImageImport{
				Layout:          cfg.OCILayout,
				Digest:          cfg.Digest,
				Materialization: cfg.Materialization,
				MaxBytes:        cfg.MaxBytes,
				MaxFiles:        cfg.MaxFiles,
			}
		case "gc":
			request.Action = types.ManagementActionGC
			request.GC = &types.GCOptions{
				DryRun: cfg.DryRun,
				Batch:  cfg.GCBatch,
				Budget: cfg.GCBudget,
			}
		case "request":
			if err := readRequestFile(cfg.RequestFile, &request); err != nil {
				return err
			}
		}
		value, err = client.Manage(ctx, request)
	case "quarantine":
		opts, parseErr := parseQuarantineCommand(cfg, args[1:])
		if parseErr != nil {
			return parseErr
		}
		value, err = client.Manage(ctx, types.ManagementRequest{
			Action:     types.ManagementActionQuarantine,
			Quarantine: &opts,
		})
	default:
		return fmt.Errorf("unknown admin command %q", args[0])
	}
	if err != nil {
		return err
	}
	return writeJSON(stdout, value)
}

func validateAdminFlags(command string, changed map[string]bool) error {
	allowed := map[string]bool{
		"config": true,
		"socket": true,
	}
	switch command {
	case "status":
	case "import":
		for _, name := range []string{"oci-layout", "digest", "materialization", "max-bytes", "max-files"} {
			allowed[name] = true
		}
	case "gc":
		for _, name := range []string{"dry-run", "gc-batch", "gc-budget"} {
			allowed[name] = true
		}
	case "quarantine":
		for _, name := range []string{"kind", "id", "force"} {
			allowed[name] = true
		}
	case "request":
		allowed["request-file"] = true
	default:
		return fmt.Errorf("unknown admin command %q", command)
	}
	for name := range changed {
		if !allowed[name] {
			return fmt.Errorf("--%s is not valid for admin %s", name, command)
		}
	}
	return nil
}

func parseQuarantineCommand(cfg adminSettings, subargs []string) (types.QuarantineOptions, error) {
	if len(subargs) == 0 {
		return types.QuarantineOptions{}, errors.New("usage: siloctl admin quarantine {list|inspect|purge} [options]")
	}
	op := subargs[0]
	rest := subargs[1:]
	switch op {
	case types.QuarantineOpList:
		if len(rest) != 0 || cfg.Kind != "" || cfg.ID != "" || cfg.Force {
			return types.QuarantineOptions{}, errors.New("quarantine list takes no target arguments or --force")
		}
		return types.QuarantineOptions{
			Op: types.QuarantineOpList,
		}, nil
	case types.QuarantineOpInspect, types.QuarantineOpPurge:
		if op == types.QuarantineOpInspect && cfg.Force {
			return types.QuarantineOptions{}, errors.New("quarantine inspect does not accept --force")
		}
		kind, id, err := resolveQuarantineTarget(cfg.Kind, cfg.ID, rest)
		if err != nil {
			return types.QuarantineOptions{}, err
		}
		return types.QuarantineOptions{
			Op:    op,
			Kind:  kind,
			ID:    id,
			Force: cfg.Force,
		}, nil
	default:
		return types.QuarantineOptions{}, fmt.Errorf("unknown quarantine operation %q", op)
	}
}

func resolveQuarantineTarget(flagKind, flagID string, positional []string) (string, string, error) {
	switch len(positional) {
	case 0:
		if flagKind == "" || flagID == "" {
			return "", "", errors.New("quarantine target requires --kind <sandbox|vm> --id <id> or positional <kind> <id>")
		}
		return flagKind, flagID, nil
	case 2:
		if flagKind != "" || flagID != "" {
			return "", "", errors.New("specify quarantine target with either --kind/--id or positional <kind> <id>, not both")
		}
		return positional[0], positional[1], nil
	default:
		return "", "", errors.New("quarantine target requires --kind <sandbox|vm> --id <id> or positional <kind> <id>")
	}
}
