package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/pflag"

	"github.com/woxQAQ/haven/sdk"
	"github.com/woxQAQ/haven/types"
)

func runAdmin(arguments []string) error {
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
	default:
		return fmt.Errorf("unknown admin command %q", args[0])
	}
	if err != nil {
		return err
	}
	return writeJSON(os.Stdout, value)
}
