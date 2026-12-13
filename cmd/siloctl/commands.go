package main

import (
	"context"
	"errors"

	"github.com/woxQAQ/silo/internal/cli"
	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/types"
)

func newStatusCommand() *cli.Command {
	return &cli.Command{
		Use:     "status",
		Summary: "Show node status",
		Args:    cli.NoArgs,
		Run: func(ctx context.Context, cmd *cli.Command, _ []string) error {
			var cfg baseConfig
			if err := loadConfig(cmd, &cfg); err != nil {
				return err
			}
			value, err := sdk.NewManagement(cfg.Socket).Status(ctx)
			if err != nil {
				return err
			}
			return writeJSON(cmd.Stdout(), value)
		},
	}
}

func newGCCommand() *cli.Command {
	return &cli.Command{
		Use:     "gc",
		Summary: "Run garbage collection",
		Flags:   registerGCFlags,
		Args:    cli.NoArgs,
		Run: func(ctx context.Context, cmd *cli.Command, _ []string) error {
			var cfg gcConfig
			if err := loadConfig(cmd, &cfg); err != nil {
				return err
			}
			return executeManagementRequest(ctx, cmd, cfg.Socket, types.ManagementRequest{
				Action: types.ManagementActionGC,
				GC: &types.GCOptions{
					DryRun: cfg.DryRun,
					Batch:  cfg.GCBatch,
					Budget: cfg.GCBudget,
				},
			})
		},
	}
}

func newQuarantineCommand() *cli.Command {
	return &cli.Command{
		Use:     "quarantine",
		Summary: "Inspect or purge quarantined sandboxes and VMs",
		Commands: []*cli.Command{
			{
				Use:     "list",
				Summary: "List quarantined objects",
				Args:    cli.NoArgs,
				Run: func(ctx context.Context, cmd *cli.Command, _ []string) error {
					var cfg baseConfig
					if err := loadConfig(cmd, &cfg); err != nil {
						return err
					}
					return executeManagementRequest(ctx, cmd, cfg.Socket, types.ManagementRequest{
						Action: types.ManagementActionQuarantine,
						Quarantine: &types.QuarantineOptions{
							Op: types.QuarantineOpList,
						},
					})
				},
			},
			{
				Use:     "inspect [<kind> <id>]",
				Summary: "Inspect one quarantined sandbox or VM",
				Flags:   registerQuarantineTargetFlags,
				Args:    cli.AllowedArgs(0, 2),
				Run: func(ctx context.Context, cmd *cli.Command, args []string) error {
					var cfg quarantineTargetConfig
					if err := loadConfig(cmd, &cfg); err != nil {
						return err
					}
					kind, id, err := resolveQuarantineTarget(cfg.Kind, cfg.ID, args)
					if err != nil {
						return err
					}
					return executeManagementRequest(ctx, cmd, cfg.Socket, types.ManagementRequest{
						Action: types.ManagementActionQuarantine,
						Quarantine: &types.QuarantineOptions{
							Op:   types.QuarantineOpInspect,
							Kind: kind,
							ID:   id,
						},
					})
				},
			},
			{
				Use:     "purge [<kind> <id>]",
				Summary: "Purge one quarantined sandbox or VM",
				Flags:   registerQuarantinePurgeFlags,
				Args:    cli.AllowedArgs(0, 2),
				Run: func(ctx context.Context, cmd *cli.Command, args []string) error {
					var cfg quarantinePurgeConfig
					if err := loadConfig(cmd, &cfg); err != nil {
						return err
					}
					kind, id, err := resolveQuarantineTarget(cfg.Kind, cfg.ID, args)
					if err != nil {
						return err
					}
					return executeManagementRequest(ctx, cmd, cfg.Socket, types.ManagementRequest{
						Action: types.ManagementActionQuarantine,
						Quarantine: &types.QuarantineOptions{
							Op:    types.QuarantineOpPurge,
							Kind:  kind,
							ID:    id,
							Force: cfg.Force,
						},
					})
				},
			},
		},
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
