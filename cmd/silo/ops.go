package main

import (
	"context"
	"fmt"
	"time"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/cli"
)

func newBackupCommand() *cli.Command {
	return &cli.Command{
		Use:     "backup <dest>",
		Summary: "Write an offline SQLite and sandbox-credential backup",
		Args:    cli.ExactArgs(1),
		Run: func(ctx context.Context, cmd *cli.Command, args []string) error {
			cfg, err := loadCommonAndLog(cmd)
			if err != nil {
				return err
			}
			if args[0] == "" {
				return fmt.Errorf("backup destination required")
			}
			point, err := application.BackupState(ctx, cfg.StateDir, args[0])
			if err != nil {
				return err
			}
			return writeJSON(cmd.Stdout(), point)
		},
	}
}

func newRestoreBackupCommand() *cli.Command {
	return &cli.Command{
		Use:     "restore-backup <src>",
		Summary: "Restore an offline backup into a fresh state directory",
		Args:    cli.ExactArgs(1),
		Run: func(ctx context.Context, cmd *cli.Command, args []string) error {
			cfg, err := loadCommonAndLog(cmd)
			if err != nil {
				return err
			}
			if args[0] == "" {
				return fmt.Errorf("backup source required")
			}
			point, err := application.RestoreBackup(ctx, cfg.StateDir, args[0])
			if err != nil {
				return err
			}
			return writeJSON(cmd.Stdout(), point)
		},
	}
}

func newEgressCACommand() *cli.Command {
	return &cli.Command{
		Use:             "egress-ca",
		Summary:         "Manage the egress MITM certificate authority",
		PersistentFlags: registerEgressPKIFlags,
		Commands: []*cli.Command{
			{
				Use:     "export",
				Summary: "Export the egress MITM Root CA certificate PEM",
				Args:    cli.NoArgs,
				Run: func(_ context.Context, cmd *cli.Command, _ []string) error {
					cfg, err := loadEgressCAAndLog(cmd)
					if err != nil {
						return err
					}
					pemBytes, err := application.ExportEgressRootCA(cfg.StateDir, application.EgressPKIOptions{
						RootCertPath:         cfg.EgressRootCA,
						IntermediateCertPath: cfg.EgressIntermediateCert,
						IntermediateKeyPath:  cfg.EgressIntermediateKey,
					})
					if err != nil {
						return err
					}
					_, err = cmd.Stdout().Write(pemBytes)
					return err
				},
			},
			{
				Use:     "rotate",
				Summary: "Rotate the managed egress Intermediate CA",
				Args:    cli.NoArgs,
				Run: func(_ context.Context, cmd *cli.Command, _ []string) error {
					cfg, err := loadEgressCAAndLog(cmd)
					if err != nil {
						return err
					}
					if cfg.EgressRootCA != "" {
						return fmt.Errorf("egress-ca rotate applies only to managed credentials/pki; replace external intermediate files directly")
					}
					notAfter, err := application.RotateEgressIntermediateCA(cfg.StateDir)
					if err != nil {
						return err
					}
					return writeJSON(cmd.Stdout(), map[string]any{
						"rotated":                true,
						"intermediate_not_after": notAfter.UTC().Format(time.RFC3339),
					})
				},
			},
		},
	}
}

func newPreviewKeyCommand() *cli.Command {
	return &cli.Command{
		Use:     "preview-key",
		Summary: "Manage preview URL signing keys",
		Commands: []*cli.Command{
			{
				Use:     "rotate",
				Summary: "Rotate the preview signing key",
				Args:    cli.NoArgs,
				Run: func(_ context.Context, cmd *cli.Command, _ []string) error {
					cfg, err := loadCommonAndLog(cmd)
					if err != nil {
						return err
					}
					rotated, err := application.RotatePreviewKeys(cfg.StateDir)
					if err != nil {
						return err
					}
					return writeJSON(cmd.Stdout(), map[string]any{
						"rotated":               true,
						"rotated_at":            rotated.RotatedAt.UTC().Format(time.RFC3339),
						"previous_key_retained": rotated.PreviousKeyRetained,
					})
				},
			},
		},
	}
}

func loadCommonAndLog(cmd *cli.Command) (CommonConfig, error) {
	var cfg CommonConfig
	if err := loadDaemonConfig(cmd, &cfg); err != nil {
		return cfg, err
	}
	if err := validateCommon(cfg); err != nil {
		return cfg, err
	}
	if err := configureLogging(cmd.Stderr(), cfg.LogLevel, cfg.LogFormat); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func loadEgressCAAndLog(cmd *cli.Command) (EgressCAConfig, error) {
	var cfg EgressCAConfig
	if err := loadDaemonConfig(cmd, &cfg); err != nil {
		return cfg, err
	}
	if err := validateCommon(cfg.CommonConfig); err != nil {
		return cfg, err
	}
	if err := validateEgressPKI(cfg.EgressPKIConfig); err != nil {
		return cfg, err
	}
	if err := configureLogging(cmd.Stderr(), cfg.LogLevel, cfg.LogFormat); err != nil {
		return cfg, err
	}
	return cfg, nil
}
