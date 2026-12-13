package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/woxQAQ/silo/internal/cli"
	"github.com/woxQAQ/silo/types"
)

func newImageCommand() *cli.Command {
	return &cli.Command{
		Use:     "image",
		Summary: "Manage local images over the management socket",
		Commands: []*cli.Command{
			{
				Use:     "import [<name[:tag]> <archive>]",
				Summary: "Import a tar archive or local OCI layout directory",
				Flags:   registerImageImportFlags,
				Args:    cli.AllowedArgs(0, 2),
				Run:     runImageImport,
			},
		},
	}
}

func runImageImport(ctx context.Context, cmd *cli.Command, args []string) error {
	var cfg imageImportConfig
	if err := loadConfig(cmd, &cfg); err != nil {
		return err
	}
	req := types.ImageImport{
		Materialization: cfg.Materialization,
		MaxBytes:        cfg.MaxBytes,
		MaxFiles:        cfg.MaxFiles,
	}
	if len(args) == 2 {
		if cfg.OCILayout != "" || cfg.Digest != "" {
			return errors.New("specify either <name[:tag]> <archive> or --oci-layout/--digest, not both")
		}
		file, err := filepath.Abs(args[1])
		if err != nil {
			return err
		}
		info, err := os.Stat(file)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return errors.New("image import requires a tar or gzip-compressed tar file")
		}
		req.Reference = args[0]
		req.Archive = file
	} else {
		if cfg.OCILayout == "" || cfg.Digest == "" {
			return errors.New("image import requires either <name[:tag]> <archive> or --oci-layout DIR --digest DIGEST")
		}
		req.Layout = cfg.OCILayout
		req.Digest = cfg.Digest
	}
	return executeManagementRequest(ctx, cmd, cfg.Socket, types.ManagementRequest{
		Action: types.ManagementActionImport,
		Import: &req,
	})
}
