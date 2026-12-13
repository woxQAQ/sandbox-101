package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/woxQAQ/silo/internal/cli"
	"github.com/woxQAQ/silo/internal/host/ch"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	return runWithIO(ctx, args, os.Stdout, os.Stderr)
}

func runWithIO(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 2 && args[0] == "--internal-launch" {
		return ch.InternalLaunch(args[1])
	}
	if len(args) == 1 && args[0] == "--internal-device-check" {
		return ch.InternalDeviceCheck()
	}
	return newRootCommand().Execute(ctx, args, stdout, stderr)
}

func newRootCommand() *cli.Command {
	return &cli.Command{
		Use:             "silo",
		Summary:         "Silo single-host microVM sandbox control plane",
		PersistentFlags: registerCommonFlags,
		Commands: []*cli.Command{
			newServeCommand(),
			newDoctorCommand(),
			newBackupCommand(),
			newRestoreBackupCommand(),
			newEgressCACommand(),
			newPreviewKeyCommand(),
		},
	}
}

func writeJSON(w io.Writer, value any) error {
	return json.NewEncoder(w).Encode(value)
}
